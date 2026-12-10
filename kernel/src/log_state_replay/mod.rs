//! Demand-driven replay of a few protocol and metadata facts.
//!
//! A reader-feature check needs only the latest `minReaderVersion` and `readerFeatures`, and a
//! table-identity check only the latest `metaData.id`. [`replay_log_state`] answers those questions
//! without a full protocol and metadata replay: it reads one file at a time, newest commit first,
//! projects only the selected leaves, drops each from the projection once answered, and stops as
//! soon as the selection is complete.

use std::sync::LazyLock;

use crate::actions::visitors::SidecarVisitor;
use crate::actions::{METADATA_NAME, PROTOCOL_NAME, RawReaderProtocol};
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::log_file::{LogFile, LogFileKind, LogFileSet};
use crate::schema::{
    ArrayType, ColumnName, ColumnNamesAndTypes, DataType, SchemaRef, StructField, StructType,
    ToSchema as _,
};
use crate::{Engine, EngineData, KernelError, KernelResult, KernelResultIterator, Version};

/// The facts [`replay_log_state`] answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogStateSelection {
    /// The latest reader protocol: `minReaderVersion` and `readerFeatures`.
    ReaderProtocol,
    /// The latest `metaData.id`.
    MetadataId,
    /// Both.
    ReaderProtocolAndMetadataId,
}

impl LogStateSelection {
    fn protocol(self) -> bool {
        self != Self::MetadataId
    }

    fn metadata_id(self) -> bool {
        self != Self::ReaderProtocol
    }
}

/// The facts [`replay_log_state`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SelectedLogState {
    /// The latest reader protocol as written (not validated) and the version that set it, when
    /// selected. [`RawReaderProtocol::validate`] applies kernel's reader-side protocol rules.
    pub reader_protocol: Option<(Version, RawReaderProtocol)>,
    /// The latest `metaData.id` and the version that set it, when selected.
    pub metadata_id: Option<(Version, String)>,
}

/// Replays `files` through version `upto` for `selection`.
///
/// Commits after the checkpoint are read newest first, each projecting only the leaves still
/// unanswered, until the selection is complete; then the checkpoint, whose batches are consumed
/// until it is. A reader protocol found in a V2 checkpoint's top-level file needs no sidecar;
/// only if the top-level file does not answer it are the sidecars its manifest names read. A
/// `metaData.id` is read from the top-level file only. Each file is read whole by the engine's
/// [`JsonHandler::read_json_log_files`] or [`ParquetHandler::read_parquet_files`]: a commit at the
/// length its [`LogFile`] carries, or by the engine's rule for an unknown length.
///
/// The reader facts are returned as written, not validated, so a caller can apply its own
/// refusals before kernel's ([`RawReaderProtocol::validate`]); no writer field is read.
///
/// # Errors
///
/// Returns [`KernelError::MissingProtocol`] or [`KernelError::MissingMetadata`] if the files do
/// not answer the selection, and the engine's errors.
///
/// [`JsonHandler::read_json_log_files`]: crate::JsonHandler::read_json_log_files
/// [`ParquetHandler::read_parquet_files`]: crate::ParquetHandler::read_parquet_files
pub fn replay_log_state(
    engine: &dyn Engine,
    files: &LogFileSet,
    upto: Version,
    selection: LogStateSelection,
) -> KernelResult<SelectedLogState> {
    let mut state = Replay {
        want_protocol: selection.protocol(),
        want_metadata_id: selection.metadata_id(),
        found: SelectedLogState {
            reader_protocol: None,
            metadata_id: None,
        },
    };
    for commit in files.commits().iter().rev().filter(|c| c.version() <= upto) {
        if state.complete() {
            break;
        }
        state.read(engine, commit)?;
    }
    let checkpoint_answers = files.checkpoint_version().is_some_and(|v| v <= upto);
    if !state.complete() && checkpoint_answers {
        let mut sidecars = Vec::new();
        for part in files.checkpoint_parts() {
            if state.complete() {
                break;
            }
            sidecars.extend(state.read_checkpoint(engine, part)?);
        }
        // Only a reader protocol is sought in sidecars.
        state.want_metadata_id_in_sidecars();
        for sidecar in &sidecars {
            if state.complete() {
                break;
            }
            state.read(engine, sidecar)?;
        }
    }
    if state.want_protocol && state.found.reader_protocol.is_none() {
        return Err(KernelError::MissingProtocol);
    }
    if state.want_metadata_id && state.found.metadata_id.is_none() {
        return Err(KernelError::MissingMetadata);
    }
    Ok(state.found)
}

struct Replay {
    want_protocol: bool,
    want_metadata_id: bool,
    found: SelectedLogState,
}

impl Replay {
    fn complete(&self) -> bool {
        (!self.want_protocol || self.found.reader_protocol.is_some())
            && (!self.want_metadata_id || self.found.metadata_id.is_some())
    }

    /// Stops seeking a `metaData.id` once only sidecars remain: they hold none.
    fn want_metadata_id_in_sidecars(&mut self) {
        self.want_metadata_id = self.want_metadata_id && self.found.metadata_id.is_some();
    }

    fn schema(&self) -> SchemaRef {
        let mut fields = Vec::new();
        if self.want_protocol && self.found.reader_protocol.is_none() {
            fields.push(StructField::nullable(
                PROTOCOL_NAME,
                StructType::new_unchecked([
                    StructField::nullable("minReaderVersion", DataType::INTEGER),
                    StructField::nullable(
                        "readerFeatures",
                        ArrayType::new(DataType::STRING, false),
                    ),
                ]),
            ));
        }
        if self.want_metadata_id && self.found.metadata_id.is_none() {
            fields.push(StructField::nullable(
                METADATA_NAME,
                StructType::new_unchecked([StructField::nullable("id", DataType::STRING)]),
            ));
        }
        std::sync::Arc::new(StructType::new_unchecked(fields))
    }

    fn batches(
        &self,
        engine: &dyn Engine,
        file: &LogFile,
        schema: SchemaRef,
    ) -> KernelResult<Box<dyn KernelResultIterator<Box<dyn EngineData>>>> {
        if file.location().path().ends_with(".json") {
            return engine.json_handler().read_json_log_files(
                std::slice::from_ref(file),
                schema,
                None,
            );
        }
        let meta = match file.to_file_meta() {
            Some(meta) => meta,
            None => engine.storage_handler().head(file.location())?,
        };
        engine
            .parquet_handler()
            .read_parquet_files(&[meta], schema, None)
    }

    /// Reads one commit or sidecar until the selection is complete.
    fn read(&mut self, engine: &dyn Engine, file: &LogFile) -> KernelResult<()> {
        let schema = self.schema();
        for batch in self.batches(engine, file, schema)? {
            self.visit(file.version(), batch?.as_ref())?;
            if self.complete() {
                break;
            }
        }
        Ok(())
    }

    /// Reads a checkpoint part until the selection is complete, returning the sidecars a V2
    /// manifest names when the reader protocol is still unanswered.
    fn read_checkpoint(
        &mut self,
        engine: &dyn Engine,
        part: &LogFile,
    ) -> KernelResult<Vec<LogFile>> {
        let manifest = matches!(
            part.kind(),
            LogFileKind::ClassicCheckpoint | LogFileKind::V2Checkpoint
        ) && self.want_protocol;
        let mut schema = self.schema();
        if manifest {
            let mut fields: Vec<StructField> = schema.fields().cloned().collect();
            fields.push(StructField::nullable(
                crate::actions::SIDECAR_NAME,
                crate::actions::Sidecar::to_schema(),
            ));
            schema = std::sync::Arc::new(StructType::new_unchecked(fields));
        }
        let mut sidecars = SidecarVisitor::default();
        for batch in self.batches(engine, part, schema)? {
            let batch = batch?;
            self.visit(part.version(), batch.as_ref())?;
            if manifest {
                sidecars.visit_rows_of(batch.as_ref())?;
            }
            if self.complete() {
                return Ok(vec![]);
            }
        }
        let log_root = part.location().join(".")?;
        sidecars
            .sidecars
            .iter()
            .map(|sidecar| {
                let meta = sidecar.to_checked_filemeta(engine, &log_root)?;
                LogFile::sidecar(meta.location, part.version(), Some(meta.size))
            })
            .collect()
    }

    fn visit(&mut self, version: Version, batch: &dyn EngineData) -> KernelResult<()> {
        if self.want_protocol && self.found.reader_protocol.is_none() {
            let mut visitor = ReaderProtocolVisitor::default();
            visitor.visit_rows_of(batch)?;
            if let Some(protocol) = visitor.found {
                self.found.reader_protocol = Some((version, protocol));
            }
        }
        if self.want_metadata_id && self.found.metadata_id.is_none() {
            let mut visitor = MetadataIdVisitor::default();
            visitor.visit_rows_of(batch)?;
            if let Some(id) = visitor.found {
                self.found.metadata_id = Some((version, id));
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct ReaderProtocolVisitor {
    found: Option<RawReaderProtocol>,
}

impl RowVisitor for ReaderProtocolVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static LEAVES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            (
                vec![
                    ColumnName::new([PROTOCOL_NAME, "minReaderVersion"]),
                    ColumnName::new([PROTOCOL_NAME, "readerFeatures"]),
                ],
                vec![
                    DataType::INTEGER,
                    ArrayType::new(DataType::STRING, false).into(),
                ],
            )
                .into()
        });
        LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            let Some(version) = getters[0].get_int(row, "protocol.minReaderVersion")? else {
                continue;
            };
            let features: Option<Vec<String>> =
                getters[1].get_opt(row, "protocol.readerFeatures")?;
            self.found = Some(RawReaderProtocol {
                min_reader_version: version,
                reader_features: features,
            });
            break;
        }
        Ok(())
    }
}

#[derive(Default)]
struct MetadataIdVisitor {
    found: Option<String>,
}

impl RowVisitor for MetadataIdVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static LEAVES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            (
                vec![ColumnName::new([METADATA_NAME, "id"])],
                vec![DataType::STRING],
            )
                .into()
        });
        LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            if let Some(id) = getters[0].get_str(row, "metaData.id")? {
                self.found = Some(id.to_string());
                break;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
