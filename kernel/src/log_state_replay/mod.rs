//! Demand-driven replay of a few protocol and metadata facts.
//!
//! A reader-feature check needs only the latest `minReaderVersion` and `readerFeatures`, and a
//! table-identity check only the latest `metaData.id`. [`replay_log_state`] answers those questions
//! without a full protocol and metadata replay: it reads one file at a time, newest commit first,
//! projects only the selected leaves, drops each from the projection once answered, and stops as
//! soon as the selection is complete. In a commit it also notes whether the action left out of the
//! selection is there, since a V2 checkpoint below that commit then need not hold it.

use std::borrow::Cow;
use std::sync::LazyLock;

use crate::actions::{METADATA_NAME, PROTOCOL_NAME, RawReaderProtocol};
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::log_discovery::CompactDiscoveredLog;
use crate::log_file::{LogFile, LogFileKind, LogFileSet};
use crate::schema::{
    ArrayType, ColumnName, ColumnNamesAndTypes, DataType, SchemaRef, StructField, StructType,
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
/// until it is. A V2 checkpoint must contain the protocol and metadata actions that no replayed
/// commit holds in its top-level file. Sidecars are never read. JSON files are read through the
/// engine's [`JsonHandler::read_json_log_files`], a commit at the
/// length its [`LogFile`] carries, or by the engine's rule for an unknown length.
///
/// The reader facts are returned as written, not validated, so a caller can apply its own
/// refusals before kernel's ([`RawReaderProtocol::validate`]); no writer field is read.
///
/// # Errors
///
/// Returns [`KernelError::MissingProtocol`] or [`KernelError::MissingMetadata`] if the files do
/// not answer the selection, [`KernelError::InvalidCheckpoint`] if a V2 checkpoint lacks a
/// protocol or metadata action that no replayed commit holds, and the engine's errors.
///
/// [`JsonHandler::read_json_log_files`]: crate::JsonHandler::read_json_log_files
pub fn replay_log_state(
    engine: &dyn Engine,
    files: &LogFileSet,
    upto: Version,
    selection: LogStateSelection,
) -> KernelResult<SelectedLogState> {
    let commits = files
        .commits()
        .iter()
        .rev()
        .filter(|file| file.version() <= upto);
    let checkpoint = files
        .checkpoint_parts()
        .iter()
        .filter(|file| file.version() <= upto);
    replay_files(
        engine,
        commits.map(|file| Ok(Cow::Borrowed(file))),
        checkpoint.map(|file| Ok(Cow::Borrowed(file))),
        selection,
    )
}

impl CompactDiscoveredLog {
    /// Replays selected state, resolving the next location only when replay needs its file.
    pub fn replay(
        &self,
        engine: &dyn Engine,
        upto: Version,
        selection: LogStateSelection,
    ) -> KernelResult<SelectedLogState> {
        replay_files(
            engine,
            self.replay_commits(upto).map(|file| file.map(Cow::Owned)),
            self.replay_checkpoint(upto)
                .map(|file| file.map(Cow::Owned)),
            selection,
        )
    }
}

fn replay_files<'a>(
    engine: &dyn Engine,
    mut commits: impl Iterator<Item = KernelResult<Cow<'a, LogFile>>>,
    mut checkpoint: impl Iterator<Item = KernelResult<Cow<'a, LogFile>>>,
    selection: LogStateSelection,
) -> KernelResult<SelectedLogState> {
    let mut state = Replay {
        want_protocol: selection.protocol(),
        want_metadata_id: selection.metadata_id(),
        commits_hold_protocol: false,
        commits_hold_metadata: false,
        found: SelectedLogState {
            reader_protocol: None,
            metadata_id: None,
        },
    };
    while !state.complete() {
        let Some(commit) = commits.next().transpose()? else {
            break;
        };
        let result = state.read(engine, &commit);
        if matches!(commit, Cow::Owned(_)) {
            tracing::trace!(target: "delta_kernel::log_discovery::consume", version = commit.version());
        }
        result?;
    }
    while !state.complete() {
        let Some(part) = checkpoint.next().transpose()? else {
            break;
        };
        let result = state.read_checkpoint(engine, &part);
        if matches!(part, Cow::Owned(_)) {
            tracing::trace!(target: "delta_kernel::log_discovery::consume", version = part.version());
        }
        result?;
    }
    if state.want_protocol && state.found.reader_protocol.is_none() {
        return Err(KernelError::MissingProtocol);
    }
    if state.want_metadata_id && state.found.metadata_id.is_none() {
        return Err(KernelError::MissingMetadata);
    }
    Ok(state.found)
}

/// An open Parquet checkpoint whose row groups can be projected independently.
pub trait CheckpointReader {
    /// Number of row groups.
    fn row_groups(&self) -> usize;

    /// Whether footer facts establish the global presence or absence of a scalar leaf's value.
    /// `None` means the reader must determine presence from the projected data.
    fn leaf_presence(&self, leaf: &[&str]) -> Option<bool>;

    /// Reads one row group with the requested schema. Replay consumes its batches before
    /// choosing the next projection.
    fn read_group(
        &mut self,
        index: usize,
        schema: SchemaRef,
    ) -> KernelResult<Box<dyn KernelResultIterator<Box<dyn EngineData>>>>;
}

const CHECKPOINT_METADATA: &str = "checkpointMetadata";

fn protocol_field(features: bool) -> StructField {
    let mut fields = vec![StructField::nullable("minReaderVersion", DataType::INTEGER)];
    if features {
        fields.push(StructField::nullable(
            "readerFeatures",
            ArrayType::new(DataType::STRING, false),
        ));
    }
    StructField::nullable(PROTOCOL_NAME, StructType::new_unchecked(fields))
}

fn metadata_field() -> StructField {
    StructField::nullable(
        METADATA_NAME,
        StructType::new_unchecked([StructField::nullable("id", DataType::STRING)]),
    )
}

struct Replay {
    want_protocol: bool,
    want_metadata_id: bool,
    /// Whether a replayed commit holds a usable protocol or metadata action, selected or not. A
    /// V2 checkpoint below those commits need not hold it.
    commits_hold_protocol: bool,
    commits_hold_metadata: bool,
    found: SelectedLogState,
}

impl Replay {
    fn complete(&self) -> bool {
        (!self.want_protocol || self.found.reader_protocol.is_some())
            && (!self.want_metadata_id || self.found.metadata_id.is_some())
    }

    fn needs_protocol(&self) -> bool {
        self.want_protocol && self.found.reader_protocol.is_none()
    }

    fn needs_id(&self) -> bool {
        self.want_metadata_id && self.found.metadata_id.is_none()
    }

    fn fields(&self) -> Vec<StructField> {
        let mut fields = Vec::new();
        if self.needs_protocol() {
            fields.push(protocol_field(true));
        }
        if self.needs_id() {
            fields.push(metadata_field());
        }
        fields
    }

    /// The unanswered leaves, and the leaves of an action the selection leaves out until a commit
    /// is known to hold it.
    fn commit_schema(&self) -> SchemaRef {
        let mut fields = self.fields();
        if !self.want_protocol && !self.commits_hold_protocol {
            fields.push(protocol_field(true));
        }
        if !self.want_metadata_id && !self.commits_hold_metadata {
            fields.push(metadata_field());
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

    /// Reads one commit until the selection is complete.
    fn read(&mut self, engine: &dyn Engine, file: &LogFile) -> KernelResult<()> {
        let schema = self.commit_schema();
        let has = |name| schema.field(name).is_some();
        let (reads_protocol, reads_metadata) = (has(PROTOCOL_NAME), has(METADATA_NAME));
        for batch in self.batches(engine, file, schema.clone())? {
            let batch = batch?;
            self.visit(file.version(), batch.as_ref())?;
            if reads_protocol && !self.commits_hold_protocol {
                self.commits_hold_protocol = ReaderProtocolVisitor::find(batch.as_ref())?.is_some();
            }
            if reads_metadata && !self.commits_hold_metadata {
                self.commits_hold_metadata = MetadataIdVisitor::find(batch.as_ref())?.is_some();
            }
            if self.complete() {
                break;
            }
        }
        Ok(())
    }

    fn read_checkpoint(&mut self, engine: &dyn Engine, file: &LogFile) -> KernelResult<()> {
        let classic = matches!(file.kind(), LogFileKind::ClassicCheckpoint);
        let v2 = match file.kind() {
            LogFileKind::ClassicCheckpoint => None,
            LogFileKind::V2Checkpoint => Some(true),
            _ => Some(false),
        };
        let mut checks = CheckpointChecks {
            v2,
            commits_hold_protocol: self.commits_hold_protocol,
            commits_hold_metadata: self.commits_hold_metadata,
            protocol_present: false,
            metadata_present: false,
        };
        let parquet = if file.location().path().ends_with(".parquet") {
            Some(match file.to_file_meta() {
                Some(meta) => meta,
                None => engine.storage_handler().head(file.location())?,
            })
        } else {
            None
        };
        let handler = engine.parquet_handler();
        let reader = match &parquet {
            Some(meta) => handler.open_checkpoint_replay(meta, classic)?,
            None => None,
        };
        if let Some(mut reader) = reader {
            if classic {
                checks.v2 = reader.leaf_presence(&[CHECKPOINT_METADATA, "version"]);
            }
            for group in 0..reader.row_groups() {
                if checks.finished(self) {
                    break;
                }
                let projection = checks.projection(self);
                for batch in reader.read_group(group, projection.clone())? {
                    checks.visit(self, file, batch?.as_ref(), &projection)?;
                    if checks.finished(self) {
                        break;
                    }
                }
            }
        } else {
            let projection = checks.projection(self);
            let batches = match parquet {
                Some(meta) => handler.read_parquet_files(&[meta], projection.clone(), None)?,
                None => self.batches(engine, file, projection.clone())?,
            };
            for batch in batches {
                checks.visit(self, file, batch?.as_ref(), &projection)?;
                if checks.finished(self) {
                    break;
                }
            }
        }
        if checks.v2 == Some(true) && !checks.settled() {
            let missing = match (checks.protocol_settled(), checks.metadata_settled()) {
                (false, false) => "protocol and metaData",
                (false, true) => "protocol",
                _ => "metaData",
            };
            return Err(KernelError::InvalidCheckpoint(format!(
                "V2 checkpoint {} is missing {missing}",
                file.location()
            )));
        }
        Ok(())
    }

    fn visit(&mut self, version: Version, batch: &dyn EngineData) -> KernelResult<()> {
        if self.needs_protocol() {
            if let Some(protocol) = ReaderProtocolVisitor::find(batch)? {
                self.found.reader_protocol = Some((version, protocol));
            } else if batch.has_top_level_value(PROTOCOL_NAME) == Some(true) {
                return Err(KernelError::MissingProtocol);
            }
        }
        if self.needs_id() {
            if let Some(id) = MetadataIdVisitor::find(batch)? {
                self.found.metadata_id = Some((version, id));
            } else if batch.has_top_level_value(METADATA_NAME) == Some(true) {
                return Err(KernelError::MissingMetadata);
            }
        }
        Ok(())
    }
}

/// The actions a V2 checkpoint must hold. An action is settled once a commit after the checkpoint
/// or the checkpoint itself is seen to hold it: the commit's is the effective one in any case.
struct CheckpointChecks {
    v2: Option<bool>,
    commits_hold_protocol: bool,
    commits_hold_metadata: bool,
    protocol_present: bool,
    metadata_present: bool,
}

impl CheckpointChecks {
    fn protocol_settled(&self) -> bool {
        self.commits_hold_protocol || self.protocol_present
    }

    fn metadata_settled(&self) -> bool {
        self.commits_hold_metadata || self.metadata_present
    }

    fn settled(&self) -> bool {
        self.protocol_settled() && self.metadata_settled()
    }

    /// With both actions settled, the checkpoint's type no longer matters.
    fn finished(&self, replay: &Replay) -> bool {
        replay.complete() && (self.v2 == Some(false) || self.settled())
    }

    /// The leaves to read next. An action a commit holds stays in the projection until the
    /// checkpoint is seen to hold it too: an engine reads adjacent columns with one request, and
    /// leaving out the column between two others would split it.
    fn projection(&self, replay: &Replay) -> SchemaRef {
        let mut fields = replay.fields();
        if self.v2 != Some(false) {
            if !self.protocol_present && !replay.needs_protocol() {
                fields.push(protocol_field(false));
            }
            if !self.metadata_present && !replay.needs_id() {
                fields.push(metadata_field());
            }
        }
        if self.v2.is_none() {
            fields.push(StructField::nullable(
                CHECKPOINT_METADATA,
                StructType::new_unchecked([StructField::nullable("version", DataType::LONG)]),
            ));
        }
        std::sync::Arc::new(StructType::new_unchecked(fields))
    }

    fn visit(
        &mut self,
        replay: &mut Replay,
        file: &LogFile,
        batch: &dyn EngineData,
        projection: &StructType,
    ) -> KernelResult<()> {
        if self.v2.is_none() && has_checkpoint_action(batch, CHECKPOINT_METADATA) {
            self.v2 = Some(true);
        }
        if self.v2 != Some(false) {
            if !self.protocol_present && projection.field(PROTOCOL_NAME).is_some() {
                self.protocol_present = has_checkpoint_action(batch, PROTOCOL_NAME);
            }
            if !self.metadata_present && projection.field(METADATA_NAME).is_some() {
                self.metadata_present = has_checkpoint_action(batch, METADATA_NAME);
            }
        }
        replay
            .visit(file.version(), batch)
            .map_err(|error| {
                KernelError::InvalidCheckpoint(format!("checkpoint {}: {error}", file.location()))
            })
    }
}

fn has_checkpoint_action(batch: &dyn EngineData, name: &str) -> bool {
    batch.has_top_level_value(name).unwrap_or(false)
}

#[derive(Default)]
struct ReaderProtocolVisitor {
    found: Option<RawReaderProtocol>,
}

impl ReaderProtocolVisitor {
    /// The first protocol of `batch` with a reader version.
    fn find(batch: &dyn EngineData) -> KernelResult<Option<RawReaderProtocol>> {
        let mut visitor = Self::default();
        visitor.visit_rows_of(batch)?;
        Ok(visitor.found)
    }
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

impl MetadataIdVisitor {
    /// The first metadata id of `batch`, unless it is empty.
    fn find(batch: &dyn EngineData) -> KernelResult<Option<String>> {
        let mut visitor = Self::default();
        visitor.visit_rows_of(batch)?;
        Ok(visitor.found.filter(|id| !id.is_empty()))
    }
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
