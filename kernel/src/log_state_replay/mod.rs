//! Demand-driven replay of a few protocol and metadata facts.
//!
//! A reader-feature check needs only the latest `minReaderVersion` and `readerFeatures`, and a
//! table-identity check only the latest `metaData.id`. [`replay_log_state`] answers those questions
//! without a full protocol and metadata replay: it reads one file at a time, newest commit first,
//! and stops as soon as the selection is complete. Of a checkpoint it projects only the leaves
//! still needed. Of a commit it projects the same few leaves whatever the selection: a
//! contradictory or damaged action among the lines read is refused even if it was not asked for,
//! and a V2 checkpoint below the commit need not hold an action the commit holds.
//!
//! Replay reads no further than its answer, within a commit too. It can therefore answer from a
//! log that a full read refuses, such as one with a contradicting action later in the commit.

use std::borrow::Cow;
use std::sync::{Arc, LazyLock};

use crate::actions::{METADATA_NAME, PROTOCOL_NAME, RawReaderProtocol};
use crate::engine_data::{GetData, RowVisitor as _, TypedGetData as _};
use crate::expressions::{Expression, Predicate, PredicateRef};
use crate::log_discovery::CompactDiscoveredLog;
use crate::log_file::{LogFile, LogFileKind, LogFileSet};
use crate::log_file_actions::DistinctAction;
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
/// Commits after the checkpoint are read newest first, a batch at a time, until a batch completes
/// the selection; no later batch is taken. If no commit completes it, the checkpoint is read,
/// projecting only the leaves still needed, whose batches are consumed until it is complete. A V2
/// checkpoint must contain the protocol and metadata actions that no replayed commit holds in its
/// top-level file. Sidecars are never read. JSON files are read through the engine's
/// [`JsonHandler::read_json_log_files`], a commit at the length its [`LogFile`] carries, or by the
/// engine's rule for an unknown length.
///
/// The reader facts are returned as written, not validated, so a caller can apply its own
/// refusals before kernel's ([`RawReaderProtocol::validate`]); no writer field is read.
///
/// Two actions of one kind in a commit are different when a reader fact or the id differs. The
/// other fields are not read, and cannot change an answer. A difference in them, or in a batch
/// replay did not take, is for a full read of the log to refuse
/// ([`LogFileActionReader`](crate::log_file_actions::LogFileActionReader)).
///
/// # Errors
///
/// Returns [`KernelError::MissingProtocol`] or [`KernelError::MissingMetadata`] if the files do
/// not answer the selection, or if the newest such action in the batches taken, selected or not,
/// lacks its reader version or its id; an error naming the version if the batches taken of a commit
/// hold two different actions of one kind; [`KernelError::InvalidCheckpoint`] if a V2 checkpoint
/// lacks a protocol or metadata action that no replayed commit holds; and the engine's errors.
///
/// [`JsonHandler::read_json_log_files`]: crate::JsonHandler::read_json_log_files
// @spec CORE-SRD-DLT-5303, CORE-SRD-DLT-5305, CORE-SRD-DLT-5306, CORE-SRD-DLT-5308,
// CORE-SRD-DLT-5309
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
    // @spec CORE-SRD-DLT-5303, CORE-SRD-DLT-5305, CORE-SRD-DLT-5306, CORE-SRD-DLT-5308,
    // CORE-SRD-DLT-5309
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
    /// Whether a replayed commit holds a protocol or metadata action, selected or not. A V2
    /// checkpoint below those commits need not hold it.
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

    fn batches(
        &self,
        engine: &dyn Engine,
        file: &LogFile,
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Box<dyn EngineData>>>> {
        if file.location().path().ends_with(".json") {
            return engine.json_handler().read_json_log_files(
                std::slice::from_ref(file),
                schema,
                predicate,
            );
        }
        let meta = match file.to_file_meta() {
            Some(meta) => meta,
            None => engine.storage_handler().head(file.location())?,
        };
        engine
            .parquet_handler()
            .read_parquet_files(&[meta], schema, predicate)
    }

    /// Reads one commit up to the batch that completes the selection, or to its end if none does,
    /// and takes from what was read each action no newer commit holds.
    fn read(&mut self, engine: &dyn Engine, file: &LogFile) -> KernelResult<()> {
        static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
            let fields = [protocol_field(true), metadata_field()];
            Arc::new(StructType::new_unchecked(fields))
        });
        // The rows that hold neither action, which are most of a commit, change no answer.
        static PRESENT: LazyLock<PredicateRef> = LazyLock::new(|| {
            let present = |name| Predicate::is_not_null(Expression::column([name]));
            Arc::new(Predicate::or(
                present(PROTOCOL_NAME),
                present(METADATA_NAME),
            ))
        });
        let version = file.version();
        let mut protocols = reader_protocols(version);
        let mut ids = metadata_ids(version);
        for batch in self.batches(engine, file, SCHEMA.clone(), Some(PRESENT.clone()))? {
            let batch = batch?;
            visit_actions(&mut protocols, batch.as_ref())?;
            visit_actions(&mut ids, batch.as_ref())?;
            // The rest of a commit can hold a file action per file of the table.
            if (!self.needs_protocol() || protocols.action.is_some())
                && (!self.needs_id() || ids.action.is_some())
            {
                break;
            }
        }
        if let Some(action) = protocols.action.filter(|_| !self.commits_hold_protocol) {
            let protocol = action.checked()?;
            self.commits_hold_protocol = true;
            self.found.reader_protocol = self.want_protocol.then_some((version, protocol));
        }
        if let Some(action) = ids.action.filter(|_| !self.commits_hold_metadata) {
            let id = action.checked()?;
            self.commits_hold_metadata = true;
            self.found.metadata_id = self.want_metadata_id.then_some((version, id));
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
                None => self.batches(engine, file, projection.clone(), None)?,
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

    fn visit_checkpoint(&mut self, version: Version, batch: &dyn EngineData) -> KernelResult<()> {
        if self.needs_protocol() {
            let mut protocols = reader_protocols(version);
            visit_actions(&mut protocols, batch)?;
            if let Some(action) = protocols.action {
                self.found.reader_protocol = Some((version, action.checked()?));
            }
        }
        if self.needs_id() {
            let mut ids = metadata_ids(version);
            visit_actions(&mut ids, batch)?;
            if let Some(action) = ids.action {
                self.found.metadata_id = Some((version, action.checked()?));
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
            .visit_checkpoint(file.version(), batch)
            .map_err(|error| {
                KernelError::InvalidCheckpoint(format!("checkpoint {}: {error}", file.location()))
            })
    }
}

fn has_checkpoint_action(batch: &dyn EngineData, name: &str) -> bool {
    batch.has_top_level_value(name).unwrap_or(false)
}

/// A `protocol` action's reader facts as recorded; a damaged action may lack any of them.
#[derive(Default, PartialEq)]
struct RecordedProtocol {
    min_reader_version: Option<i32>,
    reader_features: Option<Vec<String>>,
}

impl RecordedProtocol {
    fn checked(self) -> KernelResult<RawReaderProtocol> {
        Ok(RawReaderProtocol {
            min_reader_version: self
                .min_reader_version
                .ok_or(KernelError::MissingProtocol)?,
            reader_features: self.reader_features,
        })
    }
}

/// A `metaData` action's id as recorded, empty if the action has none.
#[derive(Default, PartialEq)]
struct RecordedId(String);

impl RecordedId {
    fn checked(self) -> KernelResult<String> {
        match self.0.is_empty() {
            true => Err(KernelError::MissingMetadata),
            false => Ok(self.0),
        }
    }
}

/// Collects the `protocol` actions of one log file, refusing two different ones.
fn reader_protocols(version: Version) -> DistinctAction<RecordedProtocol> {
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
    fn visit_at<'a>(
        row: usize,
        getters: &[&'a dyn GetData<'a>],
    ) -> KernelResult<Option<RecordedProtocol>> {
        let protocol = RecordedProtocol {
            min_reader_version: getters[0].get_opt(row, "protocol.minReaderVersion")?,
            reader_features: getters[1].get_opt(row, "protocol.readerFeatures")?,
        };
        Ok((protocol != RecordedProtocol::default()).then_some(protocol))
    }
    DistinctAction::new(PROTOCOL_NAME, version, &LEAVES, visit_at)
}

/// Collects the `metaData` ids of one log file, refusing two different ones.
fn metadata_ids(version: Version) -> DistinctAction<RecordedId> {
    static LEAVES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
        (
            vec![ColumnName::new([METADATA_NAME, "id"])],
            vec![DataType::STRING],
        )
            .into()
    });
    fn visit_at<'a>(
        row: usize,
        getters: &[&'a dyn GetData<'a>],
    ) -> KernelResult<Option<RecordedId>> {
        let id: Option<String> = getters[0].get_opt(row, "metaData.id")?;
        Ok(id.map(RecordedId))
    }
    DistinctAction::new(METADATA_NAME, version, &LEAVES, visit_at)
}

/// Visits the actions of one kind in `batch`. An action whose projected leaves are all null shows
/// only in the engine's count of the actions, and is recorded as holding nothing.
fn visit_actions<T: PartialEq + Default>(
    actions: &mut DistinctAction<T>,
    batch: &dyn EngineData,
) -> KernelResult<()> {
    let count = batch.top_level_value_count(actions.kind);
    if count == Some(0) {
        return Ok(());
    }
    actions.visited = 0;
    actions.visit_rows_of(batch)?;
    let missing = count.map_or_else(
        || actions.visited == 0 && has_checkpoint_action(batch, actions.kind),
        |count| count > actions.visited,
    );
    if missing {
        actions.push(T::default())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
