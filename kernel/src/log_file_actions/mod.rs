//! Reading one Delta log file's actions, with no state from any other file.
//!
//! [`LogFileActionReader`] reads a single commit, checkpoint part, V2 checkpoint, or sidecar and
//! returns its file actions and per-version facts. It keeps no deduplication state: reconciling
//! the actions of many files is the caller's step (see the protocol's *Action Reconciliation*), so
//! an engine can read the files of a large log in parallel and group their actions by path.
//!
//! Kernel's own action rules apply to every row: an `add` must carry `path`, `partitionValues`,
//! `size`, `modificationTime` and `dataChange`, and a `remove` must carry `path` and `dataChange`.
//! Every file path is passed to
//! [`StorageHandler::check_reference`](crate::StorageHandler::check_reference) as it is read.

use std::sync::{Arc, LazyLock, OnceLock};

use url::Url;

use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::visitors::visit_deletion_vector_at;
use crate::actions::{
    ADD_NAME, Add, DOMAIN_METADATA_NAME, DomainMetadata, METADATA_NAME, Metadata, PROTOCOL_NAME,
    Protocol, REMOVE_NAME, RawProtocol, Remove, SIDECAR_NAME, Sidecar,
};
use crate::engine_data::{GetData, MapItem, RowVisitor, TypedGetData as _};
use crate::log_file::{LogFile, LogFileKind};
use crate::schema::{
    ColumnName, ColumnNamesAndTypes, DataType, SchemaRef, StructField, StructType, ToSchema as _,
};
use crate::utils::require;
use crate::{
    Engine, EngineData, KernelError, KernelResult, KernelResultIterator, ReferenceKind, TableRoot,
    Version,
};

mod reconcile;
#[cfg(test)]
mod tests;

pub use reconcile::{
    FileAction, FileActionReconciler, LogStateFold, PartitionTuple, PathChange, RemoveFacts,
};

/// Which sidecars a checkpoint read reports.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SidecarSelection {
    /// Report no sidecars.
    #[default]
    None,
    /// Report the sidecars a single-file checkpoint names, whatever its file name: a
    /// classic-named checkpoint may follow the V2 spec.
    IfPresent,
}

/// How partition values with an explicit null are reported.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MapNulls {
    /// Omit a key whose value is null, as kernel's scans do.
    #[default]
    Drop,
    /// Report a key whose value is null as present with no value, apart from an absent key.
    Keep,
}

/// What a [`LogFileActionReader`] reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionSelection {
    /// Read `add` and `remove` actions.
    pub file_actions: bool,
    /// Report each file action's raw `stats` text.
    pub stats: bool,
    /// Report each version's `protocol` and `metaData`.
    pub protocol_metadata: bool,
    /// Report the domain metadata of these domains.
    pub domains: Vec<String>,
    /// Which sidecars to report.
    pub sidecars: SidecarSelection,
    /// How partition values with an explicit null are reported.
    pub partition_map: MapNulls,
}

impl Default for ActionSelection {
    /// File actions only, without statistics.
    fn default() -> Self {
        Self {
            file_actions: true,
            stats: false,
            protocol_metadata: false,
            domains: vec![],
            sidecars: SidecarSelection::None,
            partition_map: MapNulls::Drop,
        }
    }
}

/// Counts of a commit's actions and its `dataChange`, known before any of its batches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommitFacts {
    /// The commit version.
    pub version: Version,
    /// The number of `add` actions.
    pub adds: u64,
    /// The number of `remove` actions.
    pub removes: u64,
    /// The number of `protocol` actions.
    pub protocols: u64,
    /// The number of `metaData` actions.
    pub metadata: u64,
    /// The number of other actions.
    pub other: u64,
    /// `false` when every file action records `dataChange = false`, `true` when any records
    /// `true`, and `None` for a commit with no file actions.
    pub data_change: Option<bool>,
}

/// The result of reading one log file.
pub struct LogFileRead {
    /// For a commit, its facts, complete before the first batch; empty for other files.
    pub commit_facts: Vec<CommitFacts>,
    /// The file's actions, in file order.
    pub batches: Box<dyn KernelResultIterator<LogFileActions>>,
}

/// JSON field metadata key for an empty struct projection that reports whether a
/// top-level member is non-null, without decoding its shape or contents.
pub const JSON_ACTION_PRESENCE: &str = "ixt.json.actionPresence";

/// Action presence and version facts discovered without projecting file-action fields.
pub struct CommitDiscoveryFacts {
    /// The commit holds a non-null `add` action.
    pub has_add: bool,
    /// The commit holds a non-null `remove` action.
    pub has_remove: bool,
    /// The commit's protocol and metadata actions, if present.
    pub version: VersionFacts,
}

/// The actions of one batch of a log file.
pub struct LogFileActions {
    /// The batch's `add` and `remove` actions.
    pub file_actions: FileActionBatch,
    /// The selected `protocol`, `metaData` and domain metadata of each version in the batch.
    pub per_version: Vec<VersionFacts>,
    /// The sidecars the batch names, when selected.
    pub sidecars: Vec<LogFile>,
}

/// The selected non-file actions a batch holds for one version.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VersionFacts {
    /// The version.
    pub version: Version,
    /// The `protocol` action as written, if the batch holds one. It is not validated here;
    /// [`RawProtocol::validate`] applies kernel's protocol rules.
    pub protocol: Option<RawProtocol>,
    /// The `metaData` action, if the batch holds one.
    pub metadata: Option<Metadata>,
    /// The selected domains' `domainMetadata` actions, including removals.
    pub domains: Vec<DomainMetadata>,
}

/// Whether a file action adds or removes a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FileActionKind {
    /// An `add` action.
    Add,
    /// A `remove` action.
    Remove,
}

/// One file action, borrowed from the batch it was read in.
///
/// String values (the path, partition values, statistics) are borrowed from the data the engine
/// read, so a value a dictionary-encoded column repeats is not copied per row.
#[derive(Debug, Clone)]
pub struct FileActionRef<'a> {
    /// Whether the action adds or removes the file.
    pub kind: FileActionKind,
    /// The version of the file the action was read from.
    pub version: Version,
    /// The `path` as the log recorded it.
    pub path: &'a str,
    /// The path resolved against the table root (and checked with the engine).
    pub location: &'a Url,
    /// The deletion vector descriptor, if any.
    pub deletion_vector: Option<DeletionVectorDescriptor>,
    /// The file size. Always present on an `add`.
    pub size: Option<i64>,
    /// The modification time. Always present on an `add`.
    pub modification_time: Option<i64>,
    /// The `dataChange` flag.
    pub data_change: bool,
    /// The partition values, or `None` for a `remove` that recorded none.
    pub partition_values: Option<PartitionValues<'a>>,
    /// The raw `stats` text, when selected and recorded.
    pub stats: Option<&'a str>,
    /// The `clusteringProvider` of an `add`, if recorded.
    pub clustering_provider: Option<&'a str>,
}

impl FileActionRef<'_> {
    /// The deletion vector's unique id, as kernel identifies a logical file by
    /// `(path, deletionVector.uniqueId)`, or `None` without a deletion vector.
    pub fn dv_unique_id(&self) -> Option<String> {
        self.deletion_vector
            .as_ref()
            .map(DeletionVectorDescriptor::legacy_unique_id)
    }
}

/// A file action's partition values, borrowed from the batch, reported as the selection's
/// [`MapNulls`] says.
#[derive(Clone)]
pub struct PartitionValues<'a> {
    map: MapItem<'a>,
    nulls: MapNulls,
}

impl<'a> PartitionValues<'a> {
    /// The entries in recorded order. A value is `None` for an explicit null, reported only under
    /// [`MapNulls::Keep`].
    pub fn iter(&self) -> impl Iterator<Item = (&'a str, Option<&'a str>)> + '_ {
        let keep = self.nulls == MapNulls::Keep;
        self.map
            .entries_with_nulls()
            .filter(move |(_, value)| keep || value.is_some())
    }

    /// The value of `key`: `None` when absent, `Some(None)` for an explicit null under
    /// [`MapNulls::Keep`].
    pub fn get(&self, key: &str) -> Option<Option<&'a str>> {
        self.iter()
            .filter(|(k, _)| *k == key)
            .last()
            .map(|(_, value)| value)
    }
}

impl std::fmt::Debug for PartitionValues<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

/// A batch of `add` and `remove` actions, visited without copying their strings.
pub struct FileActionBatch {
    data: Option<Box<dyn EngineData>>,
    /// The batch rows holding a reported file action, with their resolved locations.
    rows: Vec<(usize, Url)>,
    version: Version,
    stats: bool,
    nulls: MapNulls,
}

impl FileActionBatch {
    /// The number of file actions in the batch.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether the batch holds no file action.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Calls `f` with each file action, in batch order.
    pub fn for_each(
        &self,
        f: impl FnMut(FileActionRef<'_>) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let Some(data) = &self.data else {
            return Ok(());
        };
        let mut visitor = FileActionRowVisitor {
            batch: self,
            next: 0,
            f,
        };
        visitor.visit_rows_of(data.as_ref())
    }

    fn empty(version: Version, selection: &ActionSelection) -> Self {
        Self {
            data: None,
            rows: vec![],
            version,
            stats: selection.stats,
            nulls: selection.partition_map,
        }
    }
}

/// Reads one log file's actions.
pub struct LogFileActionReader {
    root: TableRoot,
    selection: ActionSelection,
    /// The read schema of a commit, the same for every commit this reader reads.
    commit_schema: OnceLock<SchemaRef>,
}

impl LogFileActionReader {
    /// Creates a reader for files of the table at `root`.
    pub fn new(root: &TableRoot, selection: ActionSelection) -> Self {
        Self {
            root: root.clone(),
            selection,
            commit_schema: OnceLock::new(),
        }
    }

    /// Discovers the kinds of file actions and the version facts in a commit. The Add and Remove
    /// columns request shape-independent presence. Call [`Self::read`] to validate them.
    ///
    /// # Errors
    ///
    /// Returns an error for a non-commit file, invalid version facts, or a failed read.
    // @spec CORE-DKE-KRN-019
    pub fn discover_commit(
        &self,
        engine: &dyn Engine,
        file: &LogFile,
    ) -> KernelResult<CommitDiscoveryFacts> {
        require!(
            file.kind() == LogFileKind::Commit,
            KernelError::unsupported("commit discovery requires a commit file")
        );
        static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
            Arc::new(StructType::new_unchecked([
                StructField::nullable(ADD_NAME, StructType::new_unchecked([]))
                    .with_metadata([(JSON_ACTION_PRESENCE, true)]),
                StructField::nullable(REMOVE_NAME, StructType::new_unchecked([]))
                    .with_metadata([(JSON_ACTION_PRESENCE, true)]),
                StructField::nullable(PROTOCOL_NAME, Protocol::to_schema()),
                StructField::nullable(METADATA_NAME, Metadata::to_schema()),
            ]))
        });
        let mut out = CommitDiscoveryFacts {
            has_add: false,
            has_remove: false,
            version: VersionFacts {
                version: file.version(),
                ..Default::default()
            },
        };
        for batch in read_batches(engine, file, SCHEMA.clone()).map_err(|e| not_found(e, file))? {
            let batch = batch.map_err(|e| not_found(e, file))?;
            let present = |name| {
                batch.has_top_level_value(name).ok_or_else(|| {
                    KernelError::unsupported("the engine cannot report file-action presence")
                })
            };
            out.has_add = out.has_add || present(ADD_NAME)?;
            out.has_remove = out.has_remove || present(REMOVE_NAME)?;
            let mut facts = VersionFactsVisitor {
                facts: out.version,
                domains: &[],
            };
            facts.visit_protocol_metadata(batch.as_ref())?;
            out.version = facts.facts;
        }
        Ok(out)
    }

    /// Reads `file`, a commit, checkpoint part, V2 checkpoint, or sidecar.
    ///
    /// A commit is read whole before its first batch is returned, so its [`CommitFacts`] are
    /// complete. Remove actions in a checkpoint or sidecar are tombstones and are not reported.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::LogFileNotFound`] if the file does not exist, an error if an action
    /// lacks a field the protocol requires, the engine's error if it refuses a file path, and
    /// [`KernelError::Unsupported`] for a CRC file.
    pub fn read(&self, engine: &dyn Engine, file: &LogFile) -> KernelResult<LogFileRead> {
        let is_commit = file.kind() == LogFileKind::Commit;
        require!(
            file.kind() != LogFileKind::Crc,
            KernelError::unsupported("a checksum file holds no actions")
        );
        let schema = if is_commit {
            self.commit_schema
                .get_or_init(|| self.read_schema(file))
                .clone()
        } else {
            self.read_schema(file)
        };
        let batches = read_batches(engine, file, schema).map_err(|e| not_found(e, file))?;
        let context = Arc::new(ReadContext {
            root: self.root.clone(),
            selection: self.selection.clone(),
            version: file.version(),
            tombstones: !is_commit,
            sidecars: self.selection.sidecars == SidecarSelection::IfPresent
                && matches!(
                    file.kind(),
                    LogFileKind::ClassicCheckpoint | LogFileKind::V2Checkpoint
                ),
            log_root: self.root.log_root()?,
        });
        if !is_commit {
            let engine_storage = engine.storage_handler();
            let file = file.clone();
            let batches = batches.map(move |batch| {
                let batch = batch.map_err(|e| not_found(e, &file))?;
                context.process(engine_storage.as_ref(), batch)
            });
            return Ok(LogFileRead {
                commit_facts: vec![],
                batches: Box::new(batches),
            });
        }
        // A commit is held whole so its facts precede its first batch.
        let batches: Vec<Box<dyn EngineData>> = batches
            .collect::<KernelResult<_>>()
            .map_err(|e| not_found(e, file))?;
        let mut facts = CommitFactsVisitor {
            facts: CommitFacts {
                version: file.version(),
                ..Default::default()
            },
        };
        for batch in &batches {
            facts.visit_rows_of(batch.as_ref())?;
        }
        let storage = engine.storage_handler();
        let processed = batches
            .into_iter()
            .map(|batch| context.process(storage.as_ref(), batch))
            .collect::<KernelResult<Vec<_>>>()?;
        Ok(LogFileRead {
            commit_facts: vec![facts.facts],
            batches: Box::new(processed.into_iter().map(Ok)),
        })
    }

    fn read_schema(&self, file: &LogFile) -> SchemaRef {
        let is_commit = file.kind() == LogFileKind::Commit;
        let mut fields = Vec::new();
        if self.selection.file_actions || is_commit {
            let stats = self.selection.stats;
            fields.push(StructField::nullable(ADD_NAME, add_schema(stats)));
            fields.push(StructField::nullable(REMOVE_NAME, remove_schema(stats)));
        }
        if self.selection.protocol_metadata || is_commit {
            fields.push(StructField::nullable(PROTOCOL_NAME, Protocol::to_schema()));
            fields.push(StructField::nullable(METADATA_NAME, Metadata::to_schema()));
        }
        if !self.selection.domains.is_empty() {
            fields.push(StructField::nullable(
                DOMAIN_METADATA_NAME,
                DomainMetadata::to_schema(),
            ));
        }
        if self.selection.sidecars == SidecarSelection::IfPresent && !is_commit {
            fields.push(StructField::nullable(SIDECAR_NAME, Sidecar::to_schema()));
        }
        Arc::new(StructType::new_unchecked(fields))
    }
}

// === Reading ===

fn read_batches(
    engine: &dyn Engine,
    file: &LogFile,
    schema: SchemaRef,
) -> KernelResult<Box<dyn KernelResultIterator<Box<dyn EngineData>>>> {
    let is_json = file.location().path().ends_with(".json");
    if is_json {
        return engine
            .json_handler()
            .read_json_log_files(std::slice::from_ref(file), schema, None);
    }
    let meta = match file.to_file_meta() {
        Some(meta) => meta,
        // A Parquet file is read by ranges, so its length is needed first.
        None => engine.storage_handler().head(file.location())?,
    };
    engine
        .parquet_handler()
        .read_parquet_files(&[meta], schema, None)
}

/// Names a missing file as one discovery took by name.
fn not_found(error: KernelError, file: &LogFile) -> KernelError {
    match error.without_backtrace() {
        KernelError::FileNotFound(_) => KernelError::LogFileNotFound {
            taken_by_name: file.size().is_none(),
            path: file.location().to_string(),
        },
        _ => error,
    }
}

struct ReadContext {
    root: TableRoot,
    log_root: Url,
    selection: ActionSelection,
    version: Version,
    tombstones: bool,
    sidecars: bool,
}

impl ReadContext {
    fn process(
        &self,
        storage: &dyn crate::StorageHandler,
        batch: Box<dyn EngineData>,
    ) -> KernelResult<LogFileActions> {
        let mut file_actions = FileActionBatch::empty(self.version, &self.selection);
        if self.selection.file_actions {
            let mut rows = ValidatingVisitor {
                root: self.root.as_url(),
                storage,
                skip_removes: self.tombstones,
                rows: vec![],
            };
            rows.visit_rows_of(batch.as_ref())?;
            file_actions.rows = rows.rows;
        }
        let mut per_version = Vec::new();
        if self.selection.protocol_metadata || !self.selection.domains.is_empty() {
            let mut facts = VersionFactsVisitor {
                facts: VersionFacts {
                    version: self.version,
                    ..Default::default()
                },
                domains: &self.selection.domains,
            };
            if self.selection.protocol_metadata {
                facts.visit_protocol_metadata(batch.as_ref())?;
            }
            if !self.selection.domains.is_empty() {
                facts.visit_rows_of(batch.as_ref())?;
            }
            let facts = facts.facts;
            if facts.protocol.is_some() || facts.metadata.is_some() || !facts.domains.is_empty() {
                per_version.push(facts);
            }
        }
        let mut sidecars = Vec::new();
        if self.sidecars {
            let mut visitor = crate::actions::visitors::SidecarVisitor::default();
            visitor.visit_rows_of(batch.as_ref())?;
            for sidecar in visitor.sidecars {
                let file = sidecar.to_filemeta(&self.log_root)?;
                storage.check_reference(ReferenceKind::Sidecar, &sidecar.path, &file.location)?;
                sidecars.push(
                    LogFile::sidecar(file.location, self.version, Some(file.size))?
                        .with_last_modified(file.last_modified),
                );
            }
        }
        if !file_actions.rows.is_empty() {
            file_actions.data = Some(batch);
        }
        Ok(LogFileActions {
            file_actions,
            per_version,
            sidecars,
        })
    }
}

// === Schemas ===

/// The `add` fields read: the protocol's required fields, the deletion vector, statistics when
/// selected, and the clustering provider.
fn add_schema(stats: bool) -> StructType {
    project(&Add::to_schema(), ADD_FIELDS, stats)
}

fn remove_schema(stats: bool) -> StructType {
    project(&Remove::to_schema(), REMOVE_FIELDS, stats)
}

const ADD_FIELDS: &[&str] = &[
    "path",
    "partitionValues",
    "size",
    "modificationTime",
    "dataChange",
    "stats",
    "deletionVector",
    "clusteringProvider",
];

const REMOVE_FIELDS: &[&str] = &[
    "path",
    "partitionValues",
    "size",
    "dataChange",
    "stats",
    "deletionVector",
    "modificationTime",
];

fn project(schema: &StructType, names: &[&str], stats: bool) -> StructType {
    StructType::new_unchecked(
        schema
            .fields()
            .filter(|field| names.contains(&field.name().as_str()))
            .filter(|field| stats || field.name() != "stats")
            .cloned(),
    )
}

/// The leaves of the file-action read schema, in getter order, and the index of each named leaf.
struct FileActionLeaves {
    leaves: ColumnNamesAndTypes,
    indices: OnceLock<Indices>,
}

impl FileActionLeaves {
    fn new(stats: bool) -> Self {
        let add = add_schema(stats).leaves(ADD_NAME);
        let remove = remove_schema(stats).leaves(REMOVE_NAME);
        let (add_names, add_types) = add.as_ref();
        let (remove_names, remove_types) = remove.as_ref();
        let names = add_names
            .iter()
            .chain(remove_names)
            .cloned()
            .collect::<Vec<_>>();
        let types = add_types
            .iter()
            .chain(remove_types)
            .cloned()
            .collect::<Vec<_>>();
        Self {
            leaves: (names, types).into(),
            indices: OnceLock::new(),
        }
    }

    fn index(&self, path: &[&str]) -> Option<usize> {
        let name = ColumnName::new(path.iter().copied());
        self.leaves.as_ref().0.iter().position(|n| *n == name)
    }
}

static LEAVES_WITH_STATS: LazyLock<FileActionLeaves> =
    LazyLock::new(|| FileActionLeaves::new(true));
static LEAVES_WITHOUT_STATS: LazyLock<FileActionLeaves> =
    LazyLock::new(|| FileActionLeaves::new(false));

/// Getter indices of one action's fields.
#[derive(Clone, Copy)]
struct ActionIndices {
    path: usize,
    partition_values: usize,
    size: usize,
    modification_time: Option<usize>,
    data_change: usize,
    stats: Option<usize>,
    deletion_vector: usize,
    clustering_provider: Option<usize>,
}

#[derive(Clone, Copy)]
struct Indices {
    add: ActionIndices,
    remove: ActionIndices,
}

fn indices(leaves: &FileActionLeaves) -> KernelResult<Indices> {
    if let Some(found) = leaves.indices.get() {
        return Ok(*found);
    }
    let find = |action: &str, field: &str| {
        leaves.index(&[action, field]).ok_or_else(|| {
            KernelError::internal_error(format!("file action leaf {action}.{field} missing"))
        })
    };
    let action = |name: &str| -> KernelResult<ActionIndices> {
        Ok(ActionIndices {
            path: find(name, "path")?,
            partition_values: find(name, "partitionValues")?,
            size: find(name, "size")?,
            modification_time: find(name, "modificationTime").ok(),
            data_change: find(name, "dataChange")?,
            stats: find(name, "stats").ok(),
            deletion_vector: leaves
                .index(&[name, "deletionVector", "storageType"])
                .ok_or_else(|| KernelError::internal_error("deletion vector leaves missing"))?,
            clustering_provider: find(name, "clusteringProvider").ok(),
        })
    };
    let found = Indices {
        add: action(ADD_NAME)?,
        remove: action(REMOVE_NAME)?,
    };
    Ok(*leaves.indices.get_or_init(|| found))
}

fn leaves_for(stats: bool) -> &'static FileActionLeaves {
    if stats {
        &LEAVES_WITH_STATS
    } else {
        &LEAVES_WITHOUT_STATS
    }
}

// === Visitors ===

/// Validates each file action, resolves and checks its path, and records the rows to report.
struct ValidatingVisitor<'s> {
    root: &'s Url,
    storage: &'s dyn crate::StorageHandler,
    skip_removes: bool,
    rows: Vec<(usize, Url)>,
}

impl RowVisitor for ValidatingVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        // Validation needs no statistics.
        LEAVES_WITHOUT_STATS.leaves.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let ix = indices(&LEAVES_WITHOUT_STATS)?;
        for row in 0..row_count {
            let path = if let Some(path) = getters[ix.add.path].get_str(row, "add.path")? {
                // The protocol requires these on every add.
                let _: i64 = getters[ix.add.size].get(row, "add.size")?;
                let modification_time = ix.add.modification_time.ok_or_else(|| {
                    KernelError::internal_error("add.modificationTime leaf missing")
                })?;
                let _: i64 = getters[modification_time].get(row, "add.modificationTime")?;
                let _: bool = getters[ix.add.data_change].get(row, "add.dataChange")?;
                require!(
                    getters[ix.add.partition_values]
                        .get_map(row, "add.partitionValues")?
                        .is_some(),
                    KernelError::missing_data("add.partitionValues")
                );
                path
            } else if let Some(path) = getters[ix.remove.path].get_str(row, "remove.path")? {
                let _: bool = getters[ix.remove.data_change].get(row, "remove.dataChange")?;
                if self.skip_removes {
                    continue;
                }
                path
            } else {
                continue;
            };
            let location = self.root.join(path)?;
            self.storage
                .check_reference(ReferenceKind::DataFile, path, &location)?;
            self.rows.push((row, location));
        }
        Ok(())
    }
}

/// Hands each recorded row to the caller as a [`FileActionRef`].
struct FileActionRowVisitor<'b, F> {
    batch: &'b FileActionBatch,
    next: usize,
    f: F,
}

impl<F: FnMut(FileActionRef<'_>) -> KernelResult<()>> RowVisitor for FileActionRowVisitor<'_, F> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        leaves_for(self.batch.stats).leaves.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let batch = self.batch;
        let ix = indices(leaves_for(batch.stats))?;
        for (row, location) in &batch.rows[self.next..] {
            let row = *row;
            if row >= row_count {
                break;
            }
            self.next += 1;
            let (kind, a) = match getters[ix.add.path].get_str(row, "add.path")? {
                Some(_) => (FileActionKind::Add, ix.add),
                None => (FileActionKind::Remove, ix.remove),
            };
            let name = if kind == FileActionKind::Add {
                ADD_NAME
            } else {
                REMOVE_NAME
            };
            let path = getters[a.path].get_str(row, name)?.unwrap_or_default();
            let partition_values =
                getters[a.partition_values]
                    .get_map(row, name)?
                    .map(|map| PartitionValues {
                        map,
                        nulls: batch.nulls,
                    });
            let action = FileActionRef {
                kind,
                version: batch.version,
                path,
                location,
                deletion_vector: visit_deletion_vector_at(row, &getters[a.deletion_vector..])?,
                size: getters[a.size].get_long(row, name)?,
                modification_time: match a.modification_time {
                    Some(i) => getters[i].get_long(row, name)?,
                    None => None,
                },
                data_change: getters[a.data_change].get(row, name)?,
                partition_values,
                stats: match a.stats {
                    Some(i) => getters[i].get_str(row, name)?,
                    None => None,
                },
                clustering_provider: match a.clustering_provider {
                    Some(i) if kind == FileActionKind::Add => getters[i].get_str(row, name)?,
                    _ => None,
                },
            };
            (self.f)(action)?;
        }
        Ok(())
    }
}

/// Counts a commit's actions.
struct CommitFactsVisitor {
    facts: CommitFacts,
}

impl RowVisitor for CommitFactsVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static LEAVES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            (
                vec![
                    ColumnName::new([ADD_NAME, "path"]),
                    ColumnName::new([ADD_NAME, "dataChange"]),
                    ColumnName::new([REMOVE_NAME, "path"]),
                    ColumnName::new([REMOVE_NAME, "dataChange"]),
                    ColumnName::new([PROTOCOL_NAME, "minReaderVersion"]),
                    ColumnName::new([METADATA_NAME, "id"]),
                ],
                vec![
                    DataType::STRING,
                    DataType::BOOLEAN,
                    DataType::STRING,
                    DataType::BOOLEAN,
                    DataType::INTEGER,
                    DataType::STRING,
                ],
            )
                .into()
        });
        LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let facts = &mut self.facts;
        for row in 0..row_count {
            let change = if getters[0].get_str(row, "add.path")?.is_some() {
                facts.adds += 1;
                getters[1].get_bool(row, "add.dataChange")?
            } else if getters[2].get_str(row, "remove.path")?.is_some() {
                facts.removes += 1;
                getters[3].get_bool(row, "remove.dataChange")?
            } else {
                if getters[4]
                    .get_int(row, "protocol.minReaderVersion")?
                    .is_some()
                {
                    facts.protocols += 1;
                } else if getters[5].get_str(row, "metaData.id")?.is_some() {
                    facts.metadata += 1;
                } else {
                    facts.other += 1;
                }
                continue;
            };
            let change = change.unwrap_or(true);
            facts.data_change = Some(facts.data_change.unwrap_or(false) || change);
        }
        Ok(())
    }
}

/// Visits every row of one action kind (`protocol` or `metaData`), keeping the action and
/// refusing a second, different one.
pub(crate) struct DistinctAction<T: 'static> {
    pub(crate) kind: &'static str,
    version: Version,
    leaves: &'static LazyLock<ColumnNamesAndTypes>,
    visit_at: for<'a> fn(usize, &[&'a dyn GetData<'a>]) -> KernelResult<Option<T>>,
    pub(crate) action: Option<T>,
    /// The number of actions visited.
    pub(crate) visited: usize,
}

impl<T: PartialEq> DistinctAction<T> {
    pub(crate) fn new(
        kind: &'static str,
        version: Version,
        leaves: &'static LazyLock<ColumnNamesAndTypes>,
        visit_at: for<'a> fn(usize, &[&'a dyn GetData<'a>]) -> KernelResult<Option<T>>,
    ) -> Self {
        Self {
            kind,
            version,
            leaves,
            visit_at,
            action: None,
            visited: 0,
        }
    }

    pub(crate) fn push(&mut self, action: T) -> KernelResult<()> {
        self.visited += 1;
        match &self.action {
            None => self.action = Some(action),
            Some(kept) => require!(
                *kept == action,
                KernelError::generic(format!(
                    "the log holds two different {} actions at version {}",
                    self.kind, self.version
                ))
            ),
        }
        Ok(())
    }
}

impl<T: PartialEq> RowVisitor for DistinctAction<T> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        self.leaves.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            if let Some(action) = (self.visit_at)(row, getters)? {
                self.push(action)?;
            }
        }
        Ok(())
    }
}

/// Collects a batch's `protocol`, `metaData` and selected domain metadata.
struct VersionFactsVisitor<'d> {
    facts: VersionFacts,
    domains: &'d [String],
}

impl VersionFactsVisitor<'_> {
    /// Takes the batch's `protocol` and `metaData`. The Delta protocol allows at most one of each
    /// per version, so two different actions of one kind fail naming the kind and the version;
    /// two identical ones are one action, including across batches.
    fn visit_protocol_metadata(&mut self, batch: &dyn EngineData) -> KernelResult<()> {
        let version = self.facts.version;
        let mut protocol = DistinctAction {
            kind: "protocol",
            version,
            leaves: &crate::actions::visitors::PROTOCOL_LEAVES,
            visit_at: crate::actions::visitors::visit_raw_protocol_at,
            action: self.facts.protocol.take(),
            visited: 0,
        };
        protocol.visit_rows_of(batch)?;
        let mut metadata = DistinctAction {
            kind: "metaData",
            version,
            leaves: &crate::actions::visitors::METADATA_LEAVES,
            visit_at: crate::actions::visitors::visit_metadata_at,
            action: self.facts.metadata.take(),
            visited: 0,
        };
        metadata.visit_rows_of(batch)?;
        self.facts.protocol = protocol.action;
        self.facts.metadata = metadata.action;
        Ok(())
    }
}

impl RowVisitor for VersionFactsVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static LEAVES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| DomainMetadata::to_schema().leaves(DOMAIN_METADATA_NAME));
        LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            let Some(domain) = getters[0].get_str(row, "domainMetadata.domain")? else {
                continue;
            };
            if !self.domains.iter().any(|d| d == domain) {
                continue;
            }
            let configuration: String = getters[1].get(row, "domainMetadata.configuration")?;
            let removed: bool = getters[2].get(row, "domainMetadata.removed")?;
            self.facts.domains.push(if removed {
                DomainMetadata::remove(domain.to_string(), configuration)
            } else {
                DomainMetadata::new(domain.to_string(), configuration)
            });
        }
        Ok(())
    }
}
