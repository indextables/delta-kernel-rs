//! Discovery of a table's log files without building a [`Snapshot`](crate::Snapshot).
//!
//! [`LogDiscovery`] finds the checkpoint and commits that describe a table at its latest version
//! (or a bounded one) and returns them as a [`DiscoveredLog`]. A connector chooses how each half is
//! found, trading requests against what it already knows:
//!
//! - the checkpoint, from `_last_checkpoint`, from files the connector names, or from none;
//! - the commits, by listing the log, by probing each expected commit by name, or from names the
//!   connector already knows (no request).
//!
//! Discovery reads no file contents beyond `_last_checkpoint`, and it validates only the shape of
//! what it finds: one complete checkpoint and contiguous commits after it. Building a snapshot
//! from the result, or reading the files, is a separate step.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use tracing::{debug, info};
use url::Url;

use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::log_file::{LogFile, LogFileKind, LogFileSet, validate_commit_versions};
use crate::log_segment_files::{
    CheckpointHandling, ListingAccumulator, ListingMetadata, LogSegmentFiles, should_process,
};
use crate::metrics::{MetricId, SnapshotLoadMetricContext, SnapshotLoadType};
use crate::path::{
    LogPathFileType, ParsedLogPath, VERSION_LEN, classify_log_name, is_delta_log_directory,
};
use crate::utils::require;
use crate::{
    Engine, FileMeta, FileSize, KernelError, KernelResult, KernelResultIterator, ReferenceKind,
    ShallowFile, StorageHandler, TableRoot, Version,
};

/// Where [`LogDiscovery`] finds the checkpoint it starts from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckpointSource {
    /// Read `_last_checkpoint` once. When the hint is missing or unusable, discovery proceeds as
    /// for [`CheckpointSource::None`].
    ReadLastCheckpoint {
        /// What to do when the checkpoint the hint names does not exist.
        on_missing: MissingHintedCheckpoint,
    },
    /// The parts of a checkpoint the caller already knows, taken by name with no request.
    Known(Vec<LogFile>),
    /// No hint. A listing starts at version 0 and selects the newest complete checkpoint it lists;
    /// discovery by name uses no checkpoint.
    None,
}

/// What [`LogDiscovery`] does when the checkpoint named by `_last_checkpoint` does not exist.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MissingHintedCheckpoint {
    /// Fail with [`KernelError::InvalidCheckpoint`], as a snapshot build does.
    #[default]
    Fail,
    /// Start from the newest complete checkpoint below the hinted version, or from version 0 when
    /// there is none, as delta-spark recovers.
    RecoverOlder,
}

/// How [`LogDiscovery`] finds the commits after its checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitDiscovery {
    /// List the log directory (without descending into its subdirectories).
    List,
    /// Probe each commit after `after` by name, in version order, until `stop` ends the probe.
    ProbeByName {
        /// The last version known to exist; probing starts at the version after it.
        after: Version,
        /// When the probe stops.
        stop: ProbeStop,
    },
    /// Take the commits `from..=through` by name with no request. `sizes` gives the lengths the
    /// caller knows; a commit without one has an unknown size.
    Known {
        /// The first commit version.
        from: Version,
        /// The last commit version (inclusive).
        through: Version,
        /// Known commit lengths, by version.
        sizes: Vec<(Version, FileSize)>,
    },
}

/// When a [`CommitDiscovery::ProbeByName`] probe stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeStop {
    /// Stop at the first commit that does not exist.
    UntilNotFound,
    /// After finding this many new commits, read `_last_checkpoint` once; when it names a
    /// checkpoint newer than the last commit found, continue from that checkpoint. Probing still
    /// ends at the first commit that does not exist.
    ContinueFromHintAfter(u64),
    /// Stop at the first commit that would take the found commits over either bound, without
    /// including it, reading no hint and making no further request.
    StopOver {
        /// The most commits to include.
        max_commits: u64,
        /// The most commit bytes to include.
        max_bytes: u64,
    },
}

/// A commit found by a by-name probe, with the engine's evidence for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbedCommit {
    /// The commit version.
    pub version: Version,
    /// The metadata [`StorageHandler::probe`] returned.
    pub file: FileMeta,
}

/// A bounded by-name walk whose caller consumes each probe response before advancing.
pub struct BoundedCommitProbe {
    log_root: Url,
    next: Option<Version>,
    remaining_commits: u64,
    remaining_bytes: u64,
}

/// One result of a bounded by-name walk.
pub enum BoundedCommitStep {
    /// The next commit fits the bound.
    Commit(ProbedCommit),
    /// The next commit is the first outside the bound. The walk is complete.
    OverBound(ProbedCommit),
    /// The next commit is absent, or the walk has already completed.
    Complete,
}

impl BoundedCommitProbe {
    /// Creates the walk after `after`, without reading a checkpoint or sending a request.
    pub fn new(
        root: &TableRoot,
        after: Version,
        max_commits: u64,
        max_bytes: u64,
    ) -> KernelResult<Self> {
        Ok(Self {
            log_root: root.log_root()?,
            next: after.checked_add(1),
            remaining_commits: max_commits,
            remaining_bytes: max_bytes,
        })
    }

    /// Probes at most one commit. An absent or over-bound commit ends the walk.
    // @spec CORE-DKE-STO-011
    pub fn step(&mut self, engine: &dyn Engine) -> KernelResult<BoundedCommitStep> {
        let Some(version) = self.next else {
            return Ok(BoundedCommitStep::Complete);
        };
        let url = commit_url(&self.log_root, version)?;
        let Some(file) = engine.storage_handler().probe(&url)? else {
            self.next = None;
            return Ok(BoundedCommitStep::Complete);
        };
        let commit = ProbedCommit { version, file };
        if self.remaining_commits == 0 || commit.file.size > self.remaining_bytes {
            self.next = None;
            return Ok(BoundedCommitStep::OverBound(commit));
        }
        self.next = version.checked_add(1);
        self.remaining_commits -= 1;
        self.remaining_bytes -= commit.file.size;
        Ok(BoundedCommitStep::Commit(commit))
    }
}

/// The log files [`LogDiscovery::run`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DiscoveredLog {
    /// The checkpoint and the contiguous commits after it.
    pub files: LogFileSet,
    /// The original commits of the window set by [`LogDiscovery::with_original_commits`], in
    /// ascending order, including any a newer checkpoint covers. Empty without a window.
    pub original_commits: Vec<LogFile>,
    /// The version the files describe.
    pub latest: Version,
    /// The commits a by-name probe found, in the order probed.
    pub probed: Vec<ProbedCommit>,
    /// The commit at which a [`ProbeStop::StopOver`] probe stopped, which `files` excludes.
    pub stopped_over: Option<Version>,
    /// Whether discovery listed the log.
    pub listed: bool,
}

/// Finds a table's log files without building a snapshot.
///
/// By default discovery reads `_last_checkpoint`, fails if the checkpoint it names is missing, and
/// lists the commits after it, as a snapshot build does.
///
/// # Example
///
/// ```no_run
/// # use delta_kernel::log_discovery::{CheckpointSource, CommitDiscovery, LogDiscovery, ProbeStop};
/// # use delta_kernel::{Engine, TableRoot};
/// # fn example(engine: &dyn Engine, root: TableRoot) -> delta_kernel::KernelResult<()> {
/// // Find the commits after version 41 by name, with no listing and no hint read.
/// let discovered = LogDiscovery::new(root)
///     .with_checkpoint_source(CheckpointSource::None)
///     .with_commit_discovery(CommitDiscovery::ProbeByName {
///         after: 41,
///         stop: ProbeStop::UntilNotFound,
///     })
///     .run(engine)?;
/// println!("latest version: {}", discovered.latest);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct LogDiscovery {
    root: TableRoot,
    checkpoint: CheckpointSource,
    commits: CommitDiscovery,
    original_from: Option<Version>,
    end: Option<Version>,
}

/// An ordered log with a validated replay range and deferred file locations.
pub struct CompactDiscoveredLog {
    log_root: Url,
    checkpoint_parts: Vec<CompactLogPath>,
    commits: Vec<CompactLogPath>,
    original_commits: Vec<CompactLogPath>,
    latest: Version,
    had_full_entries: bool,
}

impl CompactDiscoveredLog {
    /// The latest version described by the listing.
    pub fn latest(&self) -> Version {
        self.latest
    }

    /// Count and total encoded location bytes of all selected files.
    pub fn materialized_input(&self) -> (usize, usize) {
        self.checkpoint_parts
            .iter()
            .chain(&self.commits)
            .chain(&self.original_commits)
            .fold((0, 0usize), |(count, bytes), path| {
                (count + 1, bytes.saturating_add(self.location_len(path)))
            })
    }

    /// The longest encoded location in the replay inputs.
    pub fn replay_location_len(&self) -> usize {
        let commits = if self.had_full_entries {
            self.commits
                .iter()
                .map(|path| self.location_len(path))
                .max()
                .unwrap_or(0)
        } else {
            self.commits
                .first()
                .map_or(0, |path| self.location_len(path))
        };
        self.checkpoint_parts
            .iter()
            .map(|path| self.location_len(path))
            .fold(commits, usize::max)
    }

    fn location_len(&self, path: &CompactLogPath) -> usize {
        match &path.location {
            ListedLocation::Full(metadata) => metadata.location.as_str().len(),
            ListedLocation::Relative { .. } => {
                let name_len = if path.filename.is_empty() {
                    VERSION_LEN + ".json".len()
                } else {
                    path.filename.len()
                };
                self.log_root.as_str().len() + name_len
            }
        }
    }

    /// Materializes the selected discovery result and original commit window.
    pub fn into_discovered(self) -> KernelResult<DiscoveredLog> {
        let materialize = |paths: Vec<CompactLogPath>| {
            paths
                .into_iter()
                .map(|path| materialize_file(&self.log_root, &path))
                .collect::<KernelResult<Vec<_>>>()
        };
        let files = LogFileSet::try_new(
            materialize(self.checkpoint_parts)?,
            materialize(self.commits)?,
        )?;
        Ok(DiscoveredLog {
            files,
            original_commits: materialize(self.original_commits)?,
            latest: self.latest,
            probed: Vec::new(),
            stopped_over: None,
            listed: true,
        })
    }

    pub(crate) fn replay_commits(&self, upto: Version) -> impl KernelResultIterator<LogFile> + '_ {
        self.commits
            .iter()
            .rev()
            .filter(move |path| path.version <= upto)
            .map(|path| materialize_file(&self.log_root, path))
    }

    pub(crate) fn replay_checkpoint(
        &self,
        upto: Version,
    ) -> impl KernelResultIterator<LogFile> + '_ {
        self.checkpoint_parts
            .iter()
            .filter(move |path| path.version <= upto)
            .map(|path| materialize_file(&self.log_root, path))
    }
}

#[derive(Clone)]
enum ListedLocation {
    Full(Box<FileMeta>),
    Relative { size: FileSize, last_modified: i64 },
}

type CompactLogPath = ParsedLogPath<ListedLocation>;

impl ListingMetadata for ListedLocation {
    fn size(&self) -> u64 {
        match self {
            Self::Full(metadata) => metadata.size,
            Self::Relative { size, .. } => *size,
        }
    }

    fn display_name<'a>(&'a self, filename: &'a str) -> &'a str {
        match self {
            Self::Full(metadata) => metadata.location.as_str(),
            Self::Relative { .. } => filename,
        }
    }
}

fn parse_shallow_entry(entry: ShallowFile<'_>, in_delta_log_dir: bool) -> Option<CompactLogPath> {
    match entry {
        ShallowFile::Full(metadata) => {
            let path = ParsedLogPath::new(metadata.location.clone())?;
            Some(ParsedLogPath {
                location: ListedLocation::Full(Box::new(metadata.clone())),
                filename: path.filename,
                extension: path.extension,
                version: path.version,
                file_type: path.file_type,
            })
        }
        ShallowFile::Relative {
            name,
            size,
            last_modified,
        } => {
            let (version, _, file_type) = classify_log_name(name, in_delta_log_dir, false)?;
            // Ordinary commits can recover their basename from the version.
            let filename = if matches!(file_type, LogPathFileType::Commit) && size != 0 {
                String::new()
            } else {
                name.to_owned()
            };
            Some(ParsedLogPath {
                location: ListedLocation::Relative {
                    size,
                    last_modified,
                },
                filename,
                extension: String::new(),
                version,
                file_type,
            })
        }
    }
}

// @spec CORE-DKE-KRN-014, CORE-DKE-KRN-015
fn materialize_file(log_root: &Url, path: &CompactLogPath) -> KernelResult<LogFile> {
    let metadata = match &path.location {
        ListedLocation::Full(metadata) => (**metadata).clone(),
        ListedLocation::Relative {
            size,
            last_modified,
        } => {
            let url = if path.filename.is_empty() {
                commit_url(log_root, path.version)?
            } else {
                log_root.join(&path.filename)?
            };
            #[cfg(test)]
            tests::MATERIALIZED_LOCATIONS.with(|count| count.set(count.get() + 1));
            tracing::trace!(target: "delta_kernel::log_discovery::materialize", version = path.version);
            FileMeta::new(url, *last_modified, *size)
        }
    };
    Ok(LogFile::from_parts(
        metadata,
        log_file_kind(&path.file_type),
        path.version,
    ))
}

/// The latest readable frontier, or the earliest witnessed hole in its commit history.
#[derive(Debug, PartialEq, Eq)]
pub enum ListedFrontierState {
    /// The selected checkpoint and its following commits form a readable frontier.
    Contiguous {
        /// The latest listed commit or complete checkpoint, whichever is newer.
        latest: Version,
        /// The start of the commit run ending at `latest`, if a commit exists there.
        run_start: Option<Version>,
    },
    /// A listed commit witnesses a gap after the selected checkpoint (or from version zero).
    Gap {
        /// The first missing commit.
        missing: Version,
        /// The first listed commit above the missing version.
        next_commit: Version,
    },
    /// Checkpoint parts exist, but there is no complete checkpoint and no commit.
    IncompleteCheckpoint,
}

/// A frontier obtained from one listing, without retaining the listed commits.
#[derive(Debug)]
pub struct ListedFrontier {
    /// The first file of the first completed checkpoint at the newest complete version.
    /// For a multipart checkpoint its kind includes the number of parts.
    pub checkpoint: Option<LogFile>,
    /// The commit-run or gap evidence above the selected checkpoint.
    pub state: ListedFrontierState,
}

/// Visits the immediate log keys from the start through exhaustion. The first complete
/// checkpoint at a version wins ties, and a newer complete checkpoint replaces the base
/// and any earlier gap. An empty (0 byte) checkpoint file is skipped, as in every other listing.
/// Beyond that this checks names only. Consumers that replay log actions must
/// still read and validate the selected files.
///
/// Returns [`KernelError::EmptyLog`] when the listing contains no commit or checkpoint name.
// @spec CORE-DKE-KRN-020
pub fn discover_listed_frontier(
    engine: &dyn Engine,
    root: &TableRoot,
) -> KernelResult<ListedFrontier> {
    let log_root = root.log_root()?;
    let in_delta_log_dir = is_delta_log_directory(&log_root);
    let mut checkpoint = None;
    let mut group_version = None;
    let mut saw_checkpoint_part = false;
    let mut parts: BTreeMap<u32, (u32, CompactLogPath)> = BTreeMap::new();
    let mut commit_run: Option<(Version, Version)> = None;
    let mut gap = None;
    engine
        .storage_handler()
        .visit_shallow(&log_root, None, None, &mut |entry| {
            let Some(path) = parse_shallow_entry(entry, in_delta_log_dir) else {
                return Ok(());
            };
            let shown = match &path.location {
                ListedLocation::Full(metadata) => metadata.location.as_str(),
                ListedLocation::Relative { .. } => &path.filename,
            };
            if !should_process(&path.file_type, path.location.size(), shown) {
                return Ok(());
            }
            let version = path.version;
            if group_version != Some(version) {
                parts.clear();
                group_version = Some(version);
            }
            let base = checkpoint.as_ref().map(LogFile::version);
            if path.file_type == LogPathFileType::Commit {
                let last = commit_run.map(|(_, last)| last);
                let expected = base
                    .into_iter()
                    .chain(last)
                    .max()
                    .map_or(0, |previous| previous.saturating_add(1));
                if version > expected {
                    gap.get_or_insert(ListedFrontierState::Gap {
                        missing: expected,
                        next_commit: version,
                    });
                }
                if let Some((_, last)) = &mut commit_run
                    && last.checked_add(1) == Some(version)
                {
                    *last = version;
                } else if last.is_none_or(|last| last < version) {
                    commit_run = Some((version, version));
                }
                return Ok(());
            }
            if base == Some(version) {
                return Ok(());
            }
            let first = match path.file_type {
                LogPathFileType::ClassicCheckpoint | LogPathFileType::UuidCheckpoint => path,
                LogPathFileType::MultiPartCheckpoint {
                    part_num: 1,
                    num_parts: 1,
                } => path,
                LogPathFileType::MultiPartCheckpoint {
                    part_num,
                    num_parts,
                } => {
                    saw_checkpoint_part = true;
                    if part_num == 1 {
                        parts.entry(num_parts).or_insert((1, path));
                        return Ok(());
                    }
                    // For any one part count, the fixed-width part names arrive in part order.
                    let Entry::Occupied(mut group) = parts.entry(num_parts) else {
                        return Ok(());
                    };
                    let (last, _) = group.get_mut();
                    if last.checked_add(1) != Some(part_num) {
                        return Ok(());
                    }
                    *last = part_num;
                    if part_num < num_parts {
                        return Ok(());
                    }
                    group.remove().1
                }
                _ => return Ok(()),
            };
            checkpoint = Some(materialize_file(&log_root, &first)?);
            gap = None;
            parts.clear();
            Ok(())
        })?;

    let base = checkpoint.as_ref().map(LogFile::version);
    let state = if let Some(gap) = gap {
        gap
    } else if let Some((start, last)) =
        commit_run.filter(|&(_, last)| base.is_none_or(|base| last >= base))
    {
        ListedFrontierState::Contiguous {
            latest: last,
            run_start: Some(start),
        }
    } else if let Some(latest) = base {
        ListedFrontierState::Contiguous {
            latest,
            run_start: None,
        }
    } else if saw_checkpoint_part {
        ListedFrontierState::IncompleteCheckpoint
    } else {
        return Err(KernelError::EmptyLog);
    };
    Ok(ListedFrontier { checkpoint, state })
}

impl LogDiscovery {
    /// Creates a discovery for the table at `root` with the default sources.
    pub fn new(root: TableRoot) -> Self {
        Self {
            root,
            checkpoint: CheckpointSource::ReadLastCheckpoint {
                on_missing: MissingHintedCheckpoint::Fail,
            },
            commits: CommitDiscovery::List,
            original_from: None,
            end: None,
        }
    }

    /// Sets where the checkpoint comes from.
    pub fn with_checkpoint_source(mut self, source: CheckpointSource) -> Self {
        self.checkpoint = source;
        self
    }

    /// Sets how the commits are found.
    pub fn with_commit_discovery(mut self, discovery: CommitDiscovery) -> Self {
        self.commits = discovery;
        self
    }

    /// Keeps the original commits from `from` through the latest version named in
    /// [`DiscoveredLog::original_commits`], even those a newer checkpoint covers.
    ///
    /// A listing then starts no later than `from`. Original commits below a by-name probe's start
    /// are named without a request, with unknown sizes.
    pub fn with_original_commits(mut self, from: Version) -> Self {
        self.original_from = Some(from);
        self
    }

    /// Bounds discovery at `end`: no checkpoint or commit after it is returned.
    pub fn with_end_version(mut self, end: Version) -> Self {
        self.end = Some(end);
        self
    }

    /// Runs discovery.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::MissingVersion`] for the first gap in the selected commit range,
    /// [`KernelError::InvalidCheckpoint`] if the hinted checkpoint is missing under
    /// [`MissingHintedCheckpoint::Fail`], [`KernelError::EmptyLog`] if nothing describes the
    /// table, and the engine's errors.
    pub fn run(&self, engine: &dyn Engine) -> KernelResult<DiscoveredLog> {
        let log_root = self.root.log_root()?;
        if let Some(from) = self.original_from {
            require!(
                self.end.is_none_or(|end| from <= end.saturating_add(1)),
                KernelError::generic(format!(
                    "original commits from {from} start after end version {:?}",
                    self.end
                ))
            );
        }
        match &self.commits {
            CommitDiscovery::List => self.run_listing(engine, &log_root),
            CommitDiscovery::ProbeByName { after, stop } => {
                self.run_probe(engine, &log_root, *after, *stop)
            }
            CommitDiscovery::Known {
                from,
                through,
                sizes,
            } => self.run_known(engine, &log_root, *from, *through, sizes),
        }
    }

    /// Discovers a log by listing from the first version, deferring the selected file locations.
    ///
    /// This entry point requires [`CheckpointSource::None`] and [`CommitDiscovery::List`].
    /// It preserves the configured end bound and original-commit window.
    // @spec CORE-DKE-KRN-013, CORE-SRD-DLT-006
    pub fn run_compact(&self, engine: &dyn Engine) -> KernelResult<CompactDiscoveredLog> {
        require!(
            matches!(self.checkpoint, CheckpointSource::None)
                && matches!(self.commits, CommitDiscovery::List),
            KernelError::Unsupported(
                "compact discovery requires listing without a checkpoint hint".into()
            )
        );
        if let Some(from) = self.original_from {
            require!(
                self.end.is_none_or(|end| from <= end.saturating_add(1)),
                KernelError::generic(format!(
                    "original commits from {from} start after end version {:?}",
                    self.end
                ))
            );
        }
        let log_root = self.root.log_root()?;
        let from = commit_url_bound(&log_root, 0)?;
        let until = listing_end(&log_root, self.end)?;
        let in_delta_log_dir = is_delta_log_directory(&log_root);
        let mut acc = ListingAccumulator::new(self.end, CheckpointHandling::Adopt);
        let mut original_commits = Vec::new();
        let mut had_full_entries = false;
        engine
            .storage_handler()
            .visit_shallow(&from, Some(&until), None, &mut |entry| {
                had_full_entries |= matches!(entry, ShallowFile::Full(_));
                let Some(path) = parse_shallow_entry(entry, in_delta_log_dir) else {
                    return Ok(());
                };
                if !matches!(path.file_type, LogPathFileType::StagedCommit)
                    && self.end.is_none_or(|end| path.version <= end)
                {
                    if self.original_from.is_some_and(|from| path.version >= from)
                        && matches!(path.file_type, LogPathFileType::Commit)
                    {
                        original_commits.push(path.clone());
                    }
                    acc.push(path);
                }
                Ok(())
            })?;
        let segment = acc.finish();
        let checkpoint_parts = segment.checkpoint_parts;
        let mut commits = segment.ascending_commit_files;
        commits.retain(|path| matches!(path.file_type, LogPathFileType::Commit));
        let checkpoint = checkpoint_parts.first().map(|path| path.version);
        require!(
            checkpoint.is_some() || commits.first().is_none_or(|path| path.version == 0),
            KernelError::MissingVersion(0)
        );
        validate_commit_versions(checkpoint, commits.iter().map(|path| path.version), || {
            commits
                .first()
                .map(|path| path.location.display_name(&path.filename))
                .unwrap_or_default()
        })?;
        let latest = commits
            .last()
            .map(|path| path.version)
            .or(checkpoint)
            .ok_or(KernelError::EmptyLog)?;
        original_commits.retain(|path| path.version <= latest);
        validate_window_versions(
            original_commits.iter().map(|path| path.version),
            self.original_from,
            latest,
        )?;
        Ok(CompactDiscoveredLog {
            log_root,
            checkpoint_parts,
            commits,
            original_commits,
            latest,
            had_full_entries,
        })
    }

    // === Listing ===

    // @spec CORE-SRD-DLT-006
    fn run_listing(&self, engine: &dyn Engine, log_root: &Url) -> KernelResult<DiscoveredLog> {
        let storage = engine.storage_handler();
        let (start, known_parts, hint) = match &self.checkpoint {
            CheckpointSource::Known(parts) => {
                let set = LogFileSet::try_new(parts.clone(), vec![])?;
                let version = set.checkpoint_version().unwrap_or(0);
                let start = if parts.is_empty() { 0 } else { version + 1 };
                (start, Some(parts.clone()), None)
            }
            CheckpointSource::ReadLastCheckpoint { on_missing } => {
                let hint = read_hint(engine, log_root)?
                    .filter(|hint| self.end.is_none_or(|end| hint.version <= end));
                let start = hint.as_ref().map_or(0, |hint| hint.version);
                (start, None, hint.map(|hint| (hint, *on_missing)))
            }
            CheckpointSource::None => (0, None, None),
        };
        let list_start = self.original_from.map_or(start, |from| from.min(start));
        let handling = if known_parts.is_some() {
            CheckpointHandling::Ignore
        } else {
            CheckpointHandling::Adopt
        };
        let (mut segment, mut original_commits) = listed_segment(
            storage.as_ref(),
            log_root,
            list_start,
            start,
            self.end,
            self.original_from,
            handling,
        )?;
        if let Some((hint, on_missing)) = hint
            && segment.checkpoint_parts.is_empty()
        {
            match on_missing {
                MissingHintedCheckpoint::Fail => {
                    return Err(KernelError::invalid_checkpoint(
                        "Had a _last_checkpoint hint but didn't find any checkpoints",
                    ));
                }
                MissingHintedCheckpoint::RecoverOlder => {
                    info!(
                        hint_version = hint.version,
                        "_last_checkpoint names a missing checkpoint; recovering an older one"
                    );
                    (segment, original_commits) = recover_older(
                        storage.as_ref(),
                        log_root,
                        hint.version,
                        self.end,
                        self.original_from,
                    )?;
                }
            }
        }
        let checkpoint_parts = known_parts.unwrap_or_else(|| {
            segment
                .checkpoint_parts
                .into_iter()
                .map(to_log_file)
                .collect()
        });
        let commits: Vec<LogFile> = segment
            .ascending_commit_files
            .into_iter()
            .filter(|c| c.file_type == LogPathFileType::Commit)
            .map(to_log_file)
            .collect();
        require!(
            !checkpoint_parts.is_empty() || commits.first().is_none_or(|c| c.version() == 0),
            KernelError::MissingVersion(0)
        );
        let files = LogFileSet::try_new(checkpoint_parts, commits)?;
        let latest = files.version().ok_or(KernelError::EmptyLog)?;
        original_commits.retain(|commit| commit.version() <= latest);
        validate_window(&original_commits, self.original_from, latest)?;
        Ok(DiscoveredLog {
            files,
            original_commits,
            latest,
            probed: vec![],
            stopped_over: None,
            listed: true,
        })
    }

    // === Probing ===

    fn run_probe(
        &self,
        engine: &dyn Engine,
        log_root: &Url,
        after: Version,
        stop: ProbeStop,
    ) -> KernelResult<DiscoveredLog> {
        let storage = engine.storage_handler();
        let mut checkpoint = self.named_checkpoint(engine, log_root)?;
        let checkpoint_version = parts_version(&checkpoint);
        // Commits at or below the checkpoint are covered by it.
        let mut next = after
            .max(checkpoint_version.unwrap_or(0))
            .checked_add(1)
            .ok_or_else(|| KernelError::generic("probe start overflows"))?;
        let mut probed = Vec::new();
        let mut found: BTreeMap<Version, LogFile> = BTreeMap::new();
        let mut originals: BTreeMap<Version, LogFile> = BTreeMap::new();
        let mut stopped_over = None;
        let mut hint_read = false;
        let (mut count, mut bytes) = (0u64, 0u64);
        while self.end.is_none_or(|end| next <= end) {
            let url = commit_url(log_root, next)?;
            let Some(meta) = storage.probe(&url)? else {
                debug!(version = next, "probe found no commit");
                break;
            };
            if let ProbeStop::StopOver {
                max_commits,
                max_bytes,
            } = stop
                && (count + 1 > max_commits || bytes.saturating_add(meta.size) > max_bytes)
            {
                stopped_over = Some(next);
                probed.push(ProbedCommit {
                    version: next,
                    file: meta,
                });
                break;
            }
            let log_file = LogFile::from_file_meta(meta.clone())?;
            probed.push(ProbedCommit {
                version: next,
                file: meta,
            });
            count += 1;
            bytes = bytes.saturating_add(log_file.size().unwrap_or(0));
            if self.original_from.is_some_and(|from| next >= from) {
                originals.insert(next, log_file.clone());
            }
            found.insert(next, log_file);

            if let ProbeStop::ContinueFromHintAfter(limit) = stop
                && !hint_read
                && count >= limit
            {
                hint_read = true;
                if let Some(hint) = read_hint(engine, log_root)?
                    && hint.version > next
                    && self.end.is_none_or(|end| hint.version <= end)
                {
                    info!(
                        hint_version = hint.version,
                        "continuing the probe from _last_checkpoint"
                    );
                    checkpoint = hinted_parts(engine, log_root, &hint)?;
                    found.clear();
                    next = hint.version;
                }
            }
            next += 1;
        }

        let checkpoint_version = parts_version(&checkpoint);
        let commits: Vec<LogFile> = found
            .into_values()
            .filter(|c| checkpoint_version.is_none_or(|cv| c.version() > cv))
            .collect();
        let files = LogFileSet::try_new(checkpoint, commits)?;
        let latest = match files.version() {
            Some(version) => version,
            None => after,
        };
        let original_commits = self.named_originals(log_root, originals, latest)?;
        Ok(DiscoveredLog {
            files,
            original_commits,
            latest,
            probed,
            stopped_over,
            listed: false,
        })
    }

    // === Known names ===

    fn run_known(
        &self,
        engine: &dyn Engine,
        log_root: &Url,
        from: Version,
        through: Version,
        sizes: &[(Version, FileSize)],
    ) -> KernelResult<DiscoveredLog> {
        let checkpoint = self.named_checkpoint(engine, log_root)?;
        let through = self.end.map_or(through, |end| through.min(end));
        let sizes: BTreeMap<Version, FileSize> = sizes.iter().copied().collect();
        let checkpoint_version = parts_version(&checkpoint);
        let first = checkpoint_version.map_or(from, |cv| from.max(cv + 1));
        let commits = (first..=through)
            .map(|version| {
                LogFile::try_new(commit_url(log_root, version)?, sizes.get(&version).copied())
            })
            .collect::<KernelResult<Vec<_>>>()?;
        let files = LogFileSet::try_new(checkpoint, commits)?;
        let latest = files.version().unwrap_or(through);
        let originals = match self.original_from {
            Some(window) => (window.max(from)..=latest)
                .map(|version| {
                    LogFile::try_new(commit_url(log_root, version)?, sizes.get(&version).copied())
                        .map(|file| (version, file))
                })
                .collect::<KernelResult<BTreeMap<_, _>>>()?,
            None => BTreeMap::new(),
        };
        let original_commits = self.named_originals(log_root, originals, latest)?;
        Ok(DiscoveredLog {
            files,
            original_commits,
            latest,
            probed: vec![],
            stopped_over: None,
            listed: false,
        })
    }

    // === Helpers ===

    /// The checkpoint for discovery by name: known parts, or the parts the hint names (probed only
    /// when a missing one must be recovered from).
    fn named_checkpoint(&self, engine: &dyn Engine, log_root: &Url) -> KernelResult<Vec<LogFile>> {
        match &self.checkpoint {
            CheckpointSource::Known(parts) => Ok(parts.clone()),
            CheckpointSource::None => Ok(vec![]),
            CheckpointSource::ReadLastCheckpoint { on_missing } => {
                let Some(hint) = read_hint(engine, log_root)?
                    .filter(|hint| self.end.is_none_or(|end| hint.version <= end))
                else {
                    return Ok(vec![]);
                };
                let parts = hinted_parts(engine, log_root, &hint)?;
                if *on_missing == MissingHintedCheckpoint::Fail {
                    return Ok(parts);
                }
                let storage = engine.storage_handler();
                let mut present = Vec::with_capacity(parts.len());
                for part in &parts {
                    match storage.probe(part.location())? {
                        Some(meta) => present.push(LogFile::from_file_meta(meta)?),
                        None => {
                            let (segment, _) = recover_older(
                                storage.as_ref(),
                                log_root,
                                hint.version,
                                self.end,
                                None,
                            )?;
                            return Ok(segment
                                .checkpoint_parts
                                .into_iter()
                                .map(to_log_file)
                                .collect());
                        }
                    }
                }
                Ok(present)
            }
        }
    }

    /// Completes the original-commit window with the versions discovery did not find itself (below
    /// a probe's start, or skipped by continuing from a checkpoint), taken by name with no request
    /// and an unknown size.
    fn named_originals(
        &self,
        log_root: &Url,
        mut originals: BTreeMap<Version, LogFile>,
        latest: Version,
    ) -> KernelResult<Vec<LogFile>> {
        let Some(from) = self.original_from else {
            return Ok(vec![]);
        };
        for version in from..=latest {
            if let std::collections::btree_map::Entry::Vacant(entry) = originals.entry(version) {
                entry.insert(LogFile::try_new(commit_url(log_root, version)?, None)?);
            }
        }
        let originals: Vec<LogFile> = originals
            .into_values()
            .filter(|c| c.version() <= latest)
            .collect();
        validate_window(&originals, Some(from), latest)?;
        Ok(originals)
    }
}

/// A parsed checkpoint hint whose file names have not been materialized.
pub struct CheckpointNames {
    log_root: Url,
    hint: LastCheckpointHint,
}

impl CheckpointNames {
    /// Reads one hint and selects it if it is at or below the requested version.
    pub fn read(
        root: &TableRoot,
        engine: &dyn Engine,
        through: Version,
    ) -> KernelResult<Option<Self>> {
        Self::read_with(root, engine, through, LastCheckpointHint::try_read)
    }

    /// Reads only the fields needed to select and name a file checkpoint at or below the requested
    /// version. Optional schema and embedded checkpoint actions are skipped.
    ///
    /// A missing or unusable hint returns `None`. Storage errors other than file-not-found
    /// propagate.
    // @spec CORE-DKE-STO-013, CORE-DKE-STO-014
    pub fn read_projected(
        root: &TableRoot,
        engine: &dyn Engine,
        through: Version,
    ) -> KernelResult<Option<Self>> {
        Self::read_with(
            root,
            engine,
            through,
            LastCheckpointHint::try_read_for_names,
        )
    }

    fn read_with(
        root: &TableRoot,
        engine: &dyn Engine,
        through: Version,
        read: impl FnOnce(
            &dyn StorageHandler,
            &Url,
            &SnapshotLoadMetricContext,
        ) -> KernelResult<Option<LastCheckpointHint>>,
    ) -> KernelResult<Option<Self>> {
        let log_root = root.log_root()?;
        Ok(read(
            engine.storage_handler().as_ref(),
            &log_root,
            &hint_metric_context(),
        )?
        .filter(|hint| hint.version <= through)
        .map(|hint| Self { log_root, hint }))
    }

    /// The hint's checkpoint version.
    pub fn version(&self) -> Version {
        self.hint.version
    }

    /// The number of file names the hint describes.
    pub fn count(&self) -> usize {
        if self.hint.v2_checkpoint.is_some() {
            1
        } else {
            self.hint.parts.unwrap_or(1).max(1)
        }
    }

    /// Upper bound on the serialized length of each file location.
    pub fn location_len(&self) -> usize {
        let name_len = self
            .hint
            .v2_checkpoint
            .as_ref()
            .map_or(20 + 12 + 42 + 8, |v2| v2.path.len().saturating_mul(3));
        self.log_root.as_str().len().saturating_add(name_len)
    }

    /// Materializes the parts without probing their objects.
    pub fn into_parts(self, engine: &dyn Engine) -> KernelResult<Vec<LogFile>> {
        hinted_parts(engine, &self.log_root, &self.hint)
    }
}

/// Reads `_last_checkpoint`, returning `None` when it is missing or unusable.
fn read_hint(engine: &dyn Engine, log_root: &Url) -> KernelResult<Option<LastCheckpointHint>> {
    LastCheckpointHint::try_read(
        engine.storage_handler().as_ref(),
        log_root,
        &hint_metric_context(),
    )
}

fn hint_metric_context() -> SnapshotLoadMetricContext {
    SnapshotLoadMetricContext {
        operation_id: MetricId::new(),
        correlation_id: None,
        is_catalog_managed: false,
        load_type: SnapshotLoadType::Full,
    }
}

/// The checkpoint parts `_last_checkpoint` names, taken by name.
/// A V2 checkpoint's file name comes from the hint's content, so it is checked with the engine.
fn hinted_parts(
    engine: &dyn Engine,
    log_root: &Url,
    hint: &LastCheckpointHint,
) -> KernelResult<Vec<LogFile>> {
    let version = hint.version;
    if let Some(v2) = &hint.v2_checkpoint {
        let size = v2.size_in_bytes.and_then(|size| u64::try_from(size).ok());
        let location = log_root.join(&v2.path)?;
        engine
            .storage_handler()
            .check_reference(ReferenceKind::Checkpoint, &v2.path, &location)?;
        return Ok(vec![LogFile::try_new(location, size)?]);
    }
    match hint.parts {
        Some(parts) if parts > 1 => (1..=parts)
            .map(|part| {
                let name = format!("{version:020}.checkpoint.{part:010}.{parts:010}.parquet");
                LogFile::try_new(log_root.join(&name)?, None)
            })
            .collect(),
        _ => {
            let size = hint.size_in_bytes.and_then(|size| u64::try_from(size).ok());
            let name = format!("{version:020}.checkpoint.parquet");
            Ok(vec![LogFile::try_new(log_root.join(&name)?, size)?])
        }
    }
}

/// Finds the newest complete checkpoint below `hinted` (or none) and lists from it.
fn recover_older(
    storage: &dyn crate::StorageHandler,
    log_root: &Url,
    hinted: Version,
    end: Option<Version>,
    original_from: Option<Version>,
) -> KernelResult<(LogSegmentFiles, Vec<LogFile>)> {
    let below = match hinted.checked_sub(1) {
        Some(below) => {
            LogSegmentFiles::list_with_backward_checkpoint_scan(storage, log_root, vec![], below)?
        }
        None => LogSegmentFiles::default(),
    };
    let start = below
        .checkpoint_parts
        .first()
        .map_or(0, |part| part.version);
    listed_segment(
        storage,
        log_root,
        start,
        start,
        end,
        original_from,
        CheckpointHandling::Adopt,
    )
}

/// Feed the listing directly into checkpoint selection. Only an explicitly requested
/// window needs a copy, since its commits survive even when a checkpoint covers them.
// @spec CORE-DKE-STO-005, CORE-SRD-DLT-1125
fn listed_segment(
    storage: &dyn crate::StorageHandler,
    log_root: &Url,
    list_start: Version,
    replay_start: Version,
    end: Option<Version>,
    original_from: Option<Version>,
    handling: CheckpointHandling,
) -> KernelResult<(LogSegmentFiles, Vec<LogFile>)> {
    let mut originals = Vec::new();
    let files = list_shallow(storage, log_root, list_start, end)?.filter_map(|entry| {
        let path = match entry {
            Ok(path) => path,
            Err(error) => return Some(Err(error)),
        };
        if original_from
            .is_some_and(|from| path.version >= from && path.file_type == LogPathFileType::Commit)
        {
            originals.push(to_log_file(path.clone()));
        }
        (path.version >= replay_start).then_some(Ok(path))
    });
    let segment =
        LogSegmentFiles::build_log_segment_files(files, vec![], replay_start, end, handling)?;
    Ok((segment, originals))
}

/// Lists the log's versioned files from `start` through `end` without descending into its
/// subdirectories.
fn list_shallow(
    storage: &dyn crate::StorageHandler,
    log_root: &Url,
    start: Version,
    end: Option<Version>,
) -> KernelResult<impl KernelResultIterator<ParsedLogPath> + use<>> {
    let from = commit_url_bound(log_root, start)?;
    let until = listing_end(log_root, end)?;
    let files = storage.list_from_shallow(&from, Some(&until))?;
    Ok(files.filter_map(move |entry| match entry {
        Ok(meta) => ParsedLogPath::new(meta)
            .filter(|path| path.should_list() && end.is_none_or(|end| path.version <= end))
            .map(Ok),
        Err(error) => Some(Err(error)),
    }))
}

fn commit_url_bound(log_root: &Url, version: Version) -> KernelResult<Url> {
    Ok(log_root.join(&format!("{version:020}"))?)
}

fn listing_end(log_root: &Url, end: Option<Version>) -> KernelResult<Url> {
    match end.and_then(|version| version.checked_add(1)) {
        Some(after) => commit_url_bound(log_root, after),
        None => Ok(log_root.join(":")?),
    }
}

fn commit_url(log_root: &Url, version: Version) -> KernelResult<Url> {
    let mut name = *b"00000000000000000000.json";
    let mut rest = version;
    for digit in name[..VERSION_LEN].iter_mut().rev() {
        *digit += (rest % 10) as u8;
        rest /= 10;
    }
    let name = std::str::from_utf8(&name).map_err(KernelError::generic_err)?;
    // Joining parses the whole location again. A directory's URL takes the name as it is.
    if log_root.path().ends_with('/') && log_root.query().is_none() && log_root.fragment().is_none()
    {
        let mut url = log_root.clone();
        let named = url
            .path_segments_mut()
            .map(|mut segments| {
                segments.pop_if_empty().push(name);
            })
            .is_ok();
        if named {
            return Ok(url);
        }
    }
    Ok(log_root.join(name)?)
}

fn parts_version(parts: &[LogFile]) -> Option<Version> {
    parts.first().map(LogFile::version)
}

/// Converts a listed log path; listing yields only names `LogFile` accepts here.
fn to_log_file(path: ParsedLogPath) -> LogFile {
    LogFile::from_parts(path.location, log_file_kind(&path.file_type), path.version)
}

fn log_file_kind(file_type: &LogPathFileType) -> LogFileKind {
    match *file_type {
        LogPathFileType::ClassicCheckpoint => LogFileKind::ClassicCheckpoint,
        LogPathFileType::UuidCheckpoint => LogFileKind::V2Checkpoint,
        LogPathFileType::MultiPartCheckpoint {
            part_num,
            num_parts,
        } => LogFileKind::CheckpointPart {
            part: part_num,
            num_parts,
        },
        LogPathFileType::Crc => LogFileKind::Crc,
        _ => LogFileKind::Commit,
    }
}

/// Checks that a window of original commits is contiguous from `from` through `latest`.
fn validate_window(
    originals: &[LogFile],
    from: Option<Version>,
    latest: Version,
) -> KernelResult<()> {
    validate_window_versions(originals.iter().map(LogFile::version), from, latest)
}

fn validate_window_versions(
    versions: impl Iterator<Item = Version>,
    from: Option<Version>,
    latest: Version,
) -> KernelResult<()> {
    let Some(from) = from else {
        return Ok(());
    };
    let mut expected = Some(from);
    for version in versions {
        require!(
            Some(version) == expected,
            KernelError::MissingVersion(expected.unwrap_or(Version::MAX))
        );
        expected = version.checked_add(1);
    }
    require!(
        from > latest || expected == latest.checked_add(1),
        KernelError::MissingVersion(expected.unwrap_or(Version::MAX))
    );
    Ok(())
}

#[cfg(test)]
mod tests;
