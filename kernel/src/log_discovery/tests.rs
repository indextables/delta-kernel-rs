use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rstest::rstest;
use url::Url;

use super::*;
use crate::engine::DelegatingEngine;
use crate::engine::sync::SyncEngine;
use crate::object_store::memory::InMemory;
use crate::object_store::path::Path as ObjectPath;
use crate::object_store::{DynObjectStore, ObjectStoreExt as _};
use crate::{FileSlice, KernelResultIterator, StorageHandler};

/// The storage requests discovery made, by kind.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Requests {
    lists: Vec<String>,
    probes: Vec<String>,
    reads: Vec<String>,
    listing_generation: Option<String>,
}

struct RecordingStorage {
    inner: Arc<dyn StorageHandler>,
    requests: Arc<Mutex<Requests>>,
}

impl StorageHandler for RecordingStorage {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.inner.list_from(path, end)
    }

    fn list_from_shallow(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        let mut requests = self.requests.lock().unwrap();
        requests.lists.push(name(path));
        let generation = requests.listing_generation.clone();
        drop(requests);
        Ok(Box::new(self.inner.list_from_shallow(path, end)?.map(
            move |result| {
                result.map(|mut file| {
                    if let Some(generation) = &generation {
                        file.location.set_query(Some(generation));
                        file.last_modified = 123;
                    }
                    file
                })
            },
        )))
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        let mut requests = self.requests.lock().unwrap();
        requests
            .reads
            .extend(files.iter().map(|(url, _)| name(url)));
        self.inner.read_files(files)
    }

    fn probe(&self, path: &Url) -> KernelResult<Option<FileMeta>> {
        self.requests.lock().unwrap().probes.push(name(path));
        self.inner.probe(path)
    }

    fn copy_atomic(&self, _src: &Url, _dest: &Url) -> KernelResult<()> {
        panic!("discovery never copies");
    }

    fn put(&self, _path: &Url, _data: Bytes, _overwrite: bool) -> KernelResult<()> {
        panic!("discovery never writes");
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        self.inner.head(path)
    }

    fn delete(&self, _path: &Url) -> KernelResult<()> {
        panic!("discovery never deletes");
    }
}

fn name(url: &Url) -> String {
    url.path_segments()
        .and_then(|mut s| s.next_back())
        .unwrap_or_default()
        .to_string()
}

struct Table {
    store: Arc<DynObjectStore>,
    root: TableRoot,
}

impl Table {
    fn new() -> Self {
        Self {
            store: Arc::new(InMemory::new()),
            root: TableRoot::caller_validated(Url::parse("memory:///table/").unwrap()).unwrap(),
        }
    }

    fn put(&self, name: &str, body: &str) -> &Self {
        let path = ObjectPath::from(format!("table/_delta_log/{name}"));
        futures::executor::block_on(self.store.put(&path, Bytes::from(body.to_string()).into()))
            .unwrap();
        self
    }

    fn commits(&self, versions: impl IntoIterator<Item = Version>) -> &Self {
        for version in versions {
            self.put(
                &format!("{version:020}.json"),
                &"x".repeat(10 + version as usize),
            );
        }
        self
    }

    fn checkpoint(&self, version: Version) -> &Self {
        self.put(&format!("{version:020}.checkpoint.parquet"), "checkpoint")
    }

    fn hint(&self, version: Version) -> &Self {
        self.put(
            "_last_checkpoint",
            &format!(r#"{{"version":{version},"size":1}}"#),
        )
    }

    fn engine(&self) -> (Arc<dyn Engine>, Arc<Mutex<Requests>>) {
        let inner = Arc::new(SyncEngine::new_with_store(self.store.clone()));
        let requests = Arc::new(Mutex::new(Requests::default()));
        let storage = RecordingStorage {
            inner: inner.storage_handler(),
            requests: requests.clone(),
        };
        let engine = DelegatingEngine::new(inner).with_storage_handler(Arc::new(storage));
        (Arc::new(engine), requests)
    }

    fn discovery(&self) -> LogDiscovery {
        LogDiscovery::new(self.root.clone())
    }
}

fn versions(files: &[LogFile]) -> Vec<Version> {
    files.iter().map(LogFile::version).collect()
}

fn probe(after: Version, stop: ProbeStop) -> CommitDiscovery {
    CommitDiscovery::ProbeByName { after, stop }
}

// === Listing ===

// @spec CORE-DKE-KRN-020, CORE-TAIL-REF-013
#[rstest]
#[case(None, &[1, 3], None, ListedFrontierState::Gap { missing: 0, next_commit: 1 })]
#[case(Some(9), &[0, 1, 11, 14], Some(9), ListedFrontierState::Gap { missing: 10, next_commit: 11 })]
#[case(Some(10), &[11, 13, 15], Some(10), ListedFrontierState::Gap { missing: 12, next_commit: 13 })]
#[case(Some(13), &[0, 1, 12, 13, 14], Some(13), ListedFrontierState::Contiguous { latest: 14, run_start: Some(12) })]
#[case(Some(13), &[0, 1, 12, 14], Some(13), ListedFrontierState::Contiguous { latest: 14, run_start: Some(14) })]
#[case(Some(13), &[0, 1, 12], Some(13), ListedFrontierState::Contiguous { latest: 13, run_start: None })]
#[case(None, &[0, 1, 2], None, ListedFrontierState::Contiguous { latest: 2, run_start: Some(0) })]
fn listed_frontier_uses_one_listing(
    #[case] checkpoint: Option<Version>,
    #[case] commits: &[Version],
    #[case] expected_base: Option<Version>,
    #[case] expected_state: ListedFrontierState,
) {
    let table = Table::new();
    table.commits(commits.iter().copied());
    if let Some(version) = checkpoint {
        table.checkpoint(version);
    }
    // This newer multipart checkpoint is incomplete and cannot supersede a gap or
    // claim a higher frontier.
    table.put(
        "00000000000000000018.checkpoint.0000000002.0000000002.parquet",
        "checkpoint",
    );
    let (engine, requests) = table.engine();

    let found = discover_listed_frontier(engine.as_ref(), &table.root).unwrap();
    assert_eq!(
        found.checkpoint.as_ref().map(LogFile::version),
        expected_base
    );
    assert_eq!(found.state, expected_state);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.lists.len(), 1);
    assert!(requests.probes.is_empty());
    assert!(requests.reads.is_empty());
}

// @spec CORE-DKE-KRN-020
#[test]
fn listed_frontier_keeps_the_first_completed_checkpoint_at_the_selected_version() {
    let table = Table::new();
    table.checkpoint(9).commits([11]);
    table.put(
        "00000000000000000009.checkpoint.0000000001.0000000002.parquet",
        "part 1",
    );
    table.put(
        "00000000000000000009.checkpoint.0000000002.0000000002.parquet",
        "part 2",
    );
    table.put(
        "00000000000000000009.checkpoint.aee8e15e-65f4-4b1e-8b41-bc976f488119.json",
        "{}",
    );
    let (engine, requests) = table.engine();

    let found = discover_listed_frontier(engine.as_ref(), &table.root).unwrap();
    let file = found.checkpoint.unwrap();
    assert_eq!(
        file.kind(),
        LogFileKind::CheckpointPart {
            part: 1,
            num_parts: 2
        }
    );
    assert_eq!(
        found.state,
        ListedFrontierState::Gap {
            missing: 10,
            next_commit: 11
        }
    );
    assert_eq!(requests.lock().unwrap().lists.len(), 1);
}

// @spec CORE-DKE-KRN-020
#[rstest]
#[case::classic(&["00000000000000000012.checkpoint.parquet"])]
#[case::v2(&["00000000000000000012.checkpoint.aee8e15e-65f4-4b1e-8b41-bc976f488119.json"])]
#[case::one_empty_part(&[
    "00000000000000000012.checkpoint.0000000001.0000000002.parquet",
    "00000000000000000012.checkpoint.0000000002.0000000002.parquet",
])]
fn listed_frontier_skips_an_empty_checkpoint(#[case] names: &[&str]) {
    let put_newest = |table: &Table| {
        let (empty, complete) = names.split_last().unwrap();
        for name in complete {
            table.put(name, "part");
        }
        table.put(empty, "");
    };

    // Every commit is present, so the older checkpoint is the base.
    let table = Table::new();
    table.checkpoint(9).commits(8..=13);
    put_newest(&table);
    let (engine, _) = table.engine();
    let found = discover_listed_frontier(engine.as_ref(), &table.root).unwrap();
    assert_eq!(found.checkpoint.map(|file| file.version()), Some(9));
    assert_eq!(
        found.state,
        ListedFrontierState::Contiguous {
            latest: 13,
            run_start: Some(8)
        }
    );

    // A hole below the empty checkpoint stays a hole.
    let table = Table::new();
    table.checkpoint(9).commits([10, 12, 13]);
    put_newest(&table);
    let (engine, _) = table.engine();
    let found = discover_listed_frontier(engine.as_ref(), &table.root).unwrap();
    assert_eq!(found.checkpoint.map(|file| file.version()), Some(9));
    assert_eq!(
        found.state,
        ListedFrontierState::Gap {
            missing: 11,
            next_commit: 12
        }
    );
}

// @spec CORE-DKE-KRN-020
#[test]
fn listed_frontier_distinguishes_an_empty_log_from_incomplete_checkpoint_parts() {
    let table = Table::new();
    let (engine, _) = table.engine();
    assert!(matches!(
        discover_listed_frontier(engine.as_ref(), &table.root),
        Err(KernelError::EmptyLog)
    ));
    table.put(
        "00000000000000000009.checkpoint.0000000001.0000000002.parquet",
        "part 1",
    );
    let found = discover_listed_frontier(engine.as_ref(), &table.root).unwrap();
    assert!(found.checkpoint.is_none());
    assert_eq!(found.state, ListedFrontierState::IncompleteCheckpoint);
}

#[test]
fn listing_starts_at_the_hinted_checkpoint() {
    let table = Table::new();
    table.commits(0..=5).checkpoint(3).hint(3);
    let (engine, requests) = table.engine();

    let found = table.discovery().run(engine.as_ref()).unwrap();

    assert_eq!(found.files.checkpoint_version(), Some(3));
    assert_eq!(versions(found.files.commits()), [4, 5]);
    assert_eq!(found.latest, 5);
    assert!(found.listed);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.reads, ["_last_checkpoint"]);
    assert_eq!(requests.lists, [format!("{:020}", 3)]);
    assert!(requests.probes.is_empty());
    // Listed files carry their sizes.
    assert_eq!(found.files.commits()[0].size(), Some(14));
}

#[test]
fn listing_without_a_hint_selects_the_newest_checkpoint_from_version_zero() {
    let table = Table::new();
    table.commits(0..=5).checkpoint(2).checkpoint(4);
    let (engine, requests) = table.engine();

    let found = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::None)
        .run(engine.as_ref())
        .unwrap();

    assert_eq!(found.files.checkpoint_version(), Some(4));
    assert_eq!(versions(found.files.commits()), [5]);
    let requests = requests.lock().unwrap();
    assert!(requests.reads.is_empty());
    assert_eq!(requests.lists, [format!("{:020}", 0)]);
}

#[test]
fn listing_skips_log_subdirectories() {
    let table = Table::new();
    table
        .commits(0..=2)
        .put("_sidecars/00000000000000000001.checkpoint.x.parquet", "s")
        .put(
            "_staged_commits/00000000000000000003.3a0d65cd-4a56-49a8-937b-95f9e3ee90e5.json",
            "s",
        );
    let (engine, _) = table.engine();
    let found = table.discovery().run(engine.as_ref()).unwrap();
    assert_eq!(versions(found.files.commits()), [0, 1, 2]);
    assert_eq!(found.latest, 2);
}

#[test]
fn listing_honors_the_end_version() {
    let table = Table::new();
    table.commits(0..=5).checkpoint(4).hint(4);
    let (engine, _) = table.engine();
    let found = table
        .discovery()
        .with_end_version(3)
        .run(engine.as_ref())
        .unwrap();
    assert_eq!(found.files.checkpoint_version(), None);
    assert_eq!(versions(found.files.commits()), [0, 1, 2, 3]);
    assert_eq!(found.latest, 3);
}

#[test]
fn listing_with_a_known_checkpoint_lists_only_after_it() {
    let table = Table::new();
    table.commits(0..=5).checkpoint(2).checkpoint(4);
    let (engine, requests) = table.engine();
    let known = LogFile::try_new(
        table
            .root
            .log_root()
            .unwrap()
            .join("00000000000000000002.checkpoint.parquet")
            .unwrap(),
        None,
    )
    .unwrap();

    let found = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::Known(vec![known]))
        .run(engine.as_ref())
        .unwrap();

    assert_eq!(found.files.checkpoint_version(), Some(2));
    assert_eq!(versions(found.files.commits()), [3, 4, 5]);
    assert_eq!(requests.lock().unwrap().lists, [format!("{:020}", 3)]);
}

// @spec CORE-SRD-DLT-006, CORE-SRD-DLT-1125
#[rstest]
#[case::full(false)]
#[case::compact(true)]
fn listing_reports_missing_zero_before_later_gaps(#[case] compact: bool) {
    let table = Table::new();
    table.commits([1, 3]);
    let (engine, requests) = table.engine();
    let discovery = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::None)
        .with_commit_discovery(CommitDiscovery::List);

    let result = if compact {
        discovery.run_compact(engine.as_ref()).map(|_| ())
    } else {
        discovery.run(engine.as_ref()).map(|_| ())
    };

    assert!(
        matches!(result, Err(KernelError::MissingVersion(0))),
        "{result:?}"
    );
    assert_eq!(
        *requests.lock().unwrap(),
        Requests {
            lists: vec![format!("{:020}", 0)],
            ..Requests::default()
        }
    );
}

#[test]
fn listing_fails_on_a_gap_in_the_commits() {
    let table = Table::new();
    table.commits([0, 1, 3]);
    let (engine, _) = table.engine();
    let result = table.discovery().run(engine.as_ref());
    assert!(
        matches!(result, Err(KernelError::MissingVersion(2))),
        "{result:?}"
    );
}

#[test]
fn listing_keeps_original_commits_a_newer_checkpoint_covers() {
    let table = Table::new();
    table.commits(0..=6).checkpoint(4).hint(4);
    let (engine, requests) = table.engine();

    let found = table
        .discovery()
        .with_original_commits(2)
        .run(engine.as_ref())
        .unwrap();

    assert_eq!(found.files.checkpoint_version(), Some(4));
    assert_eq!(versions(found.files.commits()), [5, 6]);
    assert_eq!(versions(&found.original_commits), [2, 3, 4, 5, 6]);
    assert_eq!(requests.lock().unwrap().lists, [format!("{:020}", 2)]);
}

// === Missing hinted checkpoint ===

#[rstest]
#[case::older_checkpoint(Some(2), Some(2), vec![3, 4, 5, 6])]
#[case::no_older_checkpoint(None, None, vec![0, 1, 2, 3, 4, 5, 6])]
fn missing_hinted_checkpoint_recovers_an_older_one(
    #[case] older: Option<Version>,
    #[case] expected_checkpoint: Option<Version>,
    #[case] expected_commits: Vec<Version>,
) {
    let table = Table::new();
    table.commits(0..=6).hint(4);
    if let Some(version) = older {
        table.checkpoint(version);
    }
    let (engine, _) = table.engine();

    let fail = table.discovery().run(engine.as_ref());
    assert!(
        matches!(fail, Err(KernelError::InvalidCheckpoint(_))),
        "{fail:?}"
    );

    let found = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::ReadLastCheckpoint {
            on_missing: MissingHintedCheckpoint::RecoverOlder,
        })
        .run(engine.as_ref())
        .unwrap();
    assert_eq!(found.files.checkpoint_version(), expected_checkpoint);
    assert_eq!(versions(found.files.commits()), expected_commits);
    assert_eq!(found.latest, 6);
}

#[test]
fn by_name_discovery_recovers_a_missing_hinted_checkpoint_when_asked() {
    let table = Table::new();
    table.commits(0..=6).checkpoint(2).hint(4);
    let (engine, _) = table.engine();

    // Taken by name: the missing checkpoint is found only when it is read.
    let found = table
        .discovery()
        .with_commit_discovery(probe(4, ProbeStop::UntilNotFound))
        .run(engine.as_ref())
        .unwrap();
    assert_eq!(found.files.checkpoint_version(), Some(4));

    let found = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::ReadLastCheckpoint {
            on_missing: MissingHintedCheckpoint::RecoverOlder,
        })
        .with_commit_discovery(probe(2, ProbeStop::UntilNotFound))
        .run(engine.as_ref())
        .unwrap();
    assert_eq!(found.files.checkpoint_version(), Some(2));
    assert_eq!(versions(found.files.commits()), [3, 4, 5, 6]);
}

// === Probing ===

#[test]
fn probe_finds_new_commits_by_name() {
    let table = Table::new();
    table.commits(0..=7);
    let (engine, requests) = table.engine();

    let found = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::None)
        .with_commit_discovery(probe(5, ProbeStop::UntilNotFound))
        .run(engine.as_ref())
        .unwrap();

    assert_eq!(versions(found.files.commits()), [6, 7]);
    assert_eq!(found.latest, 7);
    assert!(!found.listed);
    assert_eq!(found.probed.len(), 2);
    assert_eq!(found.files.commits()[1].size(), Some(17));
    let requests = requests.lock().unwrap();
    assert_eq!(
        requests.probes,
        [6, 7, 8].map(|v| format!("{v:020}.json")).to_vec()
    );
    assert!(requests.lists.is_empty() && requests.reads.is_empty());
}

#[test]
fn probe_of_an_unchanged_table_makes_one_request() {
    let table = Table::new();
    table.commits(0..=7);
    let (engine, requests) = table.engine();

    let found = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::None)
        .with_commit_discovery(probe(7, ProbeStop::UntilNotFound))
        .run(engine.as_ref())
        .unwrap();

    assert!(found.files.commits().is_empty());
    assert_eq!(found.latest, 7);
    assert_eq!(requests.lock().unwrap().probes.len(), 1);
}

#[rstest]
#[case::by_count(1, u64::MAX, vec![6], Some(7))]
#[case::by_bytes(10, 16 + 17 - 1, vec![6], Some(7))]
#[case::first_over(10, 1, vec![], Some(6))]
#[case::within(10, u64::MAX, vec![6, 7], None)]
fn probe_stops_at_the_first_commit_over_its_bound(
    #[case] max_commits: u64,
    #[case] max_bytes: u64,
    #[case] expected: Vec<Version>,
    #[case] stopped_over: Option<Version>,
) {
    let table = Table::new();
    table.commits(0..=7).checkpoint(5).hint(5);
    let (engine, requests) = table.engine();

    let found = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::None)
        .with_commit_discovery(probe(
            5,
            ProbeStop::StopOver {
                max_commits,
                max_bytes,
            },
        ))
        .run(engine.as_ref())
        .unwrap();

    assert_eq!(versions(found.files.commits()), expected);
    assert_eq!(found.stopped_over, stopped_over);
    let requests = requests.lock().unwrap();
    assert!(requests.reads.is_empty(), "no hint read");
    let expected_probes = expected.len() + 1;
    assert_eq!(requests.probes.len(), expected_probes);
}

// @spec CORE-DKE-STO-011
#[test]
fn stepwise_probe_stops_without_a_request_after_the_over_bound_commit() {
    let table = Table::new();
    table.commits(6..=8);
    let (engine, requests) = table.engine();
    let mut probe = BoundedCommitProbe::new(&table.root, 5, 1, u64::MAX).unwrap();

    let BoundedCommitStep::Commit(first) = probe.step(engine.as_ref()).unwrap() else {
        panic!("commit 6 fits the range");
    };
    assert_eq!((first.version, first.file.size), (6, 16));
    assert_eq!(requests.lock().unwrap().probes.len(), 1);
    assert!(matches!(
        probe.step(engine.as_ref()).unwrap(),
        BoundedCommitStep::OverBound(ProbedCommit { version: 7, .. })
    ));
    assert!(matches!(
        probe.step(engine.as_ref()).unwrap(),
        BoundedCommitStep::Complete
    ));
    assert_eq!(requests.lock().unwrap().probes.len(), 2);
}

#[test]
fn probe_continues_from_the_hint_after_its_limit() {
    let table = Table::new();
    table.commits(0..=9).checkpoint(8).hint(8);
    let (engine, requests) = table.engine();

    let found = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::None)
        .with_commit_discovery(probe(5, ProbeStop::ContinueFromHintAfter(1)))
        .with_original_commits(6)
        .run(engine.as_ref())
        .unwrap();

    assert_eq!(found.files.checkpoint_version(), Some(8));
    assert_eq!(versions(found.files.commits()), [9]);
    assert_eq!(found.latest, 9);
    assert_eq!(versions(&found.original_commits), [6, 7, 8, 9]);
    // Skipped originals are named without a request.
    assert_eq!(found.original_commits[1].size(), None);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.reads, ["_last_checkpoint"]);
    assert_eq!(
        requests.probes,
        [6, 9, 10].map(|v| format!("{v:020}.json")).to_vec()
    );
}

// === Known names ===

#[test]
fn known_commits_cost_no_request() {
    let table = Table::new();
    let (engine, requests) = table.engine();

    let found = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::None)
        .with_commit_discovery(CommitDiscovery::Known {
            from: 6,
            through: 9,
            sizes: vec![(6, 100)],
        })
        .with_original_commits(6)
        .run(engine.as_ref())
        .unwrap();

    assert_eq!(versions(found.files.commits()), [6, 7, 8, 9]);
    assert_eq!(found.files.commits()[0].size(), Some(100));
    assert_eq!(found.files.commits()[1].size(), None);
    assert_eq!(versions(&found.original_commits), [6, 7, 8, 9]);
    assert_eq!(found.latest, 9);
    assert_eq!(*requests.lock().unwrap(), Requests::default());
}

#[test]
fn hinted_checkpoint_is_named_from_the_hint() {
    let table = Table::new();
    table.put("_last_checkpoint", r#"{"version":4,"size":1,"parts":2}"#);
    let (engine, requests) = table.engine();

    let found = table
        .discovery()
        .with_commit_discovery(CommitDiscovery::Known {
            from: 5,
            through: 6,
            sizes: vec![],
        })
        .run(engine.as_ref())
        .unwrap();

    let parts = found.files.checkpoint_parts();
    assert_eq!(parts.len(), 2);
    assert_eq!(
        parts[1].kind(),
        LogFileKind::CheckpointPart {
            part: 2,
            num_parts: 2
        }
    );
    assert_eq!(versions(found.files.commits()), [5, 6]);
    assert_eq!(requests.lock().unwrap().reads, ["_last_checkpoint"]);
}

// === Storage handler defaults ===

#[test]
fn default_probe_maps_not_found_to_none() {
    let table = Table::new();
    table.commits([0]);
    let storage = SyncEngine::new_with_store(table.store.clone()).storage_handler();
    let log_root = table.root.log_root().unwrap();
    let found = storage
        .probe(&log_root.join("00000000000000000000.json").unwrap())
        .unwrap();
    assert_eq!(found.map(|f| f.size), Some(10));
    let missing = storage
        .probe(&log_root.join("00000000000000000001.json").unwrap())
        .unwrap();
    assert_eq!(missing, None);
}

// @spec CORE-DKE-KRN-013, CORE-DKE-KRN-015, CORE-DKE-MEM-010
#[test]
fn compact_discovery_keeps_the_full_metadata_fallback() {
    let table = Table::new();
    table.commits(0..=3).checkpoint(2);
    let (engine, requests) = table.engine();
    requests.lock().unwrap().listing_generation = Some("generation=42".into());
    let discovery = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::None)
        .with_original_commits(0);
    let full = discovery.run(engine.as_ref()).unwrap();
    let compact = discovery.run_compact(engine.as_ref()).unwrap();
    assert_eq!(compact.latest(), full.latest);
    let replay_files = full
        .files
        .checkpoint_parts()
        .iter()
        .chain(full.files.commits());
    let longest = replay_files
        .clone()
        .map(|file| file.location().as_str().len())
        .max()
        .unwrap();
    assert_eq!(compact.replay_location_len(), longest);
    let (count, bytes) = replay_files
        .chain(&full.original_commits)
        .fold((0, 0), |(count, bytes), file| {
            (count + 1, bytes + file.location().as_str().len())
        });
    assert_eq!(compact.materialized_input(), (count, bytes));
    let selected = compact.into_discovered().unwrap();
    assert_eq!(selected.files, full.files);
    assert_eq!(selected.original_commits, full.original_commits);
    let commit = &selected.files.commits()[0];
    assert_eq!(commit.location().query(), Some("generation=42"));
    assert_eq!(commit.size(), Some(13));
    assert_eq!(commit.last_modified(), Some(123));
}

// @spec CORE-DKE-KRN-013
#[test]
fn compact_discovery_validates_the_original_window_below_the_checkpoint() {
    let table = Table::new();
    table.commits([0, 2, 3, 4]).checkpoint(2).checkpoint(3);
    table.put(
        "00000000000000000003.checkpoint.0000000001.0000000002.parquet",
        "part",
    );
    let (engine, _) = table.engine();
    let discovery = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::None);
    let full = discovery.run(engine.as_ref()).unwrap();
    let storage = Arc::new(RelativeStorage(engine.storage_handler()));
    let engine = DelegatingEngine::new(engine).with_storage_handler(storage);
    let compact = discovery.run_compact(&engine).unwrap();
    assert_eq!(compact.latest(), full.latest);
    let selected = compact.into_discovered().unwrap();
    assert_eq!(selected.files, full.files);
    assert_eq!(selected.files.checkpoint_version(), Some(3));
    assert_eq!(versions(selected.files.commits()), [4]);
    let error = discovery
        .with_original_commits(0)
        .run_compact(&engine)
        .err()
        .expect("the original window is missing version 1");
    assert!(matches!(
        error.without_backtrace(),
        KernelError::MissingVersion(1)
    ));
}

// The implementation increments this counter at the relative location expansion.
thread_local! {
    pub(super) static MATERIALIZED_LOCATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// @spec CORE-DKE-KRN-014
#[test]
fn compact_replay_expands_only_the_file_it_reads() {
    use crate::log_state_replay::LogStateSelection;

    let table = Table::new();
    table.commits(0..=2).checkpoint(1).put(
        "00000000000000000002.json",
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
    );
    let (engine, _) = table.engine();
    let storage = Arc::new(RelativeStorage(engine.storage_handler()));
    let engine = DelegatingEngine::new(engine).with_storage_handler(storage);
    MATERIALIZED_LOCATIONS.set(0);
    let compact = table
        .discovery()
        .with_checkpoint_source(CheckpointSource::None)
        .run_compact(&engine)
        .unwrap();
    assert_eq!(compact.latest(), 2);
    assert_eq!(MATERIALIZED_LOCATIONS.get(), 0);
    let result = compact
        .replay(&engine, 2, LogStateSelection::ReaderProtocol)
        .unwrap();
    assert_eq!(result.reader_protocol.unwrap().0, 2);
    assert_eq!(MATERIALIZED_LOCATIONS.get(), 1);
}

struct RelativeStorage(Arc<dyn StorageHandler>);

impl StorageHandler for RelativeStorage {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.0.list_from(path, end)
    }

    fn visit_shallow(
        &self,
        path: &Url,
        end: Option<&Url>,
        token: Option<crate::CancellationTokenRef>,
        visit: &mut dyn FnMut(crate::ShallowFile<'_>) -> KernelResult<()>,
    ) -> KernelResult<()> {
        crate::cancellation::check_cancelled(token.as_ref())?;
        let files = self.0.list_from_shallow(path, end)?;
        for file in crate::cancellation::CancellableIterator::new(files, token) {
            let file = file?;
            visit(crate::ShallowFile::Relative {
                name: &name(&file.location),
                size: file.size,
                last_modified: file.last_modified,
            })?;
        }
        Ok(())
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        self.0.read_files(files)
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.0.copy_atomic(src, dest)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.0.put(path, data, overwrite)
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        self.0.head(path)
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.0.delete(path)
    }
}

// === Checkpoint names from the hint ===

// @spec CORE-DKE-STO-013, CORE-DKE-STO-014
#[rstest]
#[case::classic(r#"{"version":4,"size":1}"#, Some((4, 1)))]
#[case::multipart(r#"{"version":4,"size":1,"parts":3}"#, Some((4, 3)))]
#[case::v2(r#"{"version":4,"size":1,"v2Checkpoint":{"path":"a.json"}}"#, Some((4, 1)))]
#[case::damaged_optional_field(r#"{"version":4,"size":1,"checkpointSchema":7}"#, Some((4, 1)))]
#[case::v2_written_as_an_array(r#"{"version":4,"size":1,"v2Checkpoint":["a.json",1]}"#, None)]
#[case::above_the_version(r#"{"version":6,"size":1}"#, None)]
#[case::no_version(r#"{"size":1}"#, None)]
#[case::truncated(r#"{"version":4,"size":1"#, None)]
fn projected_checkpoint_names_need_only_the_name_fields(
    #[case] hint: &str,
    #[case] expected: Option<(Version, usize)>,
) {
    let table = Table::new();
    table.put("_last_checkpoint", hint);
    let (engine, requests) = table.engine();
    let names = CheckpointNames::read_projected(&table.root, engine.as_ref(), 5).unwrap();
    assert_eq!(
        names.map(|names| (names.version(), names.count())),
        expected
    );
    assert_eq!(requests.lock().unwrap().reads, ["_last_checkpoint"]);
}

// @spec CORE-DKE-STO-013
#[test]
fn projected_checkpoint_names_refuse_bad_utf8_in_an_ignored_field() {
    let table = Table::new();
    let path = ObjectPath::from("table/_delta_log/_last_checkpoint");
    let hint = b"{\"version\":4,\"size\":1,\"tags\":{\"k\":\"\xff\"}}".as_slice();
    futures::executor::block_on(table.store.put(&path, Bytes::from_static(hint).into())).unwrap();
    let (engine, _) = table.engine();
    let names = CheckpointNames::read_projected(&table.root, engine.as_ref(), 5).unwrap();
    assert!(names.is_none());
}

/// The location of a commit is the one a join of its name gives, whatever the log's location holds.
#[rstest]
#[case("memory:///_delta_log/")]
#[case("file:///tmp/a%20b/%25/_delta_log/")]
#[case("s3://bucket/a//b/_delta_log/")]
#[case("s3://bucket//_delta_log/")]
#[case("abfss://c@a.dfs.core.windows.net/t%C3%A9/_delta_log/")]
#[case("https://h:8443/t/_delta_log/?sig=a%2Fb")]
#[case("https://h/t/_delta_log/#part")]
#[case("https://h/t/_delta_log")]
fn commit_url_is_the_joined_name(#[case] root: &str) {
    let root = Url::parse(root).unwrap();
    for version in [0, 7, 1_234_567_890, Version::MAX] {
        let joined = root.join(&format!("{version:020}.json")).unwrap();
        assert_eq!(commit_url(&root, version).unwrap(), joined);
    }
}
