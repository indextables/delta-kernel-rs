use std::sync::atomic::{AtomicUsize, Ordering};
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
use crate::schema::SchemaRef;
use crate::table_features::TableFeature;
use crate::unit_test_utils::resolve_test_table_path;
use crate::{FileMeta, JsonHandler, ParquetHandler, TableRoot};

/// Records the JSON files read, and counts the lines of the batches taken from them.
struct Reads {
    inner: Arc<dyn JsonHandler>,
    reads: Arc<Mutex<Vec<String>>>,
    lines: Arc<AtomicUsize>,
}

impl JsonHandler for Reads {
    fn parse_json(
        &self,
        json_strings: Box<dyn EngineData>,
        output_schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        self.inner.parse_json(json_strings, output_schema)
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<crate::PredicateRef>,
    ) -> KernelResult<crate::FileDataReadResultIterator> {
        let mut reads = self.reads.lock().unwrap();
        for file in files {
            let name = file.location.path_segments().unwrap().next_back().unwrap();
            reads.push(name.to_string());
        }
        drop(reads);
        let lines = self.lines.clone();
        let batches = self
            .inner
            .read_json_files(files, physical_schema, predicate)?;
        Ok(Box::new(batches.inspect(move |batch| {
            if let Ok(batch) = batch {
                lines.fetch_add(batch.len(), Ordering::Relaxed);
            }
        })))
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<crate::FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<crate::FileSize> {
        self.inner.write_json_file(path, data, overwrite)
    }
}

struct Table {
    store: Arc<DynObjectStore>,
    root: TableRoot,
    checkpoint: Option<LogFile>,
    commits: Vec<LogFile>,
    /// The lines replay has taken through this table's engines.
    lines: Arc<AtomicUsize>,
}

impl Table {
    fn new() -> Self {
        Self {
            store: Arc::new(InMemory::new()),
            root: TableRoot::caller_validated(Url::parse("memory:///t/").unwrap()).unwrap(),
            checkpoint: None,
            commits: vec![],
            lines: Arc::default(),
        }
    }

    fn put(&self, name: &str, lines: &[serde_json::Value]) -> LogFile {
        let body: String = lines.iter().map(|l| format!("{l}\n")).collect();
        let size = body.len() as u64;
        let path = ObjectPath::from(format!("t/_delta_log/{name}"));
        futures::executor::block_on(self.store.put(&path, Bytes::from(body).into())).unwrap();
        let url = self.root.log_root().unwrap().join(name).unwrap();
        LogFile::try_new(url, Some(size)).unwrap()
    }

    fn commit(&mut self, lines: &[serde_json::Value]) -> &mut Self {
        let version = self.commits.len() as Version;
        let file = self.put(&format!("{version:020}.json"), lines);
        self.commits.push(file);
        self
    }

    fn engine(&self) -> (DelegatingEngine, Arc<Mutex<Vec<String>>>) {
        let inner = Arc::new(SyncEngine::new_with_store(self.store.clone()));
        let reads = Arc::new(Mutex::new(vec![]));
        let json = Reads {
            inner: inner.json_handler(),
            reads: reads.clone(),
            lines: self.lines.clone(),
        };
        (
            DelegatingEngine::new(inner).with_json_handler(Arc::new(json)),
            reads,
        )
    }

    fn files(&self) -> LogFileSet {
        LogFileSet::try_new(
            self.checkpoint.iter().cloned().collect(),
            self.commits.clone(),
        )
        .unwrap()
    }
}

fn protocol(features: &[&str]) -> serde_json::Value {
    serde_json::json!({"protocol": {
        "minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": features, "writerFeatures": features,
    }})
}

fn metadata(id: &str) -> serde_json::Value {
    serde_json::json!({"metaData": {
        "id": id, "format": {"provider": "parquet", "options": {}},
        "schemaString": "{\"type\":\"struct\",\"fields\":[]}",
        "partitionColumns": [], "configuration": {},
    }})
}

fn table() -> Table {
    let mut table = Table::new();
    table
        .commit(&[protocol(&[]), metadata("first")])
        .commit(&[serde_json::json!({"txn": {"appId": "a", "version": 1}})])
        .commit(&[protocol(&["deletionVectors"])])
        .commit(&[metadata("second")])
        .commit(&[serde_json::json!({"txn": {"appId": "a", "version": 2}})]);
    table
}

fn names(versions: &[Version]) -> Vec<String> {
    versions.iter().map(|v| format!("{v:020}.json")).collect()
}

#[rstest]
#[case::protocol(LogStateSelection::ReaderProtocol, vec![4, 3, 2])]
#[case::metadata_id(LogStateSelection::MetadataId, vec![4, 3])]
#[case::both(LogStateSelection::ReaderProtocolAndMetadataId, vec![4, 3, 2])]
fn replay_reads_newest_first_and_stops_when_answered(
    #[case] selection: LogStateSelection,
    #[case] expected_reads: Vec<Version>,
) {
    let table = table();
    let (engine, reads) = table.engine();
    let state = replay_log_state(&engine, &table.files(), 4, selection).unwrap();
    if selection.protocol() {
        let (version, protocol) = state.reader_protocol.unwrap();
        assert_eq!(version, 2);
        assert_eq!(
            protocol.reader_features,
            Some(vec!["deletionVectors".to_string()])
        );
        assert_eq!(
            protocol.validate().unwrap().reader_features(),
            Some([TableFeature::DeletionVectors].as_slice())
        );
    } else {
        assert_eq!(state.reader_protocol, None);
    }
    if selection.metadata_id() {
        assert_eq!(state.metadata_id, Some((3, "second".to_string())));
    } else {
        assert_eq!(state.metadata_id, None);
    }
    assert_eq!(*reads.lock().unwrap(), names(&expected_reads));
}

#[test]
fn replay_honors_upto() {
    let table = table();
    let (engine, reads) = table.engine();
    let state =
        replay_log_state(&engine, &table.files(), 2, LogStateSelection::MetadataId).unwrap();
    assert_eq!(state.metadata_id, Some((0, "first".to_string())));
    assert_eq!(*reads.lock().unwrap(), names(&[2, 1, 0]));
}

#[test]
fn invalid_reader_facts_are_returned_unvalidated() {
    let mut table = Table::new();
    table.commit(&[serde_json::json!({"protocol": {
        "minReaderVersion": 3, "minWriterVersion": 7, "writerFeatures": [],
    }})]);
    let (engine, _) = table.engine();
    let result = replay_log_state(
        &engine,
        &table.files(),
        0,
        LogStateSelection::ReaderProtocol,
    );
    let (version, raw) = result.unwrap().reader_protocol.unwrap();
    assert_eq!(version, 0);
    assert_eq!(
        raw,
        RawReaderProtocol {
            min_reader_version: 3,
            reader_features: None,
        }
    );
    assert!(matches!(
        raw.validate(),
        Err(KernelError::InvalidProtocol(_))
    ));
}

#[test]
fn unanswered_selection_fails() {
    let mut table = Table::new();
    table.commit(&[metadata("only")]);
    let (engine, _) = table.engine();
    let result = replay_log_state(
        &engine,
        &table.files(),
        0,
        LogStateSelection::ReaderProtocol,
    );
    assert!(
        matches!(result, Err(KernelError::MissingProtocol)),
        "{result:?}"
    );
}

#[test]
fn replay_reads_the_checkpoint_when_commits_do_not_answer() {
    let (path, _tempdir) = resolve_test_table_path("with_checkpoint_no_last_checkpoint").unwrap();
    let root = TableRoot::caller_validated(Url::from_directory_path(path).unwrap()).unwrap();
    let log_root = root.log_root().unwrap();
    let local = |name: &str| {
        let url = log_root.join(name).unwrap();
        let size = std::fs::metadata(url.to_file_path().unwrap())
            .unwrap()
            .len();
        LogFile::try_new(url, Some(size)).unwrap()
    };
    let files = LogFileSet::try_new(
        vec![local("00000000000000000002.checkpoint.parquet")],
        vec![local("00000000000000000003.json")],
    )
    .unwrap();
    let engine = SyncEngine::new();
    let state = replay_log_state(
        &engine,
        &files,
        3,
        LogStateSelection::ReaderProtocolAndMetadataId,
    )
    .unwrap();
    assert_eq!(state.reader_protocol.map(|(v, _)| v), Some(2));
    assert_eq!(state.metadata_id.map(|(v, _)| v), Some(2));
}

const V2_NAME: &str = "00000000000000000005.checkpoint.37ac7d94-7f55-458d-85a4-7ac24e88ab53.json";

/// A log of a V2 checkpoint at version 5 and the commits from version 6.
fn v2_log(checkpoint: &[serde_json::Value], commits: &[Vec<serde_json::Value>]) -> Table {
    let mut table = Table::new();
    let mut lines = vec![serde_json::json!({"checkpointMetadata": {"version": 5, "tags": null}})];
    lines.extend_from_slice(checkpoint);
    table.checkpoint = Some(table.put(V2_NAME, &lines));
    for (version, lines) in (6..).zip(commits) {
        let file = table.put(&format!("{version:020}.json"), lines);
        table.commits.push(file);
    }
    table
}

fn txn(version: u64) -> serde_json::Value {
    serde_json::json!({"txn": {"appId": "a", "version": version}})
}

#[rstest]
#[case::protocol_from_a_commit(vec![metadata("base")], vec![vec![protocol(&["v2Checkpoint"])], vec![txn(1)]], 6, "base", 5)]
#[case::metadata_from_a_commit(vec![protocol(&["v2Checkpoint"])], vec![vec![txn(1)], vec![metadata("later")]], 5, "later", 7)]
fn a_commit_supplies_the_action_a_v2_checkpoint_lacks(
    #[case] checkpoint: Vec<serde_json::Value>,
    #[case] commits: Vec<Vec<serde_json::Value>>,
    #[case] protocol_version: Version,
    #[case] id: &str,
    #[case] id_version: Version,
    #[values(
        LogStateSelection::ReaderProtocol,
        LogStateSelection::MetadataId,
        LogStateSelection::ReaderProtocolAndMetadataId
    )]
    selection: LogStateSelection,
) {
    let table = v2_log(&checkpoint, &commits);
    let (engine, reads) = table.engine();
    let state = replay_log_state(&engine, &table.files(), 7, selection).unwrap();
    assert_eq!(
        state.reader_protocol.map(|(version, _)| version),
        selection.protocol().then_some(protocol_version)
    );
    assert_eq!(
        state.metadata_id,
        selection
            .metadata_id()
            .then(|| (id_version, id.to_string()))
    );
    // Each file is read at most once, newest first, as with a complete checkpoint.
    let order = [names(&[7, 6]), vec![V2_NAME.to_string()]].concat();
    let reads = reads.lock().unwrap();
    assert_eq!(*reads, order[..reads.len()]);
}

#[rstest]
#[case::protocol(vec![metadata("base")], vec![], "protocol")]
#[case::metadata(vec![protocol(&["v2Checkpoint"])], vec![], "metaData")]
#[case::both(vec![], vec![], "protocol and metaData")]
#[case::another_action_supplied(vec![], vec![vec![metadata("later")]], "protocol")]
#[case::supplied_after_the_version(vec![metadata("base")], vec![vec![txn(1)], vec![protocol(&[])]], "protocol")]
fn a_v2_checkpoint_action_nothing_supplies_is_refused(
    #[case] checkpoint: Vec<serde_json::Value>,
    #[case] commits: Vec<Vec<serde_json::Value>>,
    #[case] missing: &str,
) {
    let table = v2_log(&checkpoint, &commits);
    let (engine, _) = table.engine();
    // Each case reaches the checkpoint: the selection needs the action that is missing, or for
    // the metadata case the protocol the checkpoint holds.
    let result = replay_log_state(
        &engine,
        &table.files(),
        6,
        LogStateSelection::ReaderProtocol,
    );
    match result {
        Err(KernelError::InvalidCheckpoint(text)) => {
            assert!(text.contains(V2_NAME), "{text}");
            assert!(text.ends_with(&format!("is missing {missing}")), "{text}");
        }
        other => panic!("{other:?}"),
    }
}

// @spec CORE-SRD-DLT-5308
#[test]
fn a_v2_checkpoint_cannot_use_a_commit_action_with_an_empty_id() {
    let table = v2_log(
        &[protocol(&["v2Checkpoint"])],
        &[vec![serde_json::json!({"metaData": {"id": ""}})]],
    );
    let (engine, reads) = table.engine();
    let result = replay_log_state(
        &engine,
        &table.files(),
        6,
        LogStateSelection::ReaderProtocol,
    );
    assert!(
        matches!(result, Err(KernelError::MissingMetadata)),
        "{result:?}"
    );
    assert_eq!(*reads.lock().unwrap(), names(&[6]));
}

#[rstest]
#[case::empty(serde_json::json!({"metaData": {"id": ""}}))]
#[case::null(serde_json::json!({"metaData": {"id": null}}))]
#[case::absent(serde_json::json!({"metaData": {"configuration": {}}}))]
fn metadata_without_an_id_does_not_fall_back_to_an_older_one(#[case] newest: serde_json::Value) {
    let mut table = Table::new();
    table
        .commit(&[protocol(&[]), metadata("older")])
        .commit(&[newest]);
    let (engine, reads) = table.engine();
    let result = replay_log_state(&engine, &table.files(), 1, LogStateSelection::MetadataId);
    assert!(
        matches!(result, Err(KernelError::MissingMetadata)),
        "{result:?}"
    );
    assert_eq!(*reads.lock().unwrap(), names(&[1]));
}

#[test]
fn a_protocol_without_a_reader_version_does_not_fall_back_to_an_older_one() {
    let mut table = Table::new();
    table
        .commit(&[protocol(&[]), metadata("id")])
        .commit(&[serde_json::json!({"protocol": {"minWriterVersion": 7}})]);
    let (engine, reads) = table.engine();
    let result = replay_log_state(
        &engine,
        &table.files(),
        1,
        LogStateSelection::ReaderProtocol,
    );
    assert!(
        matches!(result, Err(KernelError::MissingProtocol)),
        "{result:?}"
    );
    assert_eq!(*reads.lock().unwrap(), names(&[1]));
}

const SELECTIONS: [LogStateSelection; 3] = [
    LogStateSelection::ReaderProtocol,
    LogStateSelection::MetadataId,
    LogStateSelection::ReaderProtocolAndMetadataId,
];

/// Two actions of one kind that differ in a fact replay returns, or in one it does not.
fn different_actions(kind: &str, in_a_returned_fact: bool) -> [serde_json::Value; 2] {
    let (mut first, mut second) = match kind {
        "protocol" => (protocol(&["v2Checkpoint"]), protocol(&["v2Checkpoint"])),
        _ => (metadata("a"), metadata("a")),
    };
    match (kind, in_a_returned_fact) {
        ("protocol", true) => second = protocol(&["deletionVectors", "v2Checkpoint"]),
        ("protocol", false) => second[kind]["writerFeatures"] = serde_json::json!([]),
        (_, true) => second = metadata("b"),
        _ => first[kind]["schemaString"] = "{\"type\":\"struct\",\"fields\":[{}]}".into(),
    }
    [first, second]
}

/// A V2 checkpoint at 5 lacking `kind`, and commits 6 and 7. The one at `version` holds `lines`.
fn log_supplied_at(kind: &str, version: Version, lines: Vec<serde_json::Value>) -> Table {
    let kept = match kind {
        "protocol" => metadata("base"),
        _ => protocol(&["v2Checkpoint"]),
    };
    let mut commits = vec![vec![txn(1)], vec![txn(2)]];
    commits[version as usize - 6] = lines;
    v2_log(&[kept], &commits)
}

// Every selection reads the supplying commit, at the target version or below it. One that asks for
// the supplied action alone has its answer in the first batch and takes no other.
// @spec CORE-SRD-DLT-5306
#[rstest]
fn two_different_actions_in_a_supplying_commit_are_refused(
    #[values("protocol", "metaData")] kind: &str,
    #[values(6, 7)] version: Version,
    #[values(true, false)] in_a_returned_fact: bool,
    #[values(0, 3_000)] lines_between: usize,
) {
    let [first, second] = different_actions(kind, in_a_returned_fact);
    let mut lines = vec![first.clone()];
    lines.extend((0..lines_between as u64).map(txn));
    lines.push(second);
    let table = log_supplied_at(kind, version, lines);
    let repeated = log_supplied_at(kind, version, vec![first.clone(), first]);
    for selection in SELECTIONS {
        let (engine, _) = table.engine();
        let result = replay_log_state(&engine, &table.files(), 7, selection);
        let only_the_kind = match kind {
            "protocol" => LogStateSelection::ReaderProtocol,
            _ => LogStateSelection::MetadataId,
        };
        let taken = lines_between == 0 || selection != only_the_kind;
        if in_a_returned_fact && taken {
            let error = result.expect_err("two different actions").to_string();
            let expected = format!("two different {kind} actions at version {version}");
            assert!(error.contains(&expected), "{selection:?}: {error}");
        } else {
            // Replay does not read the field or the line that differs.
            result.unwrap();
        }

        // The same action twice is one action.
        let (engine, _) = repeated.engine();
        replay_log_state(&engine, &repeated.files(), 7, selection).unwrap();
    }
}

/// One batch of the engine's JSON reader, and a commit many batches long.
const BATCH_LINES: usize = 1_024;
const MANY_LINES: usize = 10_000;

/// A commit of `first`, thousands of other lines and `last`, above one that answers everything.
fn long_commit(first: &[serde_json::Value], last: &[serde_json::Value]) -> Table {
    let mut lines = first.to_vec();
    lines.extend((0..MANY_LINES as u64).map(txn));
    lines.extend_from_slice(last);
    let mut table = Table::new();
    table
        .commit(&[protocol(&[]), metadata("older")])
        .commit(&lines);
    table
}

// @spec CORE-SRD-DLT-5309
#[rstest]
fn a_commit_is_read_no_further_than_the_batch_that_answers(
    #[values(
        LogStateSelection::ReaderProtocol,
        LogStateSelection::MetadataId,
        LogStateSelection::ReaderProtocolAndMetadataId
    )]
    selection: LogStateSelection,
    #[values(true, false)] contradicted_later: bool,
) {
    let facts = [protocol(&["deletionVectors"]), metadata("newest")];
    let last = match contradicted_later {
        true => vec![protocol(&["columnMapping"]), metadata("other")],
        false => vec![],
    };
    let table = long_commit(&facts, &last);
    let (engine, reads) = table.engine();
    let state = replay_log_state(&engine, &table.files(), 1, selection).unwrap();
    assert_eq!(table.lines.load(Ordering::Relaxed), BATCH_LINES);
    assert_eq!(*reads.lock().unwrap(), names(&[1]));
    if let Some((version, protocol)) = state.reader_protocol {
        let features = protocol.reader_features.unwrap();
        assert_eq!(
            (version, features),
            (1, vec!["deletionVectors".to_string()])
        );
    }
    if let Some(id) = state.metadata_id {
        assert_eq!(id, (1, "newest".to_string()));
    }
}

// A fact at the end of a commit is newer than the older commit's, and is found there. The first
// batch holds the other fact, which answers the selection that asks for it alone.
// @spec CORE-SRD-DLT-5309
#[rstest]
#[case::protocol_last(metadata("newest"), protocol(&["deletionVectors"]), LogStateSelection::MetadataId)]
#[case::metadata_last(protocol(&["deletionVectors"]), metadata("newest"), LogStateSelection::ReaderProtocol)]
fn a_fact_at_the_end_of_a_commit_is_found(
    #[case] first: serde_json::Value,
    #[case] last: serde_json::Value,
    #[case] answered_first: LogStateSelection,
) {
    for selection in SELECTIONS {
        let table = long_commit(std::slice::from_ref(&first), std::slice::from_ref(&last));
        let (engine, reads) = table.engine();
        let state = replay_log_state(&engine, &table.files(), 1, selection).unwrap();
        assert_eq!(*reads.lock().unwrap(), names(&[1]), "{selection:?}");
        let version = state.reader_protocol.map(|(version, _)| version);
        assert_eq!(version, selection.protocol().then_some(1), "{selection:?}");
        let id = selection.metadata_id().then(|| (1, "newest".to_string()));
        assert_eq!(state.metadata_id, id, "{selection:?}");
        let expected = match selection == answered_first {
            true => BATCH_LINES,
            false => MANY_LINES + 2,
        };
        assert_eq!(
            table.lines.load(Ordering::Relaxed),
            expected,
            "{selection:?}"
        );
    }
}

// A fact a newer commit answered does not count as found in the older one being read.
// @spec CORE-SRD-DLT-5309
#[test]
fn a_fact_still_open_below_a_newer_commit_is_read_to_its_batch() {
    let mut table = long_commit(&[protocol(&["columnMapping"])], &[metadata("newest")]);
    table.commit(&[protocol(&["deletionVectors"])]);
    let (engine, reads) = table.engine();
    let selection = LogStateSelection::ReaderProtocolAndMetadataId;
    let state = replay_log_state(&engine, &table.files(), 2, selection).unwrap();
    assert_eq!(state.reader_protocol.unwrap().0, 2);
    assert_eq!(state.metadata_id, Some((1, "newest".to_string())));
    assert_eq!(*reads.lock().unwrap(), names(&[2, 1]));
    assert_eq!(table.lines.load(Ordering::Relaxed), 1 + MANY_LINES + 2);

    let mut table = long_commit(&[metadata("newest")], &[]);
    table.commit(&[protocol(&["deletionVectors"])]);
    let (engine, _) = table.engine();
    let state = replay_log_state(&engine, &table.files(), 2, selection).unwrap();
    assert_eq!(state.metadata_id, Some((1, "newest".to_string())));
    assert_eq!(table.lines.load(Ordering::Relaxed), 1 + BATCH_LINES);
}

// @spec CORE-SRD-DLT-5308
#[rstest]
#[case::protocol_empty("protocol", serde_json::json!({}))]
#[case::protocol_without_a_reader_version("protocol", serde_json::json!({"minWriterVersion": 7}))]
#[case::metadata_empty("metaData", serde_json::json!({}))]
#[case::metadata_without_an_id("metaData", serde_json::json!({"configuration": {}}))]
#[case::metadata_with_an_empty_id("metaData", serde_json::json!({"id": ""}))]
fn a_damaged_newest_action_is_refused_whatever_the_selection(
    #[case] kind: &str,
    #[case] damaged: serde_json::Value,
    #[values(7, 8)] upto: Version,
    #[values(true, false)] checkpoint_holds_it: bool,
) {
    let line = serde_json::json!({ kind: damaged });
    let [valid, _] = different_actions(kind, true);
    let mut checkpoint = vec![protocol(&["v2Checkpoint"]), metadata("base")];
    if !checkpoint_holds_it {
        checkpoint.remove(usize::from(kind != "protocol"));
    }
    // An older commit holds a good action, which must not stand in for the damaged one.
    let commits = vec![vec![valid.clone()], vec![line.clone()], vec![txn(1)]];
    let table = v2_log(&checkpoint, &commits);
    let superseded = v2_log(&checkpoint, &[vec![line.clone()], vec![valid.clone()]]);
    let beside_a_good_one = v2_log(&checkpoint, &[vec![valid, line]]);
    for selection in SELECTIONS {
        let (engine, _) = table.engine();
        let result = replay_log_state(&engine, &table.files(), upto, selection);
        let refused = match kind {
            "protocol" => matches!(result, Err(KernelError::MissingProtocol)),
            _ => matches!(result, Err(KernelError::MissingMetadata)),
        };
        assert!(refused, "{selection:?}: {result:?}");

        // A newer good action decides, so the damaged one below it does not matter.
        let (engine, _) = superseded.engine();
        replay_log_state(&engine, &superseded.files(), 7, selection).unwrap();

        let (engine, _) = beside_a_good_one.engine();
        let result = replay_log_state(&engine, &beside_a_good_one.files(), 6, selection);
        let error = result.expect_err("two different actions").to_string();
        assert!(error.contains("two different"), "{selection:?}: {error}");
    }
}

// @spec CORE-SRD-DLT-5306
#[test]
fn a_checkpoint_batch_with_two_different_selected_actions_is_refused() {
    for kind in ["protocol", "metaData"] {
        let mut actions = different_actions(kind, true).to_vec();
        actions.push(match kind {
            "protocol" => metadata("base"),
            _ => protocol(&["v2Checkpoint"]),
        });
        let table = v2_log(&actions, &[]);
        let (engine, _) = table.engine();
        let selection = LogStateSelection::ReaderProtocolAndMetadataId;
        let error = replay_log_state(&engine, &table.files(), 5, selection)
            .expect_err("two different actions")
            .to_string();
        assert!(
            error.contains(&format!("two different {kind} actions")),
            "{error}"
        );
        assert!(error.contains(V2_NAME), "{error}");
    }
}

/// Serves a classic-named checkpoint a row group at a time and records each group's projection.
struct RowGroups {
    inner: Arc<dyn Engine>,
    groups: Vec<FileMeta>,
    is_v2: Option<bool>,
    projections: Arc<Mutex<Vec<Vec<String>>>>,
}

impl CheckpointReader for RowGroups {
    fn row_groups(&self) -> usize {
        self.groups.len()
    }

    fn leaf_presence(&self, leaf: &[&str]) -> Option<bool> {
        assert_eq!(leaf, ["checkpointMetadata", "version"]);
        self.is_v2
    }

    fn read_group(
        &mut self,
        index: usize,
        schema: SchemaRef,
    ) -> KernelResult<Box<dyn KernelResultIterator<Box<dyn EngineData>>>> {
        let fields = schema.fields().map(|field| field.name().clone()).collect();
        self.projections.lock().unwrap().push(fields);
        self.inner
            .json_handler()
            .read_json_files(&self.groups[index..=index], schema, None)
    }
}

struct RowGroupHandler {
    inner: Arc<dyn Engine>,
    groups: Vec<FileMeta>,
    is_v2: Option<bool>,
    projections: Arc<Mutex<Vec<Vec<String>>>>,
}

impl ParquetHandler for RowGroupHandler {
    fn read_parquet_files(
        &self,
        _files: &[FileMeta],
        _physical_schema: SchemaRef,
        _predicate: Option<crate::PredicateRef>,
    ) -> KernelResult<crate::FileDataReadResultIterator> {
        panic!("replay reads the open checkpoint");
    }

    fn write_parquet_file(
        &self,
        _location: Url,
        _data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<crate::FileSize> {
        panic!("replay never writes");
    }

    fn read_parquet_footer(&self, _file: &FileMeta) -> KernelResult<crate::ParquetFooter> {
        panic!("replay reads the open checkpoint");
    }

    fn open_checkpoint_replay(
        &self,
        _file: &FileMeta,
        classic: bool,
    ) -> KernelResult<Option<Box<dyn CheckpointReader>>> {
        assert!(classic);
        Ok(Some(Box::new(RowGroups {
            inner: self.inner.clone(),
            groups: self.groups.clone(),
            is_v2: self.is_v2,
            projections: self.projections.clone(),
        })))
    }
}

const P: &str = "protocol";
const M: &str = "metaData";
const C: &str = "checkpointMetadata";

/// The row groups hold a filler action, `protocol`, the V2 marker if any, `metaData` if any, and a
/// filler action. An action a commit supplies stays in the projection, so an engine that merges
/// the reads of adjacent columns sends no more requests than for a checkpoint holding it.
#[rstest]
#[case::known_v1(Some(false), false, true, false, LogStateSelection::ReaderProtocol, Some(vec![vec![P], vec![P]]))]
#[case::known_v1_both(Some(false), false, true, false, LogStateSelection::ReaderProtocolAndMetadataId, Some(vec![vec![P, M], vec![P, M], vec![M], vec![M]]))]
#[case::known_v2(Some(true), true, true, false, LogStateSelection::ReaderProtocol, Some(vec![vec![P, M], vec![P, M], vec![M], vec![M]]))]
#[case::unknown_v1(None, false, false, false, LogStateSelection::ReaderProtocol, Some(vec![vec![P, M, C], vec![P, M, C], vec![M, C], vec![M, C], vec![M, C]]))]
#[case::unknown_v2_lacking_metadata(
    None,
    true,
    false,
    false,
    LogStateSelection::ReaderProtocol,
    None
)]
#[case::metadata_in_a_commit(None, true, false, true, LogStateSelection::ReaderProtocol, Some(vec![vec![P, M, C], vec![P, M, C]]))]
fn a_row_group_is_projected_to_the_open_questions(
    #[case] is_v2: Option<bool>,
    #[case] marker: bool,
    #[case] checkpoint_metadata: bool,
    #[case] commit_metadata: bool,
    #[case] selection: LogStateSelection,
    #[case] expected: Option<Vec<Vec<&str>>>,
) {
    let mut table = Table::new();
    let marker = match marker {
        true => serde_json::json!({"checkpointMetadata": {"version": 5}}),
        false => txn(1),
    };
    let groups = [
        txn(0),
        protocol(&["v2Checkpoint"]),
        marker,
        if checkpoint_metadata {
            metadata("id")
        } else {
            txn(2)
        },
        txn(3),
    ];
    let groups = groups
        .iter()
        .zip(0..)
        .map(|(line, i): (_, Version)| {
            let file = table.put(&format!("{i:020}.json"), std::slice::from_ref(line));
            file.to_file_meta().unwrap()
        })
        .collect();
    let checkpoint = "00000000000000000005.checkpoint.parquet";
    table.checkpoint = Some(table.put(checkpoint, &[]));
    let commit = table.put(
        "00000000000000000006.json",
        &[if commit_metadata {
            metadata("later")
        } else {
            txn(4)
        }],
    );
    table.commits.push(commit);

    let projections = Arc::new(Mutex::new(vec![]));
    let inner: Arc<dyn Engine> = Arc::new(SyncEngine::new_with_store(table.store.clone()));
    let engine =
        DelegatingEngine::new(inner.clone()).with_parquet_handler(Arc::new(RowGroupHandler {
            inner,
            groups,
            is_v2,
            projections: projections.clone(),
        }));
    let result = replay_log_state(&engine, &table.files(), 6, selection);
    match expected {
        Some(expected) => {
            let state = result.unwrap();
            assert_eq!(state.reader_protocol.map(|(version, _)| version), Some(5));
            assert_eq!(*projections.lock().unwrap(), expected);
        }
        None => {
            let error = result.unwrap_err().to_string();
            assert!(
                error.ends_with("checkpoint.parquet is missing metaData"),
                "{error}"
            );
        }
    }
}

/// Leaves out the batches in which no column has a value, as the predicate allows it.
struct Omitting(Arc<dyn JsonHandler>, Arc<AtomicUsize>);

impl JsonHandler for Omitting {
    fn parse_json(
        &self,
        json_strings: Box<dyn EngineData>,
        output_schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        self.0.parse_json(json_strings, output_schema)
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<crate::FileDataReadResultIterator> {
        let present = |name| Predicate::is_not_null(Expression::column([name]));
        let expected = Predicate::or(present("protocol"), present("metaData"));
        assert_eq!(predicate.as_deref(), Some(&expected));
        let omitted = self.1.clone();
        let batches = self.0.read_json_files(files, physical_schema, None)?;
        Ok(Box::new(batches.filter(move |batch| {
            let Ok(batch) = batch else { return true };
            let held = ["protocol", "metaData"]
                .iter()
                .any(|name| batch.top_level_value_count(name) != Some(0));
            omitted.fetch_add(usize::from(!held), Ordering::Relaxed);
            held
        })))
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<crate::FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<crate::FileSize> {
        self.0.write_json_file(path, data, overwrite)
    }
}

/// A commit is read with a predicate for its two actions, and an engine that omits the rest of its
/// rows answers as one that returns them.
#[test]
fn an_engine_may_omit_the_rows_replay_does_not_ask_for() {
    let add = serde_json::json!({"add": {"path": "a.parquet"}});
    let mut table = Table::new();
    table
        .commit(&[protocol(&["columnMapping"]), metadata("id-0")])
        .commit(&[add.clone()])
        .commit(&[metadata("id-2"), add.clone()])
        .commit(&[add]);
    let selection = LogStateSelection::ReaderProtocolAndMetadataId;
    let (whole, _) = table.engine();
    let expected = replay_log_state(&whole, &table.files(), 3, selection).unwrap();
    let inner = Arc::new(SyncEngine::new_with_store(table.store.clone()));
    let omitted = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(Omitting(inner.json_handler(), omitted.clone()));
    let engine = DelegatingEngine::new(inner).with_json_handler(handler);
    let found = replay_log_state(&engine, &table.files(), 3, selection).unwrap();
    assert_eq!(found, expected);
    assert_eq!(found.metadata_id, Some((2, "id-2".to_string())));
    assert_eq!(omitted.load(Ordering::Relaxed), 2);
}
