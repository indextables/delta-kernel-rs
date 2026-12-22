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
use crate::{FileMeta, JsonHandler, TableRoot};

/// Records the JSON files read.
struct Reads {
    inner: Arc<dyn JsonHandler>,
    reads: Arc<Mutex<Vec<String>>>,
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
        self.inner
            .read_json_files(files, physical_schema, predicate)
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
}

impl Table {
    fn new() -> Self {
        Self {
            store: Arc::new(InMemory::new()),
            root: TableRoot::caller_validated(Url::parse("memory:///t/").unwrap()).unwrap(),
            checkpoint: None,
            commits: vec![],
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
#[case::supplied_without_an_id(
    vec![protocol(&["v2Checkpoint"])],
    vec![vec![serde_json::json!({"metaData": {"id": ""}})]],
    "metaData"
)]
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
