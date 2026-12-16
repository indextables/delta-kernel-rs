use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rstest::rstest;
use url::Url;

use super::*;
use crate::actions::STATS_PARSED;
use crate::engine::arrow_conversion::TryIntoArrow as _;
use crate::engine::sync::SyncEngine;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::object_store::memory::InMemory;
use crate::object_store::path::Path as ObjectPath;
use crate::object_store::{DynObjectStore, ObjectStoreExt as _};
use crate::parquet::arrow::ArrowWriter;
use crate::schema::schema_ref;
use crate::unit_test_utils::resolve_test_table_path;
use crate::{
    FileDataReadResultIterator, FileMeta, FileSize, LogFile, ParquetFooter, ParquetHandler,
    PredicateRef,
};

fn fixture(table_name: &str) -> (TableRoot, Option<tempfile::TempDir>) {
    let (path, tempdir) = resolve_test_table_path(table_name).unwrap();
    let url = Url::from_directory_path(path).unwrap();
    (TableRoot::caller_validated(url).unwrap(), tempdir)
}

fn local_file(root: &TableRoot, name: &str) -> LogFile {
    let url = root.log_root().unwrap().join(name).unwrap();
    let size = std::fs::metadata(url.to_file_path().unwrap())
        .unwrap()
        .len();
    LogFile::try_new(url, Some(size)).unwrap()
}

/// An owned copy of a file action, for assertions.
#[derive(Debug, Clone, PartialEq)]
struct Owned {
    kind: FileActionKind,
    version: Version,
    path: String,
    location: Url,
    dv: Option<String>,
    size: Option<i64>,
    data_change: bool,
    partition_values: Option<Vec<(String, Option<String>)>>,
    stats: Option<String>,
    deletion_timestamp: Option<i64>,
}

fn collect(read: LogFileRead) -> (Vec<Owned>, Vec<VersionFacts>, Vec<LogFile>) {
    let (mut actions, mut facts, mut sidecars) = (vec![], vec![], vec![]);
    for batch in read.batches {
        let batch = batch.unwrap();
        batch
            .file_actions
            .for_each_with_deletion_timestamp(|a, deletion_timestamp| {
                actions.push(Owned {
                    kind: a.kind,
                    version: a.version,
                    path: a.path.to_string(),
                    location: a.location.clone(),
                    dv: a.dv_unique_id(),
                    size: a.size,
                    data_change: a.data_change,
                    partition_values: a.partition_values.map(|pv| {
                        pv.iter()
                            .map(|(k, v)| (k.to_string(), v.map(str::to_string)))
                            .collect()
                    }),
                    stats: a.stats.map(str::to_string),
                    deletion_timestamp,
                });
                Ok(())
            })
            .unwrap();
        facts.extend(batch.per_version);
        sidecars.extend(batch.sidecars);
    }
    (actions, facts, sidecars)
}

#[test]
fn commit_read_reports_facts_before_batches_and_borrowed_actions() {
    let (root, _tempdir) = fixture("table-with-dv-small");
    let selection = ActionSelection {
        stats: true,
        protocol_metadata: true,
        ..Default::default()
    };
    let reader = LogFileActionReader::new(&root, selection);
    let engine = SyncEngine::new();

    let read = reader
        .read(&engine, &local_file(&root, "00000000000000000000.json"))
        .unwrap();
    assert_eq!(read.commit_facts.len(), 1);
    let facts = read.commit_facts[0];
    assert_eq!(facts.version, 0);
    assert_eq!((facts.adds, facts.removes), (1, 0));
    assert_eq!((facts.protocols, facts.metadata), (1, 1));
    assert_eq!(facts.other, 1, "commitInfo");
    assert_eq!(facts.data_change, Some(true));

    let (actions, per_version, _) = collect(read);
    assert_eq!(actions.len(), 1);
    let add = &actions[0];
    assert_eq!(add.kind, FileActionKind::Add);
    assert_eq!(add.location, root.as_url().join(&add.path).unwrap());
    assert!(add.stats.is_some());
    assert_eq!(add.partition_values, Some(vec![]));
    assert_eq!(per_version.len(), 1);
    assert!(per_version[0].protocol.is_some() && per_version[0].metadata.is_some());

    // The deletion vector commit removes the file and re-adds it with a vector.
    let read = reader
        .read(&engine, &local_file(&root, "00000000000000000001.json"))
        .unwrap();
    let facts = read.commit_facts[0];
    assert_eq!((facts.adds, facts.removes), (1, 1));
    let (actions, per_version, _) = collect(read);
    assert!(per_version.is_empty());
    let kinds: Vec<_> = actions.iter().map(|a| a.kind).collect();
    assert!(kinds.contains(&FileActionKind::Add) && kinds.contains(&FileActionKind::Remove));
    let re_add = actions
        .iter()
        .find(|a| a.kind == FileActionKind::Add)
        .unwrap();
    assert!(re_add.dv.is_some());
}

#[test]
fn checkpoint_read_skips_remove_tombstones() {
    let (root, _tempdir) = fixture("with_checkpoint_no_last_checkpoint");
    let reader = LogFileActionReader::new(&root, ActionSelection::default());
    let read = reader
        .read(
            &SyncEngine::new(),
            &local_file(&root, "00000000000000000002.checkpoint.parquet"),
        )
        .unwrap();
    assert!(read.commit_facts.is_empty());
    let (actions, _, _) = collect(read);
    assert!(!actions.is_empty());
    assert!(
        actions
            .iter()
            .all(|a| a.kind == FileActionKind::Add && a.version == 2)
    );
    assert!(
        actions.iter().all(|a| a.stats.is_none()),
        "stats not selected"
    );
}

#[rstest]
#[case::parquet("v2-checkpoints-parquet-with-sidecars")]
#[case::json("v2-checkpoints-json-with-sidecars")]
fn v2_checkpoint_read_reports_sidecars(#[case] table_name: &str) {
    let (root, _tempdir) = fixture(table_name);
    let log_dir = root.log_root().unwrap().to_file_path().unwrap();
    let checkpoint = std::fs::read_dir(log_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .find(|name| {
            name.contains(".checkpoint.") && !name.starts_with('.') && !name.ends_with(".crc")
        })
        .unwrap();
    let file = local_file(&root, &checkpoint);
    let selection = ActionSelection {
        sidecars: SidecarSelection::IfPresent,
        ..Default::default()
    };
    let read = LogFileActionReader::new(&root, selection)
        .read(&SyncEngine::new(), &file)
        .unwrap();
    let (_, _, sidecars) = collect(read);
    assert!(!sidecars.is_empty());
    let sidecars_dir = root.log_root().unwrap().join("_sidecars/").unwrap();
    for sidecar in &sidecars {
        assert_eq!(sidecar.kind(), LogFileKind::Sidecar);
        assert_eq!(sidecar.version(), file.version());
        assert!(
            sidecar
                .location()
                .as_str()
                .starts_with(sidecars_dir.as_str())
        );
        assert!(sidecar.size().is_some());
    }

    // Each sidecar reads as its own file.
    let read = LogFileActionReader::new(&root, ActionSelection::default())
        .read(&SyncEngine::new(), &sidecars[0])
        .unwrap();
    let (actions, _, _) = collect(read);
    assert!(!actions.is_empty());
}

// === Crafted commits ===

struct Memory {
    store: Arc<DynObjectStore>,
    root: TableRoot,
}

impl Memory {
    fn new() -> Self {
        Self {
            store: Arc::new(InMemory::new()),
            root: TableRoot::caller_validated(Url::parse("memory:///t/").unwrap()).unwrap(),
        }
    }

    fn commit(&self, version: Version, lines: &[serde_json::Value]) -> LogFile {
        let body: String = lines.iter().map(|l| format!("{l}\n")).collect();
        let size = body.len() as u64;
        let path = ObjectPath::from(format!("t/_delta_log/{version:020}.json"));
        futures::executor::block_on(self.store.put(&path, Bytes::from(body).into())).unwrap();
        let url = self
            .root
            .log_root()
            .unwrap()
            .join(&format!("{version:020}.json"))
            .unwrap();
        LogFile::try_new(url, Some(size)).unwrap()
    }

    fn engine(&self) -> SyncEngine {
        SyncEngine::new_with_store(self.store.clone())
    }
}

fn add(path: &str, partition_values: serde_json::Value, data_change: bool) -> serde_json::Value {
    serde_json::json!({"add": {
        "path": path, "partitionValues": partition_values, "size": 10,
        "modificationTime": 1, "dataChange": data_change,
    }})
}

#[rstest]
#[case::drop(MapNulls::Drop, vec![("a".to_string(), Some("1".to_string()))])]
#[case::keep(MapNulls::Keep, vec![("a".to_string(), Some("1".to_string())), ("b".to_string(), None)])]
fn partition_nulls_follow_the_selection(
    #[case] nulls: MapNulls,
    #[case] expected: Vec<(String, Option<String>)>,
) {
    let table = Memory::new();
    let file = table.commit(
        3,
        &[
            add("x.parquet", serde_json::json!({"a": "1", "b": null}), true),
            serde_json::json!({"remove": {"path": "y.parquet", "dataChange": true}}),
        ],
    );
    let selection = ActionSelection {
        partition_map: nulls,
        ..Default::default()
    };
    let read = LogFileActionReader::new(&table.root, selection)
        .read(&table.engine(), &file)
        .unwrap();
    let (actions, _, _) = collect(read);
    assert_eq!(actions[0].partition_values, Some(expected));
    // A remove that recorded no partition values reports none, apart from an empty map.
    assert_eq!(actions[1].kind, FileActionKind::Remove);
    assert_eq!(actions[1].partition_values, None);
}

#[rstest]
#[case::all_false(vec![false, false], Some(false))]
#[case::mixed(vec![false, true], Some(true))]
#[case::none(vec![], None)]
fn commit_data_change_summarizes_its_file_actions(
    #[case] changes: Vec<bool>,
    #[case] expected: Option<bool>,
) {
    let table = Memory::new();
    let lines: Vec<_> = changes
        .iter()
        .enumerate()
        .map(|(i, change)| add(&format!("f{i}.parquet"), serde_json::json!({}), *change))
        .chain([serde_json::json!({"txn": {"appId": "a", "version": 1}})])
        .collect();
    let file = table.commit(1, &lines);
    let read = LogFileActionReader::new(&table.root, ActionSelection::default())
        .read(&table.engine(), &file)
        .unwrap();
    assert_eq!(read.commit_facts[0].data_change, expected);
    assert_eq!(read.commit_facts[0].other, 1);
}

#[rstest]
#[case::add_without_modification_time(serde_json::json!({"add": {
    "path": "x", "partitionValues": {}, "size": 1, "dataChange": true}}))]
#[case::add_without_partition_values(serde_json::json!({"add": {
    "path": "x", "size": 1, "modificationTime": 1, "dataChange": true}}))]
#[case::add_without_data_change(serde_json::json!({"add": {
    "path": "x", "partitionValues": {}, "size": 1, "modificationTime": 1}}))]
#[case::remove_without_data_change(serde_json::json!({"remove": {"path": "x"}}))]
fn actions_missing_required_fields_are_refused(#[case] line: serde_json::Value) {
    let table = Memory::new();
    let file = table.commit(0, &[line]);
    let result = LogFileActionReader::new(&table.root, ActionSelection::default())
        .read(&table.engine(), &file)
        .and_then(|read| {
            read.batches
                .map(|b| b.map(|_| ()))
                .collect::<KernelResult<Vec<_>>>()
        });
    assert!(result.is_err());
}

#[test]
fn selected_domains_are_reported_per_version() {
    let table = Memory::new();
    let file = table.commit(
        2,
        &[
            serde_json::json!({"domainMetadata": {"domain": "d1", "configuration": "c", "removed": false}}),
            serde_json::json!({"domainMetadata": {"domain": "d2", "configuration": "c", "removed": true}}),
            serde_json::json!({"domainMetadata": {"domain": "other", "configuration": "c", "removed": false}}),
        ],
    );
    let selection = ActionSelection {
        file_actions: false,
        domains: vec!["d1".into(), "d2".into()],
        ..Default::default()
    };
    let read = LogFileActionReader::new(&table.root, selection)
        .read(&table.engine(), &file)
        .unwrap();
    let (_, facts, _) = collect(read);
    let domains: Vec<_> = facts
        .iter()
        .flat_map(|f| &f.domains)
        .map(|d| (d.domain().to_string(), d.is_removed()))
        .collect();
    assert_eq!(domains, [("d1".into(), false), ("d2".into(), true)]);
    assert!(facts.iter().all(|f| f.version == 2));
}

#[test]
fn file_paths_are_checked_with_the_engine() {
    let table = Memory::new();
    let file = table.commit(0, &[add("../escape.parquet", serde_json::json!({}), true)]);
    let seen = Arc::new(Mutex::new(vec![]));

    struct Refusing {
        inner: Arc<dyn crate::StorageHandler>,
        seen: Arc<Mutex<Vec<(String, Url)>>>,
    }
    impl crate::StorageHandler for Refusing {
        fn list_from(
            &self,
            path: &Url,
            end: Option<&Url>,
        ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
            self.inner.list_from(path, end)
        }
        fn read_files(
            &self,
            files: Vec<crate::FileSlice>,
        ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
            self.inner.read_files(files)
        }
        fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
            self.inner.copy_atomic(src, dest)
        }
        fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
            self.inner.put(path, data, overwrite)
        }
        fn head(&self, path: &Url) -> KernelResult<FileMeta> {
            self.inner.head(path)
        }
        fn check_reference(
            &self,
            kind: ReferenceKind,
            raw: &str,
            resolved: &Url,
        ) -> KernelResult<()> {
            assert_eq!(kind, ReferenceKind::DataFile);
            self.seen
                .lock()
                .unwrap()
                .push((raw.to_string(), resolved.clone()));
            Err(KernelError::generic("refused"))
        }
        fn delete(&self, path: &Url) -> KernelResult<()> {
            self.inner.delete(path)
        }
    }

    let inner = Arc::new(table.engine());
    let engine = crate::engine::DelegatingEngine::new(inner.clone()).with_storage_handler(
        Arc::new(Refusing {
            inner: inner.storage_handler(),
            seen: seen.clone(),
        }),
    );
    let result =
        LogFileActionReader::new(&table.root, ActionSelection::default()).read(&engine, &file);
    assert!(result.is_err());
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].0, "../escape.parquet");
    assert_eq!(seen[0].1.as_str(), "memory:///escape.parquet");
}

#[test]
fn missing_file_taken_by_name_is_reported_as_such() {
    let table = Memory::new();
    let url = table
        .root
        .log_root()
        .unwrap()
        .join("00000000000000000009.json")
        .unwrap();
    let file = LogFile::try_new(url, Some(5)).unwrap();
    let read = LogFileActionReader::new(&table.root, ActionSelection::default())
        .read(&table.engine(), &file);
    assert!(
        matches!(
            read.as_ref().err().map(KernelError::without_backtrace),
            Some(KernelError::LogFileNotFound {
                taken_by_name: false,
                ..
            })
        ),
        "{:?}",
        read.err()
    );
}

struct CheckpointProjection(Arc<dyn ParquetHandler>);

impl ParquetHandler for CheckpointProjection {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        for section in ["minValues", "maxValues"] {
            assert!(schema.contains_col(["add", STATS_PARSED, section, "x"]));
            assert!(!schema.contains_col(["add", STATS_PARSED, section, "v"]));
        }
        assert!(schema.contains_col(["add", STATS_PARSED, "numRecords"]));
        assert!(schema.contains_col(["add", STATS_PARSED, "nullCount", "x"]));
        self.0.read_parquet_files(files, schema, predicate)
    }

    fn read_parquet_footer(&self, _file: &FileMeta) -> KernelResult<ParquetFooter> {
        panic!("checkpoint projection must use the supplied schema");
    }

    fn write_parquet_file(
        &self,
        _location: Url,
        _data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize> {
        panic!("the action reader never writes");
    }
}

#[rstest]
#[case::structured_only(false)]
#[case::mixed_sidecar(true)]
fn reports_selected_tombstones_and_structured_checkpoint_stats(#[case] sidecar: bool) {
    // GIVEN: A checkpoint or sidecar with a live file, a tombstone, and typed stats.
    let dir = tempfile::tempdir().unwrap();
    let root = TableRoot::caller_validated(Url::from_directory_path(dir.path()).unwrap()).unwrap();
    let log_dir = root.log_root().unwrap().to_file_path().unwrap();
    std::fs::create_dir(&log_dir).unwrap();
    let name = if sidecar {
        std::fs::create_dir(log_dir.join("_sidecars")).unwrap();
        "_sidecars/a.parquet"
    } else {
        "00000000000000000002.checkpoint.parquet"
    };
    let stats = schema_ref! {
        nullable "numRecords": LONG,
        nullable "minValues": { nullable "x": LONG },
        nullable "maxValues": { nullable "x": LONG },
        nullable "nullCount": { nullable "x": LONG },
    };
    let add = StructType::new_unchecked(
        add_schema(sidecar)
            .fields()
            .cloned()
            .chain([StructField::nullable(STATS_PARSED, stats.as_ref().clone())]),
    );
    let stats_with_variant_bounds = schema_ref! {
        nullable "numRecords": LONG,
        nullable "minValues": {
            nullable "x": LONG,
            nullable "v": (DataType::unshredded_variant()),
        },
        nullable "maxValues": {
            nullable "x": LONG,
            nullable "v": (DataType::unshredded_variant()),
        },
        nullable "nullCount": { nullable "x": LONG },
    };
    let schema = Arc::new(StructType::new_unchecked([
        StructField::nullable(ADD_NAME, add),
        StructField::nullable(REMOVE_NAME, Remove::to_schema()),
    ]));
    let mut rows = String::from(
        r#"{"add":{"path":"live.parquet","partitionValues":{},"size":100,"modificationTime":1,"dataChange":false,"stats_parsed":{"numRecords":1,"minValues":{"x":12},"maxValues":{"x":12},"nullCount":{"x":0}}}}
{"remove":{"path":"old.parquet","deletionTimestamp":1,"dataChange":false}}
{"remove":{"path":"recent.parquet","deletionTimestamp":1797422400000,"dataChange":false}}
"#,
    );
    let raw_stats = r#"{"minValues":{"x":1,"v":"r?Mw50rBa4#JuK[0SsI2zV%j#"},"maxValues":{"x":12}}"#;
    if sidecar {
        let raw_add = serde_json::json!({"add": {
            "path": "raw.parquet", "partitionValues": {}, "size": 100, "modificationTime": 1,
            "dataChange": false, "stats": raw_stats,
            "stats_parsed": {"numRecords": 2, "minValues": {"x": 10}, "maxValues": {"x": 12}}
        }});
        rows.push_str(&raw_add.to_string());
    }
    let arrow_schema = schema.as_ref().try_into_arrow().unwrap();
    let batch = crate::arrow::json::ReaderBuilder::new(Arc::new(arrow_schema))
        .build(rows.as_bytes())
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(log_dir.join(name)).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    // WHEN: Reading that single file with both checkpoint projections enabled.
    let reader = LogFileActionReader::new(
        &root,
        ActionSelection {
            stats: true,
            ..Default::default()
        },
    )
    .with_checkpoint_stats_schema(stats_with_variant_bounds)
    .with_checkpoint_tombstones();
    let sync = Arc::new(SyncEngine::new());
    let parquet = Arc::new(CheckpointProjection(sync.parquet_handler()));
    let engine = CountingEngine::new(Arc::new(
        DelegatingEngine::new(sync).with_parquet_handler(parquet),
    ));
    let file = if sidecar {
        let size = std::fs::metadata(log_dir.join(name)).unwrap().len();
        LogFile::sidecar(root.log_root().unwrap().join(name).unwrap(), 2, Some(size)).unwrap()
    } else {
        local_file(&root, name)
    };
    let read = reader.read(&engine, &file).unwrap();

    // THEN: The decoder gets the typed bounds as JSON and the caller sees the tombstone.
    let (actions, _, _) = collect(read);
    assert_eq!(actions.len(), if sidecar { 4 } else { 3 });
    assert_eq!(actions[0].path, "live.parquet");
    let stats: serde_json::Value =
        serde_json::from_str(actions[0].stats.as_deref().unwrap()).unwrap();
    assert_eq!(stats["minValues"]["x"], 12);
    assert_eq!(stats["maxValues"]["x"], 12);
    assert!(stats["minValues"].get("v").is_none());
    assert_eq!(actions[1].kind, FileActionKind::Remove);
    assert_eq!(actions[1].path, "old.parquet");
    assert_eq!(actions[1].deletion_timestamp, Some(1));
    assert_eq!(actions[2].path, "recent.parquet");
    assert_eq!(actions[2].deletion_timestamp, Some(1797422400000));
    if sidecar {
        assert_eq!(actions[3].path, "raw.parquet");
        assert_eq!(actions[3].stats.as_deref(), Some(raw_stats));
    }
    assert_eq!(engine.parquet.op_count(), 1);
}
