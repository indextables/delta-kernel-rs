//! Tests for snapshot hints built from discovered [`LogFileSet`]s.

use std::sync::Arc;

use bytes::Bytes;
use url::Url;

use crate::engine::sync::SyncEngine;
use crate::engine::{DelegatingEngine, PanicEngine};
use crate::snapshot::{SnapshotHint, SnapshotHintFreshness};
use crate::unit_test_utils::resolve_test_table_path;
use crate::{
    FileMeta, FileSlice, KernelError, KernelResult, KernelResultIterator, LogFile, LogFileSet,
    Snapshot, StorageHandler, TableRoot,
};

/// A storage handler that fails the test on any I/O.
struct NoIo;

#[allow(clippy::panic)]
impl StorageHandler for NoIo {
    fn list_from(
        &self,
        path: &Url,
        _end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        panic!("listed {path}")
    }
    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        panic!("read {files:?}")
    }
    fn copy_atomic(&self, _src: &Url, _dest: &Url) -> KernelResult<()> {
        panic!("copy")
    }
    fn put(&self, path: &Url, _data: Bytes, _overwrite: bool) -> KernelResult<()> {
        panic!("put {path}")
    }
    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        panic!("head {path}")
    }
    fn delete(&self, path: &Url) -> KernelResult<()> {
        panic!("delete {path}")
    }
}

fn no_io_engine() -> DelegatingEngine {
    DelegatingEngine::new(Arc::new(PanicEngine)).with_storage_handler(Arc::new(NoIo))
}

/// The table root and the log files a snapshot of `table_name` was built from.
fn discovered(
    table_name: &str,
) -> (
    TableRoot,
    LogFileSet,
    Arc<Snapshot>,
    Option<tempfile::TempDir>,
) {
    let (path, tempdir) = resolve_test_table_path(table_name).unwrap();
    let root = TableRoot::caller_validated(Url::from_directory_path(path).unwrap()).unwrap();
    let snapshot = Snapshot::builder_for_root(root.clone())
        .build(&SyncEngine::new())
        .unwrap();
    let segment = snapshot.log_segment();
    let to_log_file =
        |path: &crate::path::ParsedLogPath| LogFile::from_file_meta(path.location.clone()).unwrap();
    let files = LogFileSet::try_new(
        segment
            .listed
            .checkpoint_parts
            .iter()
            .map(to_log_file)
            .collect(),
        segment
            .listed
            .ascending_commit_files
            .iter()
            .map(to_log_file)
            .collect(),
    )
    .unwrap();
    (root, files, snapshot, tempdir)
}

#[rstest::rstest]
#[case::commits_only("table-with-dv-small")]
#[case::checkpoint("with_checkpoint_no_last_checkpoint")]
fn hint_from_log_files_builds_without_io(#[case] table_name: &str) {
    let (root, files, loaded, _tempdir) = discovered(table_name);
    let hint = SnapshotHint::try_from_log_files(
        &root,
        &files,
        loaded.table_configuration().protocol().clone(),
        loaded.table_configuration().metadata().clone(),
        SnapshotHintFreshness::Latest,
    )
    .unwrap();
    assert_eq!(hint.version(), loaded.version());

    let hinted = Snapshot::builder_for_root(root)
        .with_snapshot_hint(hint)
        .build(&no_io_engine())
        .unwrap();
    assert_eq!(hinted.version(), loaded.version());
    assert_eq!(hinted.schema(), loaded.schema());
    assert_eq!(
        hinted.log_segment().checkpoint_version,
        loaded.log_segment().checkpoint_version
    );
    assert!(hinted.is_built_as_latest());
}

#[test]
fn hint_round_trips_through_a_snapshot() {
    let (root, _, loaded, _tempdir) = discovered("with_checkpoint_no_last_checkpoint");
    let hinted = Snapshot::builder_for_root(root)
        .with_snapshot_hint(loaded.to_snapshot_hint().unwrap())
        .build(&no_io_engine())
        .unwrap();
    assert_eq!(hinted.version(), loaded.version());
}

#[test]
fn hint_from_log_files_needs_known_sizes() {
    let (root, files, loaded, _tempdir) = discovered("table-with-dv-small");
    let unsized_commits = files
        .commits()
        .iter()
        .map(|c| LogFile::try_new(c.location().clone(), None).unwrap())
        .collect();
    let files = LogFileSet::try_new(vec![], unsized_commits).unwrap();
    let result = SnapshotHint::try_from_log_files(
        &root,
        &files,
        loaded.table_configuration().protocol().clone(),
        loaded.table_configuration().metadata().clone(),
        SnapshotHintFreshness::Unverified,
    );
    assert!(
        matches!(result, Err(KernelError::Unsupported(_))),
        "{result:?}"
    );
}

#[test]
fn hinted_build_refuses_what_a_snapshot_load_refuses() {
    let (root, files, loaded, _tempdir) = discovered("table-with-dv-small");
    let protocol: crate::actions::Protocol = serde_json::from_value(serde_json::json!({
        "minReaderVersion": 3,
        "minWriterVersion": 7,
        "readerFeatures": ["someFutureFeature"],
        "writerFeatures": ["someFutureFeature"],
    }))
    .unwrap();
    let hint = SnapshotHint::try_from_log_files(
        &root,
        &files,
        protocol,
        loaded.table_configuration().metadata().clone(),
        SnapshotHintFreshness::Unverified,
    )
    .unwrap();
    let result = Snapshot::builder_for_root(root)
        .with_snapshot_hint(hint)
        .build(&no_io_engine());
    assert!(result.is_err());
}

#[test]
fn hint_from_log_files_refuses_files_of_another_table() {
    let (_, files, loaded, _tempdir) = discovered("table-with-dv-small");
    let other = TableRoot::caller_validated(Url::parse("memory:///other/").unwrap()).unwrap();
    let result = SnapshotHint::try_from_log_files(
        &other,
        &files,
        loaded.table_configuration().protocol().clone(),
        loaded.table_configuration().metadata().clone(),
        SnapshotHintFreshness::Unverified,
    );
    assert!(
        matches!(result, Err(KernelError::SnapshotHint(_))),
        "{result:?}"
    );
}
