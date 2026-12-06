//! Tests that kernel passes references from table content to
//! [`StorageHandler::check_reference`] before opening them.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use itertools::Itertools;
use rstest::rstest;
use url::Url;

use crate::engine::DelegatingEngine;
use crate::engine::sync::SyncEngine;
use crate::unit_test_utils::resolve_test_table_path;
use crate::{
    Engine, FileMeta, FileSlice, KernelError, KernelResult, KernelResultIterator, ReferenceKind,
    Snapshot, StorageHandler,
};

type Recorded = Arc<Mutex<Vec<(ReferenceKind, String, Url)>>>;

/// A storage handler that records every reference check and refuses those of `refuse`.
struct CheckingStorage {
    inner: Arc<dyn StorageHandler>,
    recorded: Recorded,
    refuse: Option<ReferenceKind>,
}

impl StorageHandler for CheckingStorage {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.inner.list_from(path, end)
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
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

    fn check_reference(&self, kind: ReferenceKind, raw: &str, resolved: &Url) -> KernelResult<()> {
        self.recorded
            .lock()
            .unwrap()
            .push((kind, raw.to_string(), resolved.clone()));
        if Some(kind) == self.refuse {
            return Err(KernelError::generic(format!("refused {kind:?} {raw}")));
        }
        Ok(())
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.inner.delete(path)
    }
}

/// An engine whose storage handler records every reference check and refuses those of `refuse`.
fn checking_engine(refuse: Option<ReferenceKind>) -> (Arc<dyn Engine>, Recorded) {
    let recorded = Recorded::default();
    let inner = Arc::new(SyncEngine::new());
    let storage = CheckingStorage {
        inner: inner.storage_handler(),
        recorded: recorded.clone(),
        refuse,
    };
    let engine = DelegatingEngine::new(inner).with_storage_handler(Arc::new(storage));
    (Arc::new(engine), recorded)
}

fn table_root(table_name: &str) -> (Url, Option<tempfile::TempDir>) {
    let (path, tempdir) = resolve_test_table_path(table_name).unwrap();
    (Url::from_directory_path(path).unwrap(), tempdir)
}

fn scan_all(engine: Arc<dyn Engine>, root: &Url) -> crate::Result<usize> {
    let snapshot = Snapshot::builder_for(root.as_str()).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    let mut rows = 0;
    for data in scan.execute(engine)? {
        rows += data?.len();
    }
    Ok(rows)
}

fn scan_metadata_all(engine: Arc<dyn Engine>, root: &Url) -> crate::Result<()> {
    let snapshot = Snapshot::builder_for(root.as_str()).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    for metadata in scan.scan_metadata(engine.as_ref())? {
        metadata?;
    }
    Ok(())
}

#[test]
fn scan_checks_data_file_and_deletion_vector_references() {
    let (root, _tempdir) = table_root("table-with-dv-small");
    let (engine, recorded) = checking_engine(None);
    scan_all(engine, &root).unwrap();

    let recorded = recorded.lock().unwrap();
    let data_files = recorded
        .iter()
        .filter(|(kind, ..)| *kind == ReferenceKind::DataFile)
        .collect_vec();
    assert!(!data_files.is_empty());
    for (_, raw, resolved) in &data_files {
        assert!(
            !raw.contains("://"),
            "raw path is as the log recorded it: {raw}"
        );
        assert_eq!(resolved, &root.join(raw).unwrap());
    }
    let dvs = recorded
        .iter()
        .filter(|(kind, ..)| *kind == ReferenceKind::DeletionVectorRelative)
        .collect_vec();
    assert_eq!(dvs.len(), 1);
    let (_, raw, resolved) = dvs[0];
    assert!(resolved.as_str().starts_with(root.as_str()));
    assert!(resolved.path().ends_with(".bin"), "{resolved}");
    assert!(
        !raw.ends_with(".bin"),
        "the raw text is the encoded descriptor path: {raw}"
    );
}

#[rstest]
#[case::data_file(ReferenceKind::DataFile)]
#[case::deletion_vector(ReferenceKind::DeletionVectorRelative)]
fn refused_reference_fails_the_scan(#[case] refuse: ReferenceKind) {
    let (root, _tempdir) = table_root("table-with-dv-small");
    let (engine, _) = checking_engine(Some(refuse));
    let error = scan_all(engine, &root).unwrap_err();
    assert!(
        error.to_string().contains(&format!("refused {refuse:?}")),
        "{error}"
    );
}

#[rstest]
#[case::parquet("v2-checkpoints-parquet-with-sidecars")]
#[case::json("v2-checkpoints-json-with-sidecars")]
fn scan_metadata_checks_sidecar_references(#[case] table_name: &str) {
    let (root, _tempdir) = table_root(table_name);
    let (engine, recorded) = checking_engine(None);
    scan_metadata_all(engine, &root).unwrap();

    let sidecars_dir = root.join("_delta_log/_sidecars/").unwrap();
    let recorded = recorded.lock().unwrap();
    let sidecars = recorded
        .iter()
        .filter(|(kind, ..)| *kind == ReferenceKind::Sidecar)
        .collect_vec();
    assert!(!sidecars.is_empty());
    for (_, raw, resolved) in sidecars {
        assert_eq!(resolved, &sidecars_dir.join(raw).unwrap());
    }

    let (engine, _) = checking_engine(Some(ReferenceKind::Sidecar));
    let error = scan_metadata_all(engine, &root).unwrap_err();
    assert!(error.to_string().contains("refused Sidecar"), "{error}");
}
