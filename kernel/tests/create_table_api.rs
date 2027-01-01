//! The creation of a table through the public entry of the `create-table` feature.

use std::sync::Arc;

use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::sync::SyncEngine;
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::transaction::create_table::{create_table, create_table_for_root};
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::{Snapshot, TableRoot};
use url::Url;

#[test]
fn a_partitioned_table_with_properties_is_created_once() {
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path().canonicalize().unwrap()).unwrap();
    let engine = SyncEngine::new();
    let schema = Arc::new(
        StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("day", DataType::STRING),
        ])
        .unwrap(),
    );
    let build = || {
        create_table(url.as_str(), schema.clone(), "test/1.0", false)
            .with_table_properties([("app.owner", "me")])
            .with_data_layout(DataLayout::partitioned(["day"]))
            .build(&engine, Box::new(FileSystemCommitter::new()))
    };
    assert!(build().unwrap().commit(&engine).unwrap().is_committed());

    let snapshot = Snapshot::builder_for(url.as_str()).build(&engine).unwrap();
    assert_eq!(snapshot.version(), 0);
    let metadata = snapshot.table_configuration().metadata();
    assert_eq!(metadata.partition_columns(), ["day"]);
    assert_eq!(
        metadata
            .configuration()
            .get("app.owner")
            .map(String::as_str),
        Some("me")
    );

    assert!(build().is_err(), "the table exists");
}

#[test]
fn a_table_is_created_at_a_validated_root_whose_directory_does_not_exist() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("new").join("table");
    let root = TableRoot::caller_validated(Url::from_directory_path(&path).unwrap()).unwrap();
    let schema =
        Arc::new(StructType::try_new([StructField::nullable("id", DataType::LONG)]).unwrap());
    let engine = SyncEngine::new();
    create_table_for_root(root, schema, "test/1.0", false)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap()
        .commit(&engine)
        .unwrap();
    assert!(path.join("_delta_log/00000000000000000000.json").exists());
}
