use delta_kernel::{
    LogFile, LogFileNameKind, classic_checkpoint_file_name, classify_log_file_name,
    published_commit_file_name, published_commit_file_path,
};
use rstest::rstest;
use url::Url;

#[rstest]
#[case::commit("00000000000000000005.json", 5, LogFileNameKind::Commit)]
#[case::crc("00000000000000000005.crc", 5, LogFileNameKind::Checksum)]
#[case::classic(
    "00000000000000000005.checkpoint.parquet",
    5,
    LogFileNameKind::Checkpoint
)]
#[case::multipart(
    "00000000000000000005.checkpoint.0000000002.0000000003.parquet",
    5,
    LogFileNameKind::Checkpoint
)]
#[case::v2(
    "00000000000000000005.checkpoint.3a0d65cd-4a56-49a8-937b-95f9e3ee90e5.json",
    5,
    LogFileNameKind::Checkpoint
)]
#[case::compacted(
    "00000000000000000005.00000000000000000009.compacted.json",
    5,
    LogFileNameKind::Compaction { end_version: 9 }
)]
fn classify_published_log_names(
    #[case] name: &str,
    #[case] version: u64,
    #[case] kind: LogFileNameKind,
) {
    assert_eq!(classify_log_file_name(name), Some((version, kind)));
}

#[rstest]
#[case("_last_checkpoint")]
#[case("_sidecars/00000000000000000005.checkpoint.parquet")]
#[case("00000000000000000005.3a0d65cd-4a56-49a8-937b-95f9e3ee90e5.json")]
#[case("00000000000000000005.checkpoint.0000000000.0000000003.parquet")]
#[case("00000000000000000005.00000000000000000009.compacted.parquet")]
#[case("00000000000000000005.0000000000000000009.compacted.json")]
#[case("00000000000000000005.+8446744073709551616.compacted.json")]
#[case("00000000000000000005.checkpoint.3a0d65cd-4a56-49a8-937b-95f9e3ee90e5/.json")]
fn ignore_names_outside_the_log_file_grammar(#[case] name: &str) {
    assert_eq!(classify_log_file_name(name), None);
}

#[test]
fn an_overflowing_compaction_end_supplies_only_first_version_evidence() {
    let name = "00000000000000000005.18446744073709551616.compacted.json";
    let (first, kind) = classify_log_file_name(name).expect("compaction-shaped name");
    assert_eq!(first, 5);
    assert!(!matches!(kind, LogFileNameKind::Compaction { .. }));

    let root = Url::parse("memory:///table/_delta_log/").unwrap();
    assert!(LogFile::try_new(root.join(name).unwrap(), None).is_err());
}

#[test]
fn compaction_names_do_not_create_replayable_log_files() {
    let url = Url::parse(
        "memory:///table/_delta_log/00000000000000000005.00000000000000000009.compacted.json",
    )
    .unwrap();
    assert!(LogFile::try_new(url, None).is_err());
}

#[rstest]
#[case(0, "00000000000000000000")]
#[case(u64::MAX, "18446744073709551615")]
fn format_classic_checkpoint_and_published_commit_names(#[case] version: u64, #[case] stem: &str) {
    assert_eq!(
        classic_checkpoint_file_name(version),
        format!("{stem}.checkpoint.parquet")
    );
    assert_eq!(published_commit_file_name(version), format!("{stem}.json"));
    assert_eq!(
        published_commit_file_path(version),
        format!("_delta_log/{stem}.json")
    );
}
