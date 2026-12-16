#![cfg(feature = "internal-api")]

use delta_kernel::log_segment_files::{LogSegmentFiles, group_checkpoint_parts};

#[test]
fn default_log_segment_files_infers_the_owned_location() {
    let files = LogSegmentFiles::default();
    assert!(files.checkpoint_parts.is_empty());
}

#[test]
fn grouping_empty_checkpoint_parts_infers_the_owned_location() {
    let grouped = group_checkpoint_parts(Vec::new());
    assert!(grouped.is_empty());
}
