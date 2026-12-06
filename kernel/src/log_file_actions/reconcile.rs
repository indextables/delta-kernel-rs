//! Keyed reconciliation of file actions.
//!
//! The protocol's *Action Reconciliation* identifies a logical file by `(path,
//! deletionVector.uniqueId)`, keeps the newest reference to each, and forbids a logical file to
//! be both added and removed. These rules depend only on the actions of one path, so an engine
//! that groups the actions of many [`LogFileActionReader`] reads by path can reconcile each group
//! on its own with a [`FileActionReconciler`], holding one group at a time rather than every key.
//!
//! [`LogFileActionReader`]: super::LogFileActionReader

use std::collections::HashMap;

use url::Url;

use super::{FileActionKind, FileActionRef};
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::utils::require;
use crate::{KernelError, KernelResult, Version};

/// Partition values as a file action recorded them, in recorded order; `None` is an explicit null.
pub type PartitionTuple = Vec<(String, Option<String>)>;

/// An owned file action: a [`FileActionRef`] that outlives its batch.
#[derive(Debug, Clone, PartialEq)]
pub struct FileAction {
    /// Whether the action adds or removes the file.
    pub kind: FileActionKind,
    /// The version the action was read at.
    pub version: Version,
    /// The `path` as the log recorded it.
    pub path: String,
    /// The resolved location.
    pub location: Url,
    /// The deletion vector descriptor, if any.
    pub deletion_vector: Option<DeletionVectorDescriptor>,
    /// The file size, if recorded.
    pub size: Option<i64>,
    /// The modification time, if recorded.
    pub modification_time: Option<i64>,
    /// The `dataChange` flag.
    pub data_change: bool,
    /// The partition values, if recorded.
    pub partition_values: Option<PartitionTuple>,
    /// The raw `stats` text, if read.
    pub stats: Option<String>,
    /// The `clusteringProvider`, if recorded.
    pub clustering_provider: Option<String>,
}

impl FileAction {
    /// The deletion vector's unique id, or `None` without a deletion vector.
    pub fn dv_unique_id(&self) -> Option<String> {
        self.deletion_vector
            .as_ref()
            .map(DeletionVectorDescriptor::legacy_unique_id)
    }
}

impl From<FileActionRef<'_>> for FileAction {
    fn from(action: FileActionRef<'_>) -> Self {
        Self {
            kind: action.kind,
            version: action.version,
            path: action.path.to_string(),
            location: action.location.clone(),
            deletion_vector: action.deletion_vector,
            size: action.size,
            modification_time: action.modification_time,
            data_change: action.data_change,
            partition_values: action.partition_values.map(|values| {
                values
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.map(str::to_string)))
                    .collect()
            }),
            stats: action.stats.map(str::to_string),
            clustering_provider: action.clustering_provider.map(str::to_string),
        }
    }
}

/// A `remove` action's facts, as a path's change reports them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoveFacts {
    /// The version of the remove.
    pub version: Version,
    /// The removed logical file's deletion vector unique id.
    pub dv_unique_id: Option<String>,
    /// The `dataChange` flag.
    pub data_change: bool,
    /// The partition values, if the remove recorded them.
    pub partition_values: Option<PartitionTuple>,
    /// The size, if the remove recorded it.
    pub size: Option<i64>,
}

/// What happened to one path over the actions pushed to its reconciler.
#[derive(Debug, Clone, PartialEq)]
pub struct PathChange {
    /// The path's live `add` at the end, if any.
    pub winning_add: Option<FileAction>,
    /// Every `remove` of the path, in version order, with or without partition values.
    pub removes: Vec<RemoveFacts>,
    /// The partition values of the newest `remove` that recorded them.
    pub last_remove_keys: Option<PartitionTuple>,
    /// The partition values recorded by every action before the final `add` (or by every action
    /// when there is none), in version order; actions that recorded none contribute nothing.
    pub tuples_before_final_add: Vec<PartitionTuple>,
}

/// Reconciles the file actions of one path, pushed in any order.
#[derive(Debug, Clone)]
pub struct FileActionReconciler {
    path: String,
    actions: Vec<FileAction>,
}

impl FileActionReconciler {
    /// Creates a reconciler for `path`, as the log records it.
    pub fn new(path: &str) -> Self {
        Self {
            path: path.to_string(),
            actions: Vec::new(),
        }
    }

    /// Adds one action of this path.
    ///
    /// # Errors
    ///
    /// Returns an error if the action is for another path.
    pub fn push(&mut self, action: FileActionRef<'_>) -> KernelResult<()> {
        self.push_owned(action.into())
    }

    /// Adds one owned action of this path. See [`Self::push`].
    pub fn push_owned(&mut self, action: FileAction) -> KernelResult<()> {
        require!(
            action.path == self.path,
            KernelError::generic(format!(
                "file action for {} pushed to the reconciler of {}",
                action.path, self.path
            ))
        );
        self.actions.push(action);
        Ok(())
    }

    /// The path's live `add`, if the newest action of some logical file of the path is an add.
    ///
    /// # Errors
    ///
    /// Returns an error if a logical file is added and removed in one version, or if more than one
    /// logical file of the path is live.
    pub fn live(self) -> KernelResult<Option<FileAction>> {
        let path = self.path.clone();
        let winners = self.reconcile()?.winners;
        let mut live = winners
            .into_values()
            .filter(|action| action.kind == FileActionKind::Add);
        let first = live.next();
        require!(
            live.next().is_none(),
            KernelError::generic(format!("{path} has more than one live logical file"))
        );
        Ok(first)
    }

    /// The path's change over the pushed actions.
    ///
    /// # Errors
    ///
    /// As [`Self::live`].
    pub fn change(self) -> KernelResult<PathChange> {
        let path = self.path.clone();
        let Reconciled { ordered, winners } = self.reconcile()?;
        let mut live = winners
            .into_values()
            .filter(|action| action.kind == FileActionKind::Add);
        let winning_add = live.next();
        require!(
            live.next().is_none(),
            KernelError::generic(format!("{path} has more than one live logical file"))
        );
        let removes: Vec<RemoveFacts> = ordered
            .iter()
            .filter(|action| action.kind == FileActionKind::Remove)
            .map(|remove| RemoveFacts {
                version: remove.version,
                dv_unique_id: remove.dv_unique_id(),
                data_change: remove.data_change,
                partition_values: remove.partition_values.clone(),
                size: remove.size,
            })
            .collect();
        let last_remove_keys = removes
            .iter()
            .rev()
            .find_map(|remove| remove.partition_values.clone());
        let final_add = ordered.iter().rposition(|action| {
            action.kind == FileActionKind::Add && Some(action) == winning_add.as_ref()
        });
        let before = final_add.unwrap_or(ordered.len());
        let tuples_before_final_add = ordered[..before]
            .iter()
            .filter_map(|action| action.partition_values.clone())
            .collect();
        Ok(PathChange {
            winning_add,
            removes,
            last_remove_keys,
            tuples_before_final_add,
        })
    }

    /// Orders the actions by version and finds each logical file's newest action.
    fn reconcile(mut self) -> KernelResult<Reconciled> {
        // Within a version, adds sort after removes, so a version that removes one logical file
        // of the path and adds another reads as the replacement it is.
        self.actions
            .sort_by_key(|action| (action.version, action.kind == FileActionKind::Add));
        let mut winners: HashMap<Option<String>, FileAction> = HashMap::new();
        for action in &self.actions {
            let key = action.dv_unique_id();
            if let Some(previous) = winners.get(&key)
                && previous.version == action.version
                && previous.kind != action.kind
            {
                return Err(KernelError::generic(format!(
                    "logical file {} (deletion vector {:?}) is both added and removed in \
                     version {}",
                    self.path, key, action.version
                )));
            }
            winners.insert(key, action.clone());
        }
        Ok(Reconciled {
            ordered: self.actions,
            winners,
        })
    }
}

struct Reconciled {
    ordered: Vec<FileAction>,
    winners: HashMap<Option<String>, FileAction>,
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::actions::deletion_vector::DeletionVectorStorageType;

    fn action(kind: FileActionKind, version: Version, dv: Option<&str>) -> FileAction {
        FileAction {
            kind,
            version,
            path: "p.parquet".into(),
            location: Url::parse("memory:///t/p.parquet").unwrap(),
            deletion_vector: dv.map(|path| DeletionVectorDescriptor {
                storage_type: DeletionVectorStorageType::Inline,
                path_or_inline_dv: path.into(),
                offset: None,
                size_in_bytes: 1,
                cardinality: 1,
            }),
            size: Some(1),
            modification_time: Some(1),
            data_change: true,
            partition_values: None,
            stats: None,
            clustering_provider: None,
        }
    }

    fn keyed(mut action: FileAction, keys: &[(&str, Option<&str>)]) -> FileAction {
        action.partition_values = Some(
            keys.iter()
                .map(|(k, v)| (k.to_string(), v.map(str::to_string)))
                .collect(),
        );
        action
    }

    fn reconciler(actions: impl IntoIterator<Item = FileAction>) -> FileActionReconciler {
        let mut reconciler = FileActionReconciler::new("p.parquet");
        for action in actions {
            reconciler.push_owned(action).unwrap();
        }
        reconciler
    }

    use FileActionKind::{Add, Remove};

    #[rstest]
    #[case::added(vec![action(Add, 1, None)], Some(1))]
    #[case::removed_later(vec![action(Add, 1, None), action(Remove, 2, None)], None)]
    #[case::re_added(vec![action(Remove, 2, None), action(Add, 3, None), action(Add, 1, None)], Some(3))]
    #[case::dv_replacement(
        vec![action(Add, 1, None), action(Remove, 2, None), action(Add, 2, Some("a"))],
        Some(2)
    )]
    fn live_is_the_newest_reference(
        #[case] actions: Vec<FileAction>,
        #[case] expected_version: Option<Version>,
    ) {
        let live = reconciler(actions).live().unwrap();
        assert_eq!(live.map(|a| a.version), expected_version);
    }

    #[rstest]
    #[case::newest_version(5)]
    #[case::older_version(1)]
    fn add_and_remove_of_one_logical_file_in_one_version_fail_at_any_version(
        #[case] version: Version,
    ) {
        let actions = vec![
            action(Add, version, None),
            action(Remove, version, None),
            action(Add, 9, Some("later")),
            action(Remove, 9, None),
        ];
        let result = reconciler(actions).live();
        assert!(result.is_err());
    }

    #[test]
    fn two_live_logical_files_of_one_path_fail() {
        let result = reconciler([action(Add, 1, None), action(Add, 2, Some("a"))]).live();
        assert!(result.is_err());
    }

    #[test]
    fn push_refuses_another_path() {
        let mut other = action(Add, 1, None);
        other.path = "q.parquet".into();
        assert!(
            FileActionReconciler::new("p.parquet")
                .push_owned(other)
                .is_err()
        );
    }

    #[test]
    fn change_reports_removes_keys_and_tuples_before_the_final_add() {
        let actions = vec![
            keyed(action(Add, 1, None), &[("a", Some("1"))]),
            keyed(action(Remove, 2, None), &[("a", Some("1"))]),
            action(Remove, 3, Some("x")),
            keyed(action(Add, 4, Some("y")), &[("a", None)]),
        ];
        let change = reconciler(actions).change().unwrap();
        assert_eq!(change.winning_add.as_ref().map(|a| a.version), Some(4));
        assert_eq!(
            change.removes.iter().map(|r| r.version).collect::<Vec<_>>(),
            [2, 3]
        );
        assert_eq!(
            change.last_remove_keys,
            Some(vec![("a".to_string(), Some("1".to_string()))])
        );
        assert_eq!(change.tuples_before_final_add.len(), 2);
    }

    #[test]
    fn change_without_a_final_add_keeps_every_tuple() {
        let actions = vec![
            keyed(action(Add, 1, None), &[("a", Some("1"))]),
            keyed(action(Remove, 2, None), &[("a", Some("2"))]),
        ];
        let change = reconciler(actions).change().unwrap();
        assert_eq!(change.winning_add, None);
        assert_eq!(change.tuples_before_final_add.len(), 2);
    }
}
