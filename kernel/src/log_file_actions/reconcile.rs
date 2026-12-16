//! Keyed reconciliation of file actions and the fold of a log's protocol, metadata and domains.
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

use super::{FileActionKind, FileActionRef, VersionFacts};
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{DomainMetadata, Metadata, Protocol};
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

pub(super) fn reconciliation_path<'a>(path: &'a str, location: &'a Url) -> &'a str {
    let has_scheme = path
        .split_once(':')
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case(location.scheme()));
    if path.starts_with('/') || has_scheme {
        location.as_str()
    } else {
        path
    }
}

impl FileAction {
    /// The grouping path for [`FileActionReconciler::for_snapshot`].
    pub fn reconciliation_path(&self) -> &str {
        reconciliation_path(&self.path, &self.location)
    }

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
    snapshot_paths: bool,
    dv_normalization_root: Option<Url>,
}

impl FileActionReconciler {
    /// Creates a reconciler for `path`, as the log records it.
    pub fn new(path: &str) -> Self {
        Self {
            path: path.to_string(),
            actions: Vec::new(),
            snapshot_paths: false,
            dv_normalization_root: None,
        }
    }

    /// Creates a reconciler for a [`FileAction::reconciliation_path`]. Relative paths remain
    /// relative, while absolute paths use their engine-checked location. To match a Spark reader
    /// that qualifies bare absolute paths through Hadoop's default filesystem, resolve those
    /// paths against the same filesystem.
    ///
    /// Pass a table root ending in `/` for tables using normalized deletion vector object
    /// identity, such as adaptive metadata tables. Pass `None` for classic descriptor identity.
    pub fn for_snapshot(path: &str, dv_normalization_root: Option<Url>) -> Self {
        Self {
            snapshot_paths: true,
            dv_normalization_root,
            ..Self::new(path)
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
        let path = if self.snapshot_paths {
            action.reconciliation_path()
        } else {
            &action.path
        };
        require!(
            path == self.path,
            KernelError::generic(format!(
                "file action for {} pushed to the reconciler of {}",
                action.path, self.path
            ))
        );
        self.actions.push(action);
        Ok(())
    }

    /// The path's live `add`, if the newest action of some logical file of the path is an add.
    /// A reconciler created with [`Self::for_snapshot`] clears the returned add's `dataChange`.
    ///
    /// # Errors
    ///
    /// Returns an error if a logical file is added and removed in one version, or if more than one
    /// logical file of the path is live.
    pub fn live(self) -> KernelResult<Option<FileAction>> {
        let path = self.path.clone();
        let snapshot_paths = self.snapshot_paths;
        let winners = self.reconcile()?.winners;
        let mut live = winners
            .into_values()
            .filter(|action| action.kind == FileActionKind::Add);
        let mut first = live.next();
        require!(
            live.next().is_none(),
            KernelError::generic(format!("{path} has more than one live logical file"))
        );
        if snapshot_paths && let Some(add) = &mut first {
            add.data_change = false;
        }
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
            let key = match (&self.dv_normalization_root, &action.deletion_vector) {
                (Some(root), Some(dv)) => {
                    Some(DeletionVectorDescriptor::normalized_unique_id_from_parts(
                        dv.storage_type,
                        &dv.path_or_inline_dv,
                        dv.offset,
                        root,
                    )?)
                }
                _ => action.dv_unique_id(),
            };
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

/// The newest `protocol`, `metaData` and domain metadata of a set of log files, folded from
/// [`VersionFacts`] in any order.
#[derive(Debug, Clone, Default)]
pub struct LogStateFold {
    protocol: Option<(Version, Protocol)>,
    metadata: Option<(Version, Metadata)>,
    domains: HashMap<String, (Version, DomainMetadata)>,
}

impl LogStateFold {
    /// Creates an empty fold.
    pub fn new() -> Self {
        Self::default()
    }

    /// Folds one version's facts in.
    ///
    /// # Errors
    ///
    /// Returns an error if the fold already holds a different `protocol`, `metaData`, or
    /// domain's metadata at the same version.
    pub fn push(&mut self, facts: &VersionFacts) -> KernelResult<()> {
        let version = facts.version;
        if let Some(protocol) = &facts.protocol {
            newest(&mut self.protocol, version, protocol, "protocol")?;
        }
        if let Some(metadata) = &facts.metadata {
            newest(&mut self.metadata, version, metadata, "metaData")?;
        }
        for domain in &facts.domains {
            let mut slot = self.domains.remove(domain.domain());
            newest(&mut slot, version, domain, "domainMetadata")?;
            if let Some(slot) = slot {
                self.domains.insert(domain.domain().to_string(), slot);
            }
        }
        Ok(())
    }

    /// Folds another fold in, as if its facts had been pushed here.
    ///
    /// # Errors
    ///
    /// As [`Self::push`].
    pub fn merge(&mut self, other: LogStateFold) -> KernelResult<()> {
        if let Some((version, protocol)) = other.protocol {
            newest(&mut self.protocol, version, &protocol, "protocol")?;
        }
        if let Some((version, metadata)) = other.metadata {
            newest(&mut self.metadata, version, &metadata, "metaData")?;
        }
        for (name, (version, domain)) in other.domains {
            let mut slot = self.domains.remove(&name);
            newest(&mut slot, version, &domain, "domainMetadata")?;
            if let Some(slot) = slot {
                self.domains.insert(name, slot);
            }
        }
        Ok(())
    }

    /// The newest `protocol` and its version.
    pub fn protocol(&self) -> Option<(Version, &Protocol)> {
        self.protocol.as_ref().map(|(v, p)| (*v, p))
    }

    /// The newest `metaData` and its version.
    pub fn metadata(&self) -> Option<(Version, &Metadata)> {
        self.metadata.as_ref().map(|(v, m)| (*v, m))
    }

    /// The newest metadata of each domain that is not removed.
    pub fn domains(&self) -> impl Iterator<Item = &DomainMetadata> {
        self.domains
            .values()
            .map(|(_, domain)| domain)
            .filter(|domain| !domain.is_removed())
    }
}

/// Keeps the newer of `slot` and `(version, value)`, failing on a different value at one version.
fn newest<T: Clone + PartialEq>(
    slot: &mut Option<(Version, T)>,
    version: Version,
    value: &T,
    name: &str,
) -> KernelResult<()> {
    match slot {
        Some((held, held_value)) if *held == version => {
            require!(
                held_value == value,
                KernelError::generic(format!("conflicting {name} actions in version {version}"))
            );
        }
        Some((held, _)) if *held > version => {}
        _ => *slot = Some((version, value.clone())),
    }
    Ok(())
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

    #[test]
    fn canonical_absolute_paths_reconcile_and_snapshot_adds_clear_data_change() {
        let location = Url::parse("file:/warehouse/part.parquet").unwrap();
        let mut add = action(FileActionKind::Add, 0, None);
        add.path = "/warehouse/part.parquet".into();
        add.location = location.clone();
        let mut remove = action(FileActionKind::Remove, 1, None);
        remove.path = "file:/warehouse/part.parquet".into();
        remove.location = location;

        assert_eq!(add.reconciliation_path(), remove.reconciliation_path());
        let mut reducer = FileActionReconciler::for_snapshot(add.reconciliation_path(), None);
        reducer.push_owned(add.clone()).unwrap();
        assert!(!reducer.clone().live().unwrap().unwrap().data_change);
        assert!(
            reducer
                .clone()
                .change()
                .unwrap()
                .winning_add
                .unwrap()
                .data_change
        );
        let mut legacy = FileActionReconciler::new(&add.path);
        legacy.push_owned(add).unwrap();
        assert!(legacy.live().unwrap().unwrap().data_change);
        let conflicting = FileAction {
            version: 0,
            ..remove.clone()
        };
        let mut conflict_reducer = reducer.clone();
        conflict_reducer.push_owned(conflicting).unwrap();
        assert!(
            conflict_reducer
                .live()
                .unwrap_err()
                .to_string()
                .contains("both added and removed")
        );
        reducer.push_owned(remove).unwrap();
        assert!(reducer.live().unwrap().is_none());
    }

    #[test]
    fn relative_and_absolute_paths_stay_distinct_with_the_same_location() {
        fn borrowed(action: &FileAction) -> FileActionRef<'_> {
            FileActionRef {
                kind: action.kind,
                version: action.version,
                path: &action.path,
                location: &action.location,
                deletion_vector: None,
                size: action.size,
                modification_time: action.modification_time,
                data_change: action.data_change,
                partition_values: None,
                stats: None,
                clustering_provider: None,
            }
        }

        let add = action(FileActionKind::Add, 0, None);
        let mut remove = action(FileActionKind::Remove, 1, None);
        remove.path = add.location.as_str().into();
        let borrowed_add = borrowed(&add);
        let borrowed_remove = borrowed(&remove);
        assert_eq!(
            borrowed_add.reconciliation_path(),
            add.reconciliation_path()
        );
        assert_eq!(
            borrowed_remove.reconciliation_path(),
            remove.reconciliation_path()
        );
        assert_ne!(
            borrowed_add.reconciliation_path(),
            borrowed_remove.reconciliation_path()
        );

        let mut reducer = FileActionReconciler::for_snapshot(add.reconciliation_path(), None);
        reducer.push(borrowed_add).unwrap();
        assert!(reducer.push(borrowed_remove).is_err());
        assert!(reducer.push_owned(remove).is_err());
        assert!(reducer.live().unwrap().is_some());
    }

    #[test]
    fn normalized_dv_keys_reconcile_relative_and_absolute_descriptors() {
        let root = Url::parse("file:/warehouse/table/").unwrap();
        let mut add = action(FileActionKind::Add, 0, None);
        add.deletion_vector = Some(DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedRelative,
            path_or_inline_dv: "00000000000000000000".into(),
            offset: Some(1),
            size_in_bytes: 34,
            cardinality: 1,
        });
        let mut remove = action(FileActionKind::Remove, 1, None);
        remove.deletion_vector = Some(DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedAbsolute,
            path_or_inline_dv:
                "file:/warehouse/table/deletion_vector_00000000-0000-0000-0000-000000000000.bin"
                    .into(),
            ..add.deletion_vector.clone().unwrap()
        });

        let mut reducer = FileActionReconciler::for_snapshot(add.reconciliation_path(), Some(root));
        reducer.push_owned(add.clone()).unwrap();
        let mut different_offset = remove.clone();
        different_offset.deletion_vector.as_mut().unwrap().offset = Some(43);
        let mut distinct = reducer.clone();
        distinct.push_owned(different_offset).unwrap();
        assert!(distinct.live().unwrap().is_some());
        reducer.push_owned(remove.clone()).unwrap();
        assert!(reducer.live().unwrap().is_none());
        assert!(reconciler([add, remove]).live().unwrap().is_some());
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

    fn facts(
        version: Version,
        protocol: Option<i32>,
        domain: Option<(&str, bool)>,
    ) -> VersionFacts {
        VersionFacts {
            version,
            protocol: protocol.map(|v| Protocol::try_new_legacy(v, 2).unwrap()),
            metadata: None,
            domains: domain
                .map(|(name, removed)| {
                    let config = format!("{version}");
                    if removed {
                        DomainMetadata::remove(name.into(), config)
                    } else {
                        DomainMetadata::new(name.into(), config)
                    }
                })
                .into_iter()
                .collect(),
        }
    }

    #[test]
    fn fold_keeps_the_newest_in_any_order() {
        let mut first = LogStateFold::new();
        first.push(&facts(5, Some(2), Some(("d", false)))).unwrap();
        first.push(&facts(1, Some(1), Some(("e", false)))).unwrap();
        let mut second = LogStateFold::new();
        second.push(&facts(3, Some(1), Some(("d", true)))).unwrap();
        second.push(&facts(7, None, Some(("e", true)))).unwrap();
        first.merge(second).unwrap();

        assert_eq!(
            first.protocol().map(|(v, p)| (v, p.min_reader_version())),
            Some((5, 2))
        );
        let live: Vec<_> = first.domains().map(|d| d.domain().to_string()).collect();
        assert_eq!(live, ["d"], "e's newest action is a removal");
    }

    #[test]
    fn fold_refuses_conflicting_actions_in_one_version() {
        let mut fold = LogStateFold::new();
        fold.push(&facts(5, Some(2), None)).unwrap();
        fold.push(&facts(5, Some(2), None)).unwrap();
        assert!(fold.push(&facts(5, Some(1), None)).is_err());
    }
}
