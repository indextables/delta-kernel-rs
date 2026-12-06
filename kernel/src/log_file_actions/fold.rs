//! The fold of a log's newest `protocol`, `metaData` and domain metadata.

use std::collections::HashMap;

use super::VersionFacts;
use crate::actions::{DomainMetadata, Metadata, Protocol};
use crate::utils::require;
use crate::{KernelError, KernelResult, Version};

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
    use super::*;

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
