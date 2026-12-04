//! The store's part of the control group: namespace records, node budgets and the
//! reservations replicas hold against them. Replicated, so every change is a control-group
//! entry, applied only if its preconditions still hold.

use std::collections::{BTreeMap, BTreeSet};

use quorumfs_control::{ApplyContext, ControlEntry, ControlExtension, ExtId};
use quorumfs_membership::ProcessId;
use quorumfs_raft::{ApplyError, RaftNodeId};
use serde::{Deserialize, Serialize};

use crate::config::{NamespaceKind, NamespaceSpec};

const SNAPSHOT_FORMAT: u16 = 1;

/// A namespace, as created.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespaceRecord {
    /// Unique for the cluster's lifetime: a namespace deleted and created again gets a new
    /// id, so its Raft group is a new one.
    pub id: u64,
    /// Which API it belongs to.
    pub kind: NamespaceKind,
    /// Its settings.
    pub spec: NamespaceSpec,
    /// Bumped by forced recovery: part of the Raft group's id.
    pub epoch: u64,
    /// The replicas: each voter's Raft node id in the namespace's group, and its process.
    pub voters: BTreeMap<RaftNodeId, ProcessId>,
    /// Bumped by every change to the record.
    pub version: u64,
}

impl NamespaceRecord {
    /// The Raft node id of `process`'s replica, if it holds one.
    pub fn replica_of(&self, process: &ProcessId) -> Option<RaftNodeId> {
        self.voters
            .iter()
            .find(|(_, p)| *p == process)
            .map(|(id, _)| *id)
    }

    /// Whether `process` holds a replica.
    pub fn is_voter(&self, process: &ProcessId) -> bool {
        self.voters.values().any(|p| p == process)
    }
}

/// The store's whole replicated state. Nodes that aren't control voters fetch a copy from
/// the control leader.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreTable {
    /// Bumped by every applied entry, so a node can tell whether its copy is current.
    pub generation: u64,
    /// Each node's store budget, in bytes.
    pub budgets: BTreeMap<ProcessId, u64>,
    /// The namespaces, by name.
    pub namespaces: BTreeMap<String, NamespaceRecord>,
    /// The next replica id's counter.
    pub next_replica: u64,
}

impl StoreTable {
    /// The namespace with id `id`.
    pub fn namespace_by_id(&self, id: u64) -> Option<(&str, &NamespaceRecord)> {
        self.namespaces
            .iter()
            .find(|(_, r)| r.id == id)
            .map(|(n, r)| (n.as_str(), r))
    }

    /// The namespaces `process` holds a replica of.
    pub fn hosted_by<'a>(
        &'a self,
        process: &'a ProcessId,
    ) -> impl Iterator<Item = &'a NamespaceRecord> + 'a {
        self.namespaces.values().filter(|r| r.is_voter(process))
    }

    /// Bytes reserved on `process`: each replica's data and log, plus headroom for one
    /// snapshot install of the largest namespace it holds.
    pub fn reserved(&self, process: &ProcessId) -> u64 {
        let replicas: u64 = self.hosted_by(process).map(|r| r.spec.reservation()).sum();
        let headroom = self
            .hosted_by(process)
            .map(|r| r.spec.max_bytes)
            .max()
            .unwrap_or(0);
        replicas + headroom
    }

    /// Whether `process` has a budget that can also hold a replica of `spec`.
    pub fn fits(&self, process: &ProcessId, spec: &NamespaceSpec) -> bool {
        let Some(budget) = self.budgets.get(process) else {
            return false;
        };
        let replicas: u64 = self.hosted_by(process).map(|r| r.spec.reservation()).sum();
        let headroom = self
            .hosted_by(process)
            .map(|r| r.spec.max_bytes)
            .chain([spec.max_bytes])
            .max()
            .unwrap_or(0);
        replicas
            .saturating_add(spec.reservation())
            .saturating_add(headroom)
            <= *budget
    }
}

/// A change to the store state: the payload of a [`ControlEntry::Ext`] for
/// [`ExtId::STORE`]. Variants are append-only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreEntry {
    /// Record `process`'s store budget.
    Budget {
        /// The process.
        process: ProcessId,
        /// Its budget, in bytes.
        bytes: u64,
    },
    /// Forget a process that has exited and holds no replica.
    Forget {
        /// The process.
        process: ProcessId,
    },
    /// Create namespace `name` with replicas on `placement`, reserving their memory; or
    /// open it if it exists with the same kind and settings.
    CreateNamespace {
        /// The name.
        name: String,
        /// Its kind.
        kind: NamespaceKind,
        /// Its settings.
        spec: NamespaceSpec,
        /// The processes to hold its replicas, one each.
        placement: Vec<ProcessId>,
    },
    /// Delete namespace `name`, releasing its reservations.
    DeleteNamespace {
        /// The name.
        name: String,
    },
}

impl StoreEntry {
    /// The control entry carrying this change.
    pub fn entry(&self) -> ControlEntry {
        ControlEntry::Ext {
            id: ExtId::STORE,
            payload: postcard::to_stdvec(self).expect("store entries encode"),
        }
    }
}

/// Why a store entry was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreRefusal {
    /// The namespace exists with another kind or other settings.
    ConfigMismatch,
    /// The cluster's profile lacks the kind's extension.
    NotEnabled,
    /// The settings are invalid.
    InvalidSpec,
    /// No such namespace.
    NotFound,
    /// The placement no longer fits: a process has no budget or no room left, or the
    /// placement doesn't name `replicas` distinct processes. Plan again and retry.
    Placement,
}

/// What applying a [`StoreEntry`] returned.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreEntryReply {
    /// Applied.
    Done,
    /// The namespace was created.
    Created(NamespaceRecord),
    /// The namespace already existed with the same kind and settings.
    Opened(NamespaceRecord),
    /// Refused.
    Refused(StoreRefusal),
}

impl StoreEntryReply {
    /// Decode a reply from [`ControlReply::Ext`](quorumfs_control::ControlReply::Ext).
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        postcard::from_bytes(bytes).ok()
    }
}

/// The store control extension.
#[derive(Debug)]
pub struct StoreState {
    kinds: BTreeSet<NamespaceKind>,
    state: StoreTable,
}

impl StoreState {
    /// Empty state for a cluster whose profile enables namespaces of `kinds`.
    pub fn new(kinds: impl IntoIterator<Item = NamespaceKind>) -> Self {
        Self {
            kinds: kinds.into_iter().collect(),
            state: StoreTable::default(),
        }
    }

    /// The replicated state.
    pub fn table(&self) -> &StoreTable {
        &self.state
    }

    fn create(
        &mut self,
        ctx: &ApplyContext,
        name: String,
        kind: NamespaceKind,
        spec: NamespaceSpec,
        placement: Vec<ProcessId>,
    ) -> StoreEntryReply {
        let s = &self.state;
        if let Some(existing) = s.namespaces.get(&name) {
            return if existing.kind == kind && existing.spec == spec {
                StoreEntryReply::Opened(existing.clone())
            } else {
                StoreEntryReply::Refused(StoreRefusal::ConfigMismatch)
            };
        }
        if !self.kinds.contains(&kind) {
            return StoreEntryReply::Refused(StoreRefusal::NotEnabled);
        }
        if spec.validate().is_err() {
            return StoreEntryReply::Refused(StoreRefusal::InvalidSpec);
        }
        let distinct: BTreeSet<&ProcessId> = placement.iter().collect();
        if placement.len() != usize::from(spec.replicas)
            || distinct.len() != placement.len()
            || !placement.iter().all(|p| s.fits(p, &spec))
        {
            return StoreEntryReply::Refused(StoreRefusal::Placement);
        }
        let mut voters = BTreeMap::new();
        for process in placement {
            self.state.next_replica += 1;
            let id = replica_id(ctx.cluster_epoch, self.state.next_replica);
            voters.insert(id, process);
        }
        let record = NamespaceRecord {
            id: ctx.unique_id(),
            kind,
            spec,
            epoch: 1,
            voters,
            version: ctx.unique_id(),
        };
        self.state.namespaces.insert(name, record.clone());
        StoreEntryReply::Created(record)
    }
}

/// A replica's Raft node id: `(cluster_epoch << 48) | n`, as the control group builds ids.
fn replica_id(cluster_epoch: u64, n: u64) -> u64 {
    (cluster_epoch << 48) | (n & ((1 << 48) - 1))
}

impl ControlExtension for StoreState {
    fn id(&self) -> ExtId {
        ExtId::STORE
    }

    fn apply(&mut self, ctx: &ApplyContext, payload: &[u8]) -> Result<Vec<u8>, ApplyError> {
        let entry: StoreEntry = postcard::from_bytes(payload)
            .map_err(|e| ApplyError(format!("undecodable store entry: {e}")))?;
        self.state.generation += 1;
        let reply = match entry {
            StoreEntry::Budget { process, bytes } => {
                self.state.budgets.insert(process, bytes);
                StoreEntryReply::Done
            }
            StoreEntry::Forget { process } => {
                if self.state.hosted_by(&process).next().is_none() {
                    self.state.budgets.remove(&process);
                }
                StoreEntryReply::Done
            }
            StoreEntry::CreateNamespace {
                name,
                kind,
                spec,
                placement,
            } => self.create(ctx, name, kind, spec, placement),
            StoreEntry::DeleteNamespace { name } => match self.state.namespaces.remove(&name) {
                Some(_) => StoreEntryReply::Done,
                None => StoreEntryReply::Refused(StoreRefusal::NotFound),
            },
        };
        Ok(postcard::to_stdvec(&reply).expect("store replies encode"))
    }

    fn snapshot_format(&self) -> u16 {
        SNAPSHOT_FORMAT
    }

    fn snapshot(&self) -> Vec<u8> {
        postcard::to_stdvec(&self.state).expect("store state encodes")
    }

    fn restore(&mut self, format: u16, section: &[u8]) -> Result<(), ApplyError> {
        if format != SNAPSHOT_FORMAT {
            return Err(ApplyError(format!(
                "unknown store snapshot format {format}"
            )));
        }
        self.state = postcard::from_bytes(section)
            .map_err(|e| ApplyError(format!("undecodable store snapshot: {e}")))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn process(n: u8) -> ProcessId {
        ProcessId {
            addr: std::net::SocketAddr::from(([10, 0, 0, n], 7946)),
            incarnation: 1,
        }
    }

    fn apply(s: &mut StoreState, index: u64, entry: StoreEntry) -> StoreEntryReply {
        let ctx = ApplyContext {
            index,
            cluster_epoch: 1,
        };
        let reply = s
            .apply(&ctx, &postcard::to_stdvec(&entry).unwrap())
            .unwrap();
        StoreEntryReply::decode(&reply).unwrap()
    }

    fn spec(max_bytes: u64) -> NamespaceSpec {
        NamespaceSpec {
            max_log_bytes: max_bytes,
            replicas: 2,
            ..NamespaceSpec::new(NamespaceKind::Kv, max_bytes)
        }
    }

    fn create(name: &str, spec: NamespaceSpec, placement: &[u8]) -> StoreEntry {
        StoreEntry::CreateNamespace {
            name: name.into(),
            kind: NamespaceKind::Kv,
            spec,
            placement: placement.iter().map(|n| process(*n)).collect(),
        }
    }

    #[test]
    fn creates_open_or_refuse_by_kind_settings_and_room() {
        let mut s = StoreState::new([NamespaceKind::Kv]);
        for n in 1..=3 {
            apply(
                &mut s,
                u64::from(n),
                StoreEntry::Budget {
                    process: process(n),
                    bytes: 100 << 20,
                },
            );
        }
        // 16 MiB data + 16 MiB log + 16 MiB headroom: room for 2 of them per node, not 3.
        let mib16 = spec(16 << 20);
        let StoreEntryReply::Created(a) = apply(&mut s, 10, create("a", mib16.clone(), &[1, 2]))
        else {
            panic!("created");
        };
        assert_eq!(a.voters.len(), 2);
        assert_eq!(
            apply(&mut s, 11, create("a", mib16.clone(), &[2, 3])),
            StoreEntryReply::Opened(a.clone())
        );
        assert_eq!(
            apply(&mut s, 12, create("a", spec(1 << 20), &[2, 3])),
            StoreEntryReply::Refused(StoreRefusal::ConfigMismatch)
        );
        assert!(matches!(
            apply(&mut s, 13, create("b", mib16.clone(), &[1, 3])),
            StoreEntryReply::Created(_)
        ));
        // Node 1 is full now: a placement on it is refused, one elsewhere fits.
        assert_eq!(
            apply(&mut s, 14, create("c", mib16.clone(), &[1, 3])),
            StoreEntryReply::Refused(StoreRefusal::Placement)
        );
        assert!(s.table().reserved(&process(1)) <= 100 << 20);
        assert_eq!(
            apply(&mut s, 15, create("c", mib16.clone(), &[3, 3])),
            StoreEntryReply::Refused(StoreRefusal::Placement)
        );
        assert!(matches!(
            apply(&mut s, 16, create("c", mib16.clone(), &[3, 2])),
            StoreEntryReply::Created(_)
        ));
        // Volumes aren't enabled.
        let volume = StoreEntry::CreateNamespace {
            name: "v".into(),
            kind: NamespaceKind::Volume,
            spec: mib16,
            placement: vec![process(1), process(2)],
        };
        assert_eq!(
            apply(&mut s, 17, volume),
            StoreEntryReply::Refused(StoreRefusal::NotEnabled)
        );
        // Deleting releases the reservations.
        apply(&mut s, 18, StoreEntry::DeleteNamespace { name: "a".into() });
        apply(&mut s, 19, StoreEntry::DeleteNamespace { name: "b".into() });
        assert_eq!(s.table().reserved(&process(1)), 0);
        // Replica ids are never reused.
        let ids: BTreeSet<u64> = s
            .table()
            .namespaces
            .values()
            .flat_map(|r| r.voters.keys().copied())
            .chain(a.voters.keys().copied())
            .collect();
        assert_eq!(ids.len(), 4);
    }
}
