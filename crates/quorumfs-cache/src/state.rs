//! The cache's part of the control group: cache records, node budgets and the partition
//! table. Replicated, so every change here is a control-group entry.

use std::collections::{BTreeMap, BTreeSet};

use quorumfs_control::{ApplyContext, ControlEntry, ControlExtension, ExtId};
use quorumfs_membership::ProcessId;
use quorumfs_raft::ApplyError;
use serde::{Deserialize, Serialize};

use crate::config::CacheSpec;

const SNAPSHOT_FORMAT: u16 = 2;

/// A cache, as created.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheRecord {
    /// Unique for the cluster's lifetime: a cache deleted and created again gets a new id,
    /// so old entries never mix with new ones.
    pub id: u64,
    /// Its settings.
    pub spec: CacheSpec,
}

/// One partition's entry in the table.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionInfo {
    /// Bumped by every change; `(cluster_epoch << 48) | index` of the change.
    pub epoch: u64,
    /// The copies: `copies[0]` is the primary. A cache with `replicas = r` uses the first
    /// `r`.
    pub copies: Vec<ProcessId>,
    /// The copies that hold every acknowledged write for their position, in `copies`
    /// order. The primary is always one.
    pub in_sync: Vec<ProcessId>,
    /// The epoch of the change that started the partition's current data: its first
    /// assignment, or the last time every in-sync copy was lost. A copy whose data comes
    /// from an older lineage starts empty.
    pub lineage: u64,
    /// A copy on its way in, to take another's place once it is in sync.
    pub joining: Option<Joining>,
}

/// A copy moving onto a node: it catches up from the primary, joins the in-sync set, and
/// then the primary swaps it in for `replaces`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Joining {
    /// The node taking the copy.
    pub process: ProcessId,
    /// The copy it replaces, which holds the same position until then.
    pub replaces: ProcessId,
}

impl PartitionInfo {
    /// The primary, if assigned.
    pub fn primary(&self) -> Option<ProcessId> {
        self.copies.first().copied()
    }

    /// Where `process` sits in `copies`.
    pub fn position(&self, process: &ProcessId) -> Option<usize> {
        self.copies.iter().position(|p| p == process)
    }

    /// Whether `process` is an in-sync copy.
    pub fn is_in_sync(&self, process: &ProcessId) -> bool {
        self.in_sync.contains(process)
    }

    /// The position whose data `process` holds: its place in `copies`, or for the joining
    /// copy, the place of the copy it replaces.
    pub fn slot(&self, process: &ProcessId) -> Option<usize> {
        self.position(process).or_else(|| {
            self.joining
                .filter(|j| j.process == *process)
                .and_then(|j| self.position(&j.replaces))
        })
    }

    /// Every node holding a copy: `copies`, then the joining one.
    pub fn holders(&self) -> impl Iterator<Item = &ProcessId> {
        self.copies
            .iter()
            .chain(self.joining.as_ref().map(|j| &j.process))
    }
}

/// The cache's whole replicated state. Nodes that aren't control voters fetch a copy from
/// the control leader.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheTable {
    /// Bumped by every applied entry, so a node can tell whether its copy is current.
    pub generation: u64,
    /// The cluster's partition count; zero until set up.
    pub partitions: u32,
    /// Each node's cache budget, in bytes.
    pub budgets: BTreeMap<ProcessId, u64>,
    /// The caches, by name.
    pub caches: BTreeMap<String, CacheRecord>,
    /// One entry per partition, once set up.
    pub table: Vec<PartitionInfo>,
    /// Nodes leaving: they take no new copies, and lose the ones they hold to other nodes.
    pub draining: BTreeSet<ProcessId>,
}

impl CacheTable {
    /// The cache with id `id`.
    pub fn cache_by_id(&self, id: u64) -> Option<(&str, &CacheRecord)> {
        self.caches
            .iter()
            .find(|(_, r)| r.id == id)
            .map(|(n, r)| (n.as_str(), r))
    }

    /// The partitions with fewer in-sync copies on `alive` processes than the caches need
    /// ([`target_copies`](Self::target_copies)). None while there are no caches.
    pub fn under_replicated(&self, alive: impl Fn(&ProcessId) -> bool) -> Vec<u32> {
        let target = self.target_copies();
        if target == 0 {
            return Vec::new();
        }
        (0u32..)
            .zip(&self.table)
            .filter(|(_, info)| {
                let held = info.copies.iter().take(target);
                held.filter(|p| info.is_in_sync(p) && alive(p)).count() < target
            })
            .map(|(partition, _)| partition)
            .collect()
    }

    /// The most copies any cache uses.
    pub fn target_copies(&self) -> usize {
        self.caches
            .values()
            .map(|r| usize::from(r.spec.replicas))
            .max()
            .unwrap_or(0)
    }

    /// What a copy at `position` must hold, in bytes per partition, summed over caches.
    pub fn position_bytes(&self, position: usize) -> u64 {
        self.caches
            .values()
            .filter(|r| usize::from(r.spec.replicas) > position)
            .map(|r| r.spec.share(self.partitions))
            .sum()
    }

    /// Bytes every node with a budget reserves for near caches.
    pub fn near_bytes(&self) -> u64 {
        self.caches
            .values()
            .filter_map(|r| r.spec.near.as_ref())
            .map(|n| n.max_bytes)
            .sum()
    }

    /// Bytes reserved on `process`: its near caches, and its copies in the table, joining
    /// ones included.
    pub fn reserved(&self, process: &ProcessId) -> u64 {
        let copies: u64 = self
            .table
            .iter()
            .filter_map(|p| p.slot(process))
            .map(|pos| self.position_bytes(pos))
            .sum();
        let near = if self.budgets.contains_key(process) {
            self.near_bytes()
        } else {
            0
        };
        copies + near
    }

    /// Whether a copy moving from `old` to `new` in `copies` holds everything its new
    /// position needs: every cache kept at `new` was also kept at `old`.
    pub fn covers(&self, old: usize, new: usize) -> bool {
        self.caches.values().all(|r| {
            let kept = usize::from(r.spec.replicas);
            !(kept > new && kept <= old)
        })
    }

    /// The tag that copies are spread across: the first cache's `spread_by`.
    pub fn spread_by(&self) -> Option<&str> {
        self.caches
            .values()
            .min_by_key(|r| r.id)
            .and_then(|r| r.spec.spread_by.as_deref())
    }
}

/// A change to the cache state: the payload of a [`ControlEntry::Ext`] for
/// [`ExtId::CACHE`]. Variants are append-only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CacheOp {
    /// Fix the partition count; ignored once set.
    Setup {
        /// The count.
        partitions: u32,
    },
    /// Record `process`'s cache budget.
    Budget {
        /// The process.
        process: ProcessId,
        /// Its budget, in bytes.
        bytes: u64,
    },
    /// Forget a process that has exited and holds no copies.
    Forget {
        /// The process.
        process: ProcessId,
    },
    /// Create cache `name`, or open it if it exists with the same settings.
    Create {
        /// The name.
        name: String,
        /// The settings.
        spec: CacheSpec,
    },
    /// Delete cache `name`.
    Delete {
        /// The name.
        name: String,
    },
    /// Partition table changes, each applied on its own.
    Table(Vec<TableOp>),
    /// Start or stop moving every copy off `process`, before it leaves.
    Drain {
        /// The process.
        process: ProcessId,
        /// Start (`true`) or stop.
        draining: bool,
    },
}

/// One change to one partition. Each names the epoch it was planned against, and applies
/// only if that is still the partition's epoch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TableOp {
    /// Set the partition's copies. A copy stays in sync only if it was in sync and its new
    /// position needs nothing it lacks; the new primary must stay in sync, unless `reset`
    /// starts the partition over, empty, with the primary as the only in-sync copy.
    Assign {
        /// The partition.
        partition: u32,
        /// The epoch the change was planned against.
        expected: u64,
        /// The new copies, primary first.
        copies: Vec<ProcessId>,
        /// Start over with empty data.
        reset: bool,
    },
    /// Drop a backup from the in-sync set.
    Shrink {
        /// The partition.
        partition: u32,
        /// The epoch the change was planned against.
        expected: u64,
        /// The backup.
        process: ProcessId,
    },
    /// Add a caught-up backup, or the joining copy, to the in-sync set.
    Expand {
        /// The partition.
        partition: u32,
        /// The epoch the change was planned against.
        expected: u64,
        /// The backup.
        process: ProcessId,
    },
    /// Start moving the copy on `replaces` to `process`.
    Join {
        /// The partition.
        partition: u32,
        /// The epoch the change was planned against.
        expected: u64,
        /// The node taking the copy.
        process: ProcessId,
        /// The copy it will replace.
        replaces: ProcessId,
    },
}

impl TableOp {
    /// The partition changed.
    pub fn partition(&self) -> u32 {
        match self {
            TableOp::Assign { partition, .. }
            | TableOp::Shrink { partition, .. }
            | TableOp::Expand { partition, .. }
            | TableOp::Join { partition, .. } => *partition,
        }
    }
}

/// Why a cache entry was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Refusal {
    /// The partition count isn't set yet.
    NotSetUp,
    /// The cache exists with other settings.
    ConfigMismatch,
    /// Fewer nodes have a budget than the cache's replicas.
    NotEnoughReplicas,
    /// Some node's budget can't hold its share.
    NotEnoughCapacity,
    /// No such cache.
    NotFound,
    /// The settings are invalid.
    InvalidSpec,
}

/// What applying a [`CacheOp`] returned.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CacheReply {
    /// Applied.
    Done,
    /// The cache was created, with this id.
    Created(u64),
    /// The cache already existed with the same settings, with this id.
    Opened(u64),
    /// Refused.
    Refused(Refusal),
    /// Per table change: the partition's new epoch, or `None` if it didn't apply.
    Table(Vec<Option<u64>>),
}

impl CacheOp {
    /// The control entry carrying this change.
    pub fn entry(&self) -> ControlEntry {
        ControlEntry::Ext {
            id: ExtId::CACHE,
            payload: postcard::to_stdvec(self).expect("cache entries encode"),
        }
    }
}

impl CacheReply {
    /// Decode a reply from [`ControlReply::Ext`](quorumfs_control::ControlReply::Ext).
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        postcard::from_bytes(bytes).ok()
    }
}

/// The cache control extension.
#[derive(Debug, Default)]
pub struct CacheState {
    state: CacheTable,
}

impl CacheState {
    /// Empty state.
    pub fn new() -> Self {
        Self::default()
    }

    /// The replicated state.
    pub fn table(&self) -> &CacheTable {
        &self.state
    }

    fn create(&mut self, ctx: &ApplyContext, name: String, spec: CacheSpec) -> CacheReply {
        let s = &self.state;
        if s.partitions == 0 {
            return CacheReply::Refused(Refusal::NotSetUp);
        }
        if let Some(existing) = s.caches.get(&name) {
            return if existing.spec == spec {
                CacheReply::Opened(existing.id)
            } else {
                CacheReply::Refused(Refusal::ConfigMismatch)
            };
        }
        if spec.validate().is_err() {
            return CacheReply::Refused(Refusal::InvalidSpec);
        }
        let nodes = s.budgets.len() as u64;
        let replicas = u64::from(spec.replicas);
        if nodes < replicas {
            return CacheReply::Refused(Refusal::NotEnoughReplicas);
        }
        // Spread evenly, each node holds up to ⌈partitions / nodes⌉ copies at each of the
        // cache's positions.
        let per_position = u64::from(s.partitions).div_ceil(nodes);
        let near = spec.near.as_ref().map_or(0, |n| n.max_bytes);
        let adds = per_position * replicas * spec.share(s.partitions) + near;
        let fits = s
            .budgets
            .iter()
            .all(|(p, budget)| s.reserved(p).saturating_add(adds) <= *budget);
        if !fits {
            return CacheReply::Refused(Refusal::NotEnoughCapacity);
        }
        let id = ctx.unique_id();
        self.state.caches.insert(name, CacheRecord { id, spec });
        CacheReply::Created(id)
    }

    fn table_op(&mut self, ctx: &ApplyContext, op: TableOp) -> Option<u64> {
        let s = &self.state;
        let index = usize::try_from(op.partition()).ok()?;
        let info = s.table.get(index)?;
        let epoch = ctx.unique_id();
        let next = match op {
            TableOp::Assign {
                expected,
                copies,
                reset,
                ..
            } => {
                if info.epoch != expected || copies.is_empty() {
                    return None;
                }
                let distinct: BTreeSet<_> = copies.iter().collect();
                if distinct.len() != copies.len()
                    || copies.iter().any(|c| !s.budgets.contains_key(c))
                {
                    return None;
                }
                let fresh = reset || info.copies.is_empty();
                let in_sync: Vec<ProcessId> = if fresh {
                    vec![copies[0]]
                } else {
                    copies
                        .iter()
                        .enumerate()
                        .filter(|(new, c)| {
                            info.is_in_sync(c)
                                && info.slot(c).is_some_and(|old| s.covers(old, *new))
                        })
                        .map(|(_, c)| *c)
                        .collect()
                };
                // Only an in-sync copy may become primary.
                if in_sync.first() != copies.first() {
                    return None;
                }
                PartitionInfo {
                    epoch,
                    lineage: if fresh { epoch } else { info.lineage },
                    copies,
                    in_sync,
                    joining: None,
                }
            }
            TableOp::Shrink {
                expected, process, ..
            } => {
                if info.epoch != expected || info.primary() == Some(process) {
                    return None;
                }
                if !info.is_in_sync(&process) {
                    return Some(info.epoch);
                }
                PartitionInfo {
                    epoch,
                    in_sync: info
                        .in_sync
                        .iter()
                        .filter(|p| **p != process)
                        .copied()
                        .collect(),
                    ..info.clone()
                }
            }
            TableOp::Expand {
                expected, process, ..
            } => {
                if info.epoch != expected || info.slot(&process).is_none() {
                    return None;
                }
                if info.is_in_sync(&process) {
                    return Some(info.epoch);
                }
                PartitionInfo {
                    epoch,
                    in_sync: info
                        .holders()
                        .filter(|p| info.is_in_sync(p) || **p == process)
                        .copied()
                        .collect(),
                    ..info.clone()
                }
            }
            TableOp::Join {
                expected,
                process,
                replaces,
                ..
            } => {
                if info.epoch != expected
                    || info.joining.is_some()
                    || info.position(&replaces).is_none()
                    || info.position(&process).is_some()
                    || !s.budgets.contains_key(&process)
                    || s.draining.contains(&process)
                {
                    return None;
                }
                PartitionInfo {
                    epoch,
                    joining: Some(Joining { process, replaces }),
                    ..info.clone()
                }
            }
        };
        self.state.table[index] = next;
        Some(epoch)
    }
}

impl ControlExtension for CacheState {
    fn id(&self) -> ExtId {
        ExtId::CACHE
    }

    fn fresh(&self) -> Box<dyn ControlExtension> {
        Box::new(CacheState::new())
    }

    /// The lost voters may have moved partitions this table doesn't know of, so no copy's
    /// data can be trusted to be the latest: every assigned partition starts a new lineage
    /// under the new epoch, empty, with its primary as the only in-sync copy. Nodes adopt
    /// the table at once: its generation jumps past any the old epoch reached.
    fn recovered(&mut self, ctx: &ApplyContext) {
        self.state.generation = ctx.cluster_epoch << 48;
        let epoch = ctx.unique_id();
        for info in &mut self.state.table {
            if info.copies.is_empty() {
                continue;
            }
            info.epoch = epoch;
            info.lineage = epoch;
            info.in_sync = info.copies.first().copied().into_iter().collect();
            info.joining = None;
        }
    }

    fn apply(&mut self, ctx: &ApplyContext, payload: &[u8]) -> Result<Vec<u8>, ApplyError> {
        let op: CacheOp = postcard::from_bytes(payload)
            .map_err(|e| ApplyError(format!("undecodable cache entry: {e}")))?;
        self.state.generation += 1;
        let reply = match op {
            CacheOp::Setup { partitions } => {
                if self.state.partitions == 0 && partitions > 0 {
                    self.state.partitions = partitions;
                    self.state.table = vec![PartitionInfo::default(); partitions as usize];
                }
                CacheReply::Done
            }
            CacheOp::Budget { process, bytes } => {
                self.state.budgets.insert(process, bytes);
                CacheReply::Done
            }
            CacheOp::Forget { process } => {
                if !self.state.table.iter().any(|p| p.slot(&process).is_some()) {
                    self.state.budgets.remove(&process);
                    self.state.draining.remove(&process);
                }
                CacheReply::Done
            }
            CacheOp::Drain { process, draining } => {
                if draining {
                    self.state.draining.insert(process);
                } else {
                    self.state.draining.remove(&process);
                }
                CacheReply::Done
            }
            CacheOp::Create { name, spec } => self.create(ctx, name, spec),
            CacheOp::Delete { name } => match self.state.caches.remove(&name) {
                Some(_) => CacheReply::Done,
                None => CacheReply::Refused(Refusal::NotFound),
            },
            CacheOp::Table(ops) => {
                CacheReply::Table(ops.into_iter().map(|op| self.table_op(ctx, op)).collect())
            }
        };
        Ok(postcard::to_stdvec(&reply).expect("cache replies encode"))
    }

    fn snapshot_format(&self, _proto: u16) -> u16 {
        SNAPSHOT_FORMAT
    }

    fn snapshot(&self, _proto: u16) -> Vec<u8> {
        postcard::to_stdvec(&self.state).expect("cache state encodes")
    }

    fn restore(&mut self, format: u16, section: &[u8]) -> Result<(), ApplyError> {
        if format != SNAPSHOT_FORMAT {
            return Err(ApplyError(format!(
                "unknown cache snapshot format {format}"
            )));
        }
        self.state = postcard::from_bytes(section)
            .map_err(|e| ApplyError(format!("undecodable cache snapshot: {e}")))?;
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

    fn partition(copies: &[u8], in_sync: &[u8]) -> PartitionInfo {
        PartitionInfo {
            copies: copies.iter().map(|n| process(*n)).collect(),
            in_sync: in_sync.iter().map(|n| process(*n)).collect(),
            ..PartitionInfo::default()
        }
    }

    #[test]
    fn under_replicated_counts_in_sync_copies_on_live_processes() {
        let mut table = CacheTable {
            partitions: 3,
            table: vec![
                partition(&[1, 2], &[1, 2]),
                partition(&[2, 3], &[2]),
                partition(&[3, 1], &[3, 1]),
            ],
            ..CacheTable::default()
        };
        // No caches: nothing needs a copy.
        assert!(table.under_replicated(|_| true).is_empty());
        let spec = CacheSpec {
            replicas: 2,
            ..CacheSpec::new(1 << 20)
        };
        table.caches.insert("c".into(), CacheRecord { id: 1, spec });
        // Partition 1's backup is still catching up.
        assert_eq!(table.under_replicated(|_| true), [1]);
        // Process 3 is gone too: partition 2 loses its primary.
        assert_eq!(table.under_replicated(|p| *p != process(3)), [1, 2]);
    }
}
