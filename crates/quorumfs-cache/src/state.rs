//! The cache's part of the control group: cache records, node budgets and the partition
//! table. Replicated, so every change here is a control-group entry.

use std::collections::{BTreeMap, BTreeSet};

use quorumfs_control::{ApplyContext, ControlEntry, ControlExtension, ExtId};
use quorumfs_membership::ProcessId;
use quorumfs_raft::ApplyError;
use serde::{Deserialize, Serialize};

use crate::config::CacheSpec;

const SNAPSHOT_FORMAT: u16 = 1;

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
}

impl CacheTable {
    /// The cache with id `id`.
    pub fn cache_by_id(&self, id: u64) -> Option<(&str, &CacheRecord)> {
        self.caches
            .iter()
            .find(|(_, r)| r.id == id)
            .map(|(n, r)| (n.as_str(), r))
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

    /// Bytes reserved on `process` by its copies in the table.
    pub fn reserved(&self, process: &ProcessId) -> u64 {
        self.table
            .iter()
            .filter_map(|p| p.position(process))
            .map(|pos| self.position_bytes(pos))
            .sum()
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
    /// Add a caught-up backup to the in-sync set.
    Expand {
        /// The partition.
        partition: u32,
        /// The epoch the change was planned against.
        expected: u64,
        /// The backup.
        process: ProcessId,
    },
}

impl TableOp {
    /// The partition changed.
    pub fn partition(&self) -> u32 {
        match self {
            TableOp::Assign { partition, .. }
            | TableOp::Shrink { partition, .. }
            | TableOp::Expand { partition, .. } => *partition,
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
        let adds = per_position * replicas * spec.share(s.partitions);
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
                                && info.position(c).is_some_and(|old| s.covers(old, *new))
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
                if info.epoch != expected || info.position(&process).is_none() {
                    return None;
                }
                if info.is_in_sync(&process) {
                    return Some(info.epoch);
                }
                PartitionInfo {
                    epoch,
                    in_sync: info
                        .copies
                        .iter()
                        .filter(|p| info.is_in_sync(p) || **p == process)
                        .copied()
                        .collect(),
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
                if !self
                    .state
                    .table
                    .iter()
                    .any(|p| p.position(&process).is_some())
                {
                    self.state.budgets.remove(&process);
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

    fn snapshot_format(&self) -> u16 {
        SNAPSHOT_FORMAT
    }

    fn snapshot(&self) -> Vec<u8> {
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
