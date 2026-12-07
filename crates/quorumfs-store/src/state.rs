//! The store's part of the control group: namespace records, node budgets and the
//! reservations replicas hold against them. Replicated, so every change is a control-group
//! entry, applied only if its preconditions still hold.

use std::collections::{BTreeMap, BTreeSet};

use quorumfs_control::{ApplyContext, ControlEntry, ControlExtension, ExtId};
use quorumfs_membership::ProcessId;
use quorumfs_raft::{ApplyError, RaftNodeId};
use serde::{Deserialize, Serialize};

use crate::config::{NamespaceKind, NamespaceSpec};

/// The store section's first format: the table alone.
const SNAPSHOT_V1: u16 = 1;
/// The format once the cluster speaks protocol 2: the table and the deleted namespaces.
const SNAPSHOT_V2: u16 = 2;
/// The protocol version that brings deletion tombstones, `Adopt` and `Restore`.
pub const PROTO_RESTORE: u16 = 2;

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
    /// A change of voters in progress, if any: one at a time.
    pub change: Option<VoterChange>,
    /// Set from creation until the first change of voters: the lowest-id voter then
    /// initializes the group, or, once a change replaces it, the lowest other voter. A
    /// replica added later never does.
    pub fresh: bool,
    /// After forced recovery: the voter that starts the new group from the survivor's
    /// state.
    pub seed: Option<RaftNodeId>,
    /// Bumped by every change to the record.
    pub version: u64,
}

/// A change of a namespace's voters: add a replica, remove one, or replace one with
/// another. The control leader records it; the namespace's leader makes it in the Raft
/// group, then reports the group's voters back ([`StoreEntry::FinishChange`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoterChange {
    /// The replica to add: its new Raft node id and its process.
    pub add: Option<(RaftNodeId, ProcessId)>,
    /// The voter to remove.
    pub remove: Option<RaftNodeId>,
    /// The control leader gave up on `add`: its node died or is leaving. The namespace's
    /// leader drops it, unless it is a voter already.
    pub abandoned: bool,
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

    /// The replica being added, unless the change was abandoned.
    pub fn joining(&self) -> Option<(RaftNodeId, ProcessId)> {
        self.change
            .as_ref()
            .filter(|c| !c.abandoned)
            .and_then(|c| c.add)
    }

    /// The Raft node id `process` should run a replica as: a voter's, or the joining
    /// replica's.
    pub fn member_id(&self, process: &ProcessId) -> Option<RaftNodeId> {
        self.replica_of(process).or_else(|| {
            self.joining()
                .filter(|(_, p)| p == process)
                .map(|(id, _)| id)
        })
    }

    /// Whether `process` has memory reserved for this namespace: it is a voter, or the
    /// replica being added (even if abandoned, until the change finishes).
    pub fn reserves_on(&self, process: &ProcessId) -> bool {
        self.is_voter(process)
            || self
                .change
                .as_ref()
                .and_then(|c| c.add)
                .is_some_and(|(_, p)| p == *process)
    }

    /// The voters the change in progress leads to.
    pub fn target_voters(&self) -> BTreeSet<RaftNodeId> {
        let mut voters: BTreeSet<RaftNodeId> = self.voters.keys().copied().collect();
        if let Some(change) = self.change.as_ref().filter(|c| !c.abandoned) {
            if let Some(remove) = change.remove {
                voters.remove(&remove);
            }
            if let Some((id, _)) = change.add {
                voters.insert(id);
            }
        }
        voters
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
    /// Nodes handing their replicas off before they leave, and whether each may leave
    /// without a replacement (`shrink`). They take no new replicas.
    pub draining: BTreeMap<ProcessId, bool>,
}

impl StoreTable {
    /// The namespaces with fewer than `replicas` voters whose processes are `alive`: short
    /// of voters, or holding one on a process that is gone.
    pub fn under_replicated(&self, alive: impl Fn(&ProcessId) -> bool) -> Vec<String> {
        self.namespaces
            .iter()
            .filter(|(_, r)| {
                r.voters.values().filter(|p| alive(p)).count() < usize::from(r.spec.replicas)
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// The namespace with id `id`.
    pub fn namespace_by_id(&self, id: u64) -> Option<(&str, &NamespaceRecord)> {
        self.namespaces
            .iter()
            .find(|(_, r)| r.id == id)
            .map(|(n, r)| (n.as_str(), r))
    }

    /// The namespaces with memory reserved on `process`: it holds a replica of them, or
    /// is being added to them.
    pub fn hosted_by<'a>(
        &'a self,
        process: &'a ProcessId,
    ) -> impl Iterator<Item = &'a NamespaceRecord> + 'a {
        self.namespaces.values().filter(|r| r.reserves_on(process))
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
    /// Start a change of namespace `name`'s voters: add a replica on `add`, remove voter
    /// `remove`, or both. Applies only if the record is still at `version`, no change is in
    /// progress, and `add` has room; reserves `add`'s memory.
    BeginChange {
        /// The namespace.
        name: String,
        /// The record version the change was planned against.
        version: u64,
        /// The process to add a replica on.
        add: Option<ProcessId>,
        /// The voter to remove.
        remove: Option<RaftNodeId>,
    },
    /// Give up on adding the change's replica: its node died or is leaving.
    AbandonChange {
        /// The namespace.
        name: String,
        /// The record version the decision was made against.
        version: u64,
    },
    /// The namespace's leader reports its group's voters, once a membership change has
    /// committed (or to correct the record): they become the record's voters, and the
    /// change in progress ends. Applies only if the record is still at `version` and
    /// every voter is a recorded voter or the replica being added.
    FinishChange {
        /// The namespace.
        name: String,
        /// The record version the leader saw.
        version: u64,
        /// The group's voters.
        voters: BTreeSet<RaftNodeId>,
    },
    /// Mark `process` as handing its replicas off before it leaves, or clear the mark.
    Drain {
        /// The process.
        process: ProcessId,
        /// Whether it may leave without a replacement.
        shrink: bool,
        /// Set or clear.
        draining: bool,
    },
    /// Start namespace `name` again from `survivor`'s replica, after it lost a majority:
    /// a new epoch, with the survivor as the only voter under a new Raft node id. Repair
    /// then adds replicas back.
    Recover {
        /// The namespace.
        name: String,
        /// The record version the recovery was planned against.
        version: u64,
        /// The replica's process whose state the new group starts from.
        survivor: ProcessId,
    },
    /// After a forced control recovery: a node reports a namespace record it knew, newer
    /// than the table's or missing from it. Applies if the table has no namespace `name`
    /// and the id wasn't deleted, or holds the same namespace at an older version. Only
    /// written once the cluster speaks protocol 2.
    Adopt {
        /// The namespace.
        name: String,
        /// The record the node knew.
        record: NamespaceRecord,
    },
    /// Create namespace `name` from a snapshot in the sink: one replica on `process`,
    /// which seeds the group from the sink; repair adds the rest. Only written once the
    /// cluster speaks protocol 2.
    Restore {
        /// The name.
        name: String,
        /// Its kind.
        kind: NamespaceKind,
        /// Its settings, as the snapshot recorded them.
        spec: NamespaceSpec,
        /// The process to seed it on.
        process: ProcessId,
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
    /// The record changed since the entry was planned, or the entry doesn't fit it.
    Stale,
    /// A namespace by that name exists already.
    Exists,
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
    /// The namespace's record, as changed.
    Updated(NamespaceRecord),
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
    /// Ids of deleted namespaces, recorded from protocol 2 on, so a node's report after a
    /// forced control recovery never brings one back.
    deleted: BTreeSet<u64>,
}

/// The store section in format 2.
#[derive(Serialize, Deserialize)]
struct SectionV2 {
    table: StoreTable,
    deleted: BTreeSet<u64>,
}

impl StoreState {
    /// Empty state for a cluster whose profile enables namespaces of `kinds`.
    pub fn new(kinds: impl IntoIterator<Item = NamespaceKind>) -> Self {
        Self {
            kinds: kinds.into_iter().collect(),
            state: StoreTable::default(),
            deleted: BTreeSet::new(),
        }
    }

    /// The replicated state.
    pub fn table(&self) -> &StoreTable {
        &self.state
    }

    /// Whether namespace `id` was deleted, as far as this state recorded.
    pub fn was_deleted(&self, id: u64) -> bool {
        self.deleted.contains(&id)
    }

    fn adopt(&mut self, name: String, record: NamespaceRecord) -> StoreEntryReply {
        if self.deleted.contains(&record.id) || !self.kinds.contains(&record.kind) {
            return StoreEntryReply::Refused(StoreRefusal::Stale);
        }
        match self.state.namespaces.get(&name) {
            Some(current) if current.id == record.id && current.version < record.version => {}
            Some(_) => return StoreEntryReply::Refused(StoreRefusal::Stale),
            None => {
                if self.state.namespace_by_id(record.id).is_some() {
                    return StoreEntryReply::Refused(StoreRefusal::Stale);
                }
            }
        }
        self.state.namespaces.insert(name, record.clone());
        StoreEntryReply::Updated(record)
    }

    fn restore_namespace(
        &mut self,
        ctx: &ApplyContext,
        name: String,
        kind: NamespaceKind,
        spec: NamespaceSpec,
        process: ProcessId,
    ) -> StoreEntryReply {
        if self.state.namespaces.contains_key(&name) {
            return StoreEntryReply::Refused(StoreRefusal::Exists);
        }
        if !self.kinds.contains(&kind) {
            return StoreEntryReply::Refused(StoreRefusal::NotEnabled);
        }
        if spec.validate().is_err() {
            return StoreEntryReply::Refused(StoreRefusal::InvalidSpec);
        }
        if !self.state.fits(&process, &spec) {
            return StoreEntryReply::Refused(StoreRefusal::Placement);
        }
        let id = self.next_replica_id(ctx);
        let record = NamespaceRecord {
            id: ctx.unique_id(),
            kind,
            spec,
            epoch: 1,
            voters: BTreeMap::from([(id, process)]),
            change: None,
            fresh: false,
            seed: Some(id),
            version: ctx.unique_id(),
        };
        self.state.namespaces.insert(name, record.clone());
        StoreEntryReply::Created(record)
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
            voters.insert(self.next_replica_id(ctx), process);
        }
        let record = NamespaceRecord {
            id: ctx.unique_id(),
            kind,
            spec,
            epoch: 1,
            voters,
            change: None,
            fresh: true,
            seed: None,
            version: ctx.unique_id(),
        };
        self.state.namespaces.insert(name, record.clone());
        StoreEntryReply::Created(record)
    }
}

impl StoreState {
    fn next_replica_id(&mut self, ctx: &ApplyContext) -> RaftNodeId {
        self.state.next_replica += 1;
        replica_id(ctx.cluster_epoch, self.state.next_replica)
    }

    /// The record of `name` if it is still at `version`.
    fn record_at(
        &mut self,
        name: &str,
        version: u64,
    ) -> Result<&mut NamespaceRecord, StoreRefusal> {
        match self.state.namespaces.get_mut(name) {
            None => Err(StoreRefusal::NotFound),
            Some(r) if r.version != version => Err(StoreRefusal::Stale),
            Some(r) => Ok(r),
        }
    }

    fn begin_change(
        &mut self,
        ctx: &ApplyContext,
        name: &str,
        version: u64,
        add: Option<ProcessId>,
        remove: Option<RaftNodeId>,
    ) -> Result<NamespaceRecord, StoreRefusal> {
        let record = self.record_at(name, version)?;
        if record.change.is_some()
            || (add.is_none() && remove.is_none())
            || remove.is_some_and(|r| !record.voters.contains_key(&r))
            || add.is_some_and(|p| record.reserves_on(&p))
        {
            return Err(StoreRefusal::Stale);
        }
        let spec = record.spec.clone();
        if add.is_some_and(|p| !self.state.fits(&p, &spec)) {
            return Err(StoreRefusal::Placement);
        }
        let add = add.map(|p| (self.next_replica_id(ctx), p));
        let record = self.state.namespaces.get_mut(name).expect("checked above");
        record.change = Some(VoterChange {
            add,
            remove,
            abandoned: false,
        });
        record.version = ctx.unique_id();
        Ok(record.clone())
    }

    fn finish_change(
        &mut self,
        ctx: &ApplyContext,
        name: &str,
        version: u64,
        voters: BTreeSet<RaftNodeId>,
    ) -> Result<NamespaceRecord, StoreRefusal> {
        let record = self.record_at(name, version)?;
        let added = record.change.as_ref().and_then(|c| c.add);
        let mapped: Option<BTreeMap<RaftNodeId, ProcessId>> = voters
            .iter()
            .map(|id| {
                record
                    .voters
                    .get(id)
                    .copied()
                    .or(added.filter(|(a, _)| a == id).map(|(_, p)| p))
                    .map(|p| (*id, p))
            })
            .collect();
        match mapped {
            Some(mapped) if !mapped.is_empty() => {
                record.voters = mapped;
                record.change = None;
                record.fresh = false;
                record.version = ctx.unique_id();
                Ok(record.clone())
            }
            _ => Err(StoreRefusal::Stale),
        }
    }

    fn recover(
        &mut self,
        ctx: &ApplyContext,
        name: &str,
        version: u64,
        survivor: ProcessId,
    ) -> Result<NamespaceRecord, StoreRefusal> {
        let record = self.record_at(name, version)?;
        if !record.is_voter(&survivor) {
            return Err(StoreRefusal::Stale);
        }
        let id = self.next_replica_id(ctx);
        let record = self.state.namespaces.get_mut(name).expect("checked above");
        record.epoch += 1;
        record.voters = BTreeMap::from([(id, survivor)]);
        record.change = None;
        record.fresh = false;
        record.seed = Some(id);
        record.version = ctx.unique_id();
        Ok(record.clone())
    }
}

fn updated(result: Result<NamespaceRecord, StoreRefusal>) -> StoreEntryReply {
    match result {
        Ok(record) => StoreEntryReply::Updated(record),
        Err(refusal) => StoreEntryReply::Refused(refusal),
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

    fn fresh(&self) -> Box<dyn ControlExtension> {
        Box::new(StoreState::new(self.kinds.iter().copied()))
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
                    self.state.draining.remove(&process);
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
                Some(record) => {
                    if ctx.proto >= PROTO_RESTORE {
                        self.deleted.insert(record.id);
                    }
                    StoreEntryReply::Done
                }
                None => StoreEntryReply::Refused(StoreRefusal::NotFound),
            },
            StoreEntry::BeginChange {
                name,
                version,
                add,
                remove,
            } => updated(self.begin_change(ctx, &name, version, add, remove)),
            StoreEntry::AbandonChange { name, version } => {
                updated(self.record_at(&name, version).and_then(|record| {
                    let change = record.change.as_mut().ok_or(StoreRefusal::Stale)?;
                    change.abandoned = true;
                    record.version = ctx.unique_id();
                    Ok(record.clone())
                }))
            }
            StoreEntry::FinishChange {
                name,
                version,
                voters,
            } => updated(self.finish_change(ctx, &name, version, voters)),
            StoreEntry::Drain {
                process,
                shrink,
                draining,
            } => {
                if draining {
                    self.state.draining.insert(process, shrink);
                } else {
                    self.state.draining.remove(&process);
                }
                StoreEntryReply::Done
            }
            StoreEntry::Recover {
                name,
                version,
                survivor,
            } => updated(self.recover(ctx, &name, version, survivor)),
            StoreEntry::Adopt { name, record } => self.adopt(name, record),
            StoreEntry::Restore {
                name,
                kind,
                spec,
                process,
            } => self.restore_namespace(ctx, name, kind, spec, process),
        };
        Ok(postcard::to_stdvec(&reply).expect("store replies encode"))
    }

    fn snapshot_format(&self, proto: u16) -> u16 {
        if proto >= PROTO_RESTORE {
            SNAPSHOT_V2
        } else {
            SNAPSHOT_V1
        }
    }

    fn snapshot(&self, proto: u16) -> Vec<u8> {
        if self.snapshot_format(proto) == SNAPSHOT_V1 {
            postcard::to_stdvec(&self.state).expect("store state encodes")
        } else {
            let section = SectionV2 {
                table: self.state.clone(),
                deleted: self.deleted.clone(),
            };
            postcard::to_stdvec(&section).expect("store state encodes")
        }
    }

    fn restore(&mut self, format: u16, section: &[u8]) -> Result<(), ApplyError> {
        let bad = |e: postcard::Error| ApplyError(format!("undecodable store snapshot: {e}"));
        match format {
            SNAPSHOT_V1 => {
                self.state = postcard::from_bytes(section).map_err(bad)?;
                self.deleted.clear();
            }
            SNAPSHOT_V2 => {
                let v2: SectionV2 = postcard::from_bytes(section).map_err(bad)?;
                self.state = v2.table;
                self.deleted = v2.deleted;
            }
            other => {
                return Err(ApplyError(format!("unknown store snapshot format {other}")));
            }
        }
        Ok(())
    }

    /// Nodes adopt the table at once (its generation jumps past any the old epoch
    /// reached) and report the records they knew that it lacks or holds older:
    /// [`StoreEntry::Adopt`]. Replica ids handed out from here on carry the new epoch.
    fn recovered(&mut self, ctx: &ApplyContext) {
        self.state.generation = ctx.cluster_epoch << 48;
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
        apply_at(s, index, 1, 2, entry)
    }

    fn apply_at(
        s: &mut StoreState,
        index: u64,
        cluster_epoch: u64,
        proto: u16,
        entry: StoreEntry,
    ) -> StoreEntryReply {
        let ctx = ApplyContext {
            index,
            cluster_epoch,
            proto,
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

    fn budgets(s: &mut StoreState) {
        for n in 1..=3 {
            apply(
                s,
                u64::from(n),
                StoreEntry::Budget {
                    process: process(n),
                    bytes: 100 << 20,
                },
            );
        }
    }

    /// After a forced control recovery, a node's report brings back a record the survivor
    /// lacks or holds older, but never a deleted namespace, nor over a newer record.
    #[test]
    fn adopt_restores_missing_and_older_records_but_not_deleted_ones() {
        let mut node_view = StoreState::new([NamespaceKind::Kv]);
        budgets(&mut node_view);
        let StoreEntryReply::Created(a) =
            apply(&mut node_view, 10, create("a", spec(8 << 20), &[1, 2]))
        else {
            panic!("created");
        };
        let StoreEntryReply::Updated(a2) = apply(
            &mut node_view,
            11,
            StoreEntry::BeginChange {
                name: "a".into(),
                version: a.version,
                add: Some(process(3)),
                remove: None,
            },
        ) else {
            panic!("began");
        };
        let StoreEntryReply::Created(b) =
            apply(&mut node_view, 12, create("b", spec(8 << 20), &[1, 3]))
        else {
            panic!("created");
        };

        // The survivor saw "a" created and nothing after; it deleted "gone" itself.
        let mut survivor = StoreState::new([NamespaceKind::Kv]);
        budgets(&mut survivor);
        apply(&mut survivor, 10, create("a", spec(8 << 20), &[1, 2]));
        let StoreEntryReply::Created(gone) =
            apply(&mut survivor, 11, create("gone", spec(8 << 20), &[2, 3]))
        else {
            panic!("created");
        };
        apply(
            &mut survivor,
            12,
            StoreEntry::DeleteNamespace {
                name: "gone".into(),
            },
        );
        assert!(survivor.was_deleted(gone.id));
        let before = survivor.table().generation;
        survivor.recovered(&ApplyContext {
            index: 12,
            cluster_epoch: 2,
            proto: 2,
        });
        assert!(survivor.table().generation > before);
        assert_eq!(survivor.table().generation >> 48, 2);

        let adopt = |name: &str, record: &NamespaceRecord| StoreEntry::Adopt {
            name: name.into(),
            record: record.clone(),
        };
        // Missing: adopted. Older: replaced. The same again, or older: refused.
        assert_eq!(
            apply_at(&mut survivor, 13, 2, 2, adopt("b", &b)),
            StoreEntryReply::Updated(b.clone())
        );
        assert_eq!(
            apply_at(&mut survivor, 14, 2, 2, adopt("a", &a2)),
            StoreEntryReply::Updated(a2.clone())
        );
        assert_eq!(
            apply_at(&mut survivor, 15, 2, 2, adopt("a", &a)),
            StoreEntryReply::Refused(StoreRefusal::Stale)
        );
        // Deleted: never back.
        assert_eq!(
            apply_at(&mut survivor, 16, 2, 2, adopt("gone", &gone)),
            StoreEntryReply::Refused(StoreRefusal::Stale)
        );
        // A record changed since the recovery is newer than any report from before it.
        let StoreEntryReply::Updated(a3) = apply_at(
            &mut survivor,
            17,
            2,
            2,
            StoreEntry::AbandonChange {
                name: "a".into(),
                version: a2.version,
            },
        ) else {
            panic!("abandoned");
        };
        assert!(a3.version > a2.version);
        assert_eq!(
            apply_at(&mut survivor, 18, 2, 2, adopt("a", &a2)),
            StoreEntryReply::Refused(StoreRefusal::Stale)
        );
        assert_eq!(survivor.table().namespaces["b"], b);
    }

    /// A restore creates a one-replica namespace seeded on that replica; tombstones and
    /// the second section format only come with protocol 2, and both formats restore.
    #[test]
    fn restores_tombstones_and_section_formats() {
        let mut s = StoreState::new([NamespaceKind::Kv]);
        budgets(&mut s);
        let restore = |name: &str, n: u8| StoreEntry::Restore {
            name: name.into(),
            kind: NamespaceKind::Kv,
            spec: spec(8 << 20),
            process: process(n),
        };
        let StoreEntryReply::Created(r) = apply(&mut s, 10, restore("r", 2)) else {
            panic!("restored");
        };
        assert_eq!(r.voters.len(), 1);
        assert_eq!(r.seed, r.voters.keys().next().copied());
        assert!(!r.fresh);
        assert_eq!(r.epoch, 1);
        assert_eq!(
            apply(&mut s, 11, restore("r", 3)),
            StoreEntryReply::Refused(StoreRefusal::Exists)
        );

        // Under protocol 1, deletes leave no tombstone and the section is format 1.
        let mut old = StoreState::new([NamespaceKind::Kv]);
        budgets(&mut old);
        let StoreEntryReply::Created(x) =
            apply_at(&mut old, 10, 1, 1, create("x", spec(8 << 20), &[1, 2]))
        else {
            panic!("created");
        };
        apply_at(
            &mut old,
            11,
            1,
            1,
            StoreEntry::DeleteNamespace { name: "x".into() },
        );
        assert!(!old.was_deleted(x.id));
        assert_eq!(old.snapshot_format(1), 1);

        apply(&mut s, 12, StoreEntry::DeleteNamespace { name: "r".into() });
        assert!(s.was_deleted(r.id));
        for proto in [1, 2] {
            let mut copy = StoreState::new([NamespaceKind::Kv]);
            copy.restore(s.snapshot_format(proto), &s.snapshot(proto))
                .unwrap();
            assert_eq!(copy.table(), s.table());
            assert_eq!(copy.was_deleted(r.id), proto == 2);
        }
        assert!(StoreState::new([]).restore(3, &[]).is_err());
    }

    #[test]
    fn under_replicated_counts_voters_on_live_processes() {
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
        for (index, (name, placement)) in [(10, ("full", [1, 2])), (11, ("other", [2, 3]))] {
            let created = apply(&mut s, index, create(name, spec(8 << 20), &placement));
            assert!(matches!(created, StoreEntryReply::Created(_)));
        }
        let table = s.table();
        assert!(table.under_replicated(|_| true).is_empty());
        // Process 3 is gone: only the namespace with a voter there is short.
        assert_eq!(table.under_replicated(|p| *p != process(3)), ["other"]);
        // Fewer voters than `replicas`, even with every process alive.
        let mut short = table.clone();
        let record = short.namespaces.get_mut("full").unwrap();
        let first = *record.voters.keys().next().unwrap();
        record.voters.remove(&first);
        assert_eq!(short.under_replicated(|_| true), ["full"]);
    }
}
