use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use quorumfs_membership::{ProcessId, Profile};
use quorumfs_raft::{ApplyError, Encoded, RaftNodeId, StateMachine};
use serde::{Deserialize, Serialize};

use crate::extension::{ApplyContext, ControlExtension};
use crate::{ControlEntry, ControlReply, ExtId, Rejection};

/// The wire protocol version a new cluster starts at.
pub const INITIAL_PROTO: u16 = 1;

/// The control snapshot's format version.
const SNAPSHOT_FORMAT: u16 = 1;

/// `(cluster_epoch << 48) | index`: unique across the cluster's lifetime, as long as an
/// epoch's log stays under 2^48 entries.
pub(crate) fn epoch_id(cluster_epoch: u64, index: u64) -> u64 {
    debug_assert!(index < 1 << 48, "log index {index} overflows 48 bits");
    (cluster_epoch << 48) | index
}

/// The Raft id the bootstrap process takes in a cluster at `cluster_epoch`.
pub fn bootstrap_id(cluster_epoch: u64) -> RaftNodeId {
    epoch_id(cluster_epoch, 0)
}

/// What `Init` recorded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterInfo {
    /// The cluster id.
    pub cluster_id: String,
    /// The cluster's profile, as extension bits.
    pub profile: u8,
    /// The cluster epoch.
    pub cluster_epoch: u64,
}

/// A granted lease. Expiry isn't replicated: the control leader tracks renewals in volatile
/// memory, so apply stays deterministic.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRecord {
    /// The process holding it.
    pub holder: ProcessId,
    /// Its fencing token.
    pub token: u64,
    /// Its time to live, in milliseconds.
    pub ttl_ms: u64,
}

/// The core's replicated state. Its encoding is its snapshot section, and doesn't depend on
/// which extensions are registered.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoreState {
    /// Set by `Init`.
    pub cluster: Option<ClusterInfo>,
    /// Every live process's Raft node id. A restart gets a new id, and the old process's
    /// entry goes.
    pub ids: BTreeMap<ProcessId, RaftNodeId>,
    /// Processes that may never rejoin.
    pub evicted: BTreeSet<ProcessId>,
    /// The active wire protocol version.
    pub active_proto: u16,
    /// Granted leases, by name.
    pub leases: BTreeMap<String, LeaseRecord>,
}

#[derive(Serialize, Deserialize)]
struct Section {
    id: ExtId,
    format: u16,
    bytes: Vec<u8>,
}

/// The control snapshot: the core's section, then one per extension.
#[derive(Serialize, Deserialize)]
struct SnapshotV1 {
    format: u16,
    core: Vec<u8>,
    sections: Vec<Section>,
}

/// The control group's state machine: the core state, plus one state per extension in the
/// profile.
pub struct ControlState {
    profile: Profile,
    core: CoreState,
    extensions: BTreeMap<ExtId, Box<dyn ControlExtension>>,
}

impl fmt::Debug for ControlState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlState")
            .field("profile", &self.profile)
            .field("core", &self.core)
            .field("extensions", &self.extensions.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl ControlState {
    /// Empty state for a node running `profile`, with the profile's extensions registered.
    /// Fails if two extensions share an id.
    pub fn new(
        profile: Profile,
        extensions: Vec<Box<dyn ControlExtension>>,
    ) -> Result<Self, ApplyError> {
        let mut registry = BTreeMap::new();
        for ext in extensions {
            let id = ext.id();
            if registry.insert(id, ext).is_some() {
                return Err(ApplyError(format!("extension {id:?} registered twice")));
            }
        }
        Ok(Self {
            profile,
            core: CoreState::default(),
            extensions: registry,
        })
    }

    /// The core state.
    pub fn core(&self) -> &CoreState {
        &self.core
    }

    /// The cluster's id, profile and epoch, once initialized.
    pub fn cluster(&self) -> Option<&ClusterInfo> {
        self.core.cluster.as_ref()
    }

    /// The Raft id of `process`, if it has one.
    pub fn raft_id(&self, process: &ProcessId) -> Option<RaftNodeId> {
        self.core.ids.get(process).copied()
    }

    /// The process that holds Raft id `id`, if it is still live.
    pub fn process_of(&self, id: RaftNodeId) -> Option<ProcessId> {
        self.core
            .ids
            .iter()
            .find_map(|(p, i)| (*i == id).then_some(*p))
    }

    /// Lease `name`, if granted.
    pub fn lease(&self, name: &str) -> Option<&LeaseRecord> {
        self.core.leases.get(name)
    }

    /// The state of the extension registered as `id`, if it is a `T`.
    pub fn extension<T: ControlExtension>(&self, id: ExtId) -> Option<&T> {
        let ext: &dyn Any = self.extensions.get(&id)?.as_ref();
        ext.downcast_ref()
    }

    fn apply_entry(&mut self, index: u64, entry: ControlEntry) -> Result<ControlReply, ApplyError> {
        use ControlReply::{Done, Id, Rejected};

        if let ControlEntry::Init {
            cluster_id,
            profile,
            cluster_epoch,
            bootstrap,
        } = entry
        {
            if self.core.cluster.is_some() {
                return Ok(Rejected(Rejection::AlreadyInitialized));
            }
            if profile != self.profile.bits() {
                // Join checks keep this from happening; following on would diverge.
                return Err(ApplyError(format!(
                    "the cluster's profile bits are {profile:#04x}; this node runs {}",
                    self.profile
                )));
            }
            self.core.cluster = Some(ClusterInfo {
                cluster_id,
                profile,
                cluster_epoch,
            });
            self.core.ids.insert(bootstrap, bootstrap_id(cluster_epoch));
            self.core.active_proto = INITIAL_PROTO;
            return Ok(Done);
        }
        let Some(cluster) = &self.core.cluster else {
            return Ok(Rejected(Rejection::NotInitialized));
        };
        let ctx = ApplyContext {
            index,
            cluster_epoch: cluster.cluster_epoch,
        };
        Ok(match entry {
            ControlEntry::Init { .. } => unreachable!("handled above"),
            ControlEntry::AllocateId { process } => {
                if self.core.evicted.contains(&process) {
                    return Ok(Rejected(Rejection::Evicted));
                }
                if let Some(id) = self.core.ids.get(&process) {
                    return Ok(Id(*id));
                }
                let same_addr = |p: &ProcessId| p.addr == process.addr;
                if self
                    .core
                    .ids
                    .keys()
                    .any(|p| same_addr(p) && p.incarnation > process.incarnation)
                {
                    return Ok(Rejected(Rejection::Superseded));
                }
                // An older process at this address has exited: its id goes with it.
                self.core.ids.retain(|p, _| !same_addr(p));
                let id = ctx.unique_id();
                self.core.ids.insert(process, id);
                Id(id)
            }
            ControlEntry::Evict { process } => {
                self.core.ids.remove(&process);
                self.core.evicted.insert(process);
                Done
            }
            ControlEntry::SetProto { version } => {
                if version > self.core.active_proto {
                    self.core.active_proto = version;
                    Done
                } else {
                    Rejected(Rejection::StaleProto)
                }
            }
            ControlEntry::Ext { id, payload } => {
                let Some(ext) = self.extensions.get_mut(&id) else {
                    // Skipping it would let this replica diverge from those that apply it.
                    return Err(ApplyError(format!(
                        "an entry for extension {id:?}, which profile {} lacks",
                        self.profile
                    )));
                };
                ControlReply::Ext(ext.apply(&ctx, &payload)?)
            }
            ControlEntry::GrantLease {
                name,
                holder,
                ttl_ms,
                expected,
            } => {
                if !self.core.ids.contains_key(&holder) {
                    return Ok(Rejected(Rejection::UnknownProcess));
                }
                let current = self.core.leases.get(&name).map(|l| l.token);
                if current != expected {
                    return Ok(Rejected(Rejection::LeaseChanged));
                }
                let token = ctx.unique_id();
                self.core.leases.insert(
                    name,
                    LeaseRecord {
                        holder,
                        token,
                        ttl_ms,
                    },
                );
                ControlReply::Lease(token)
            }
            ControlEntry::ReleaseLease { name, token } => {
                if self.core.leases.get(&name).map(|l| l.token) != Some(token) {
                    return Ok(Rejected(Rejection::LeaseChanged));
                }
                self.core.leases.remove(&name);
                Done
            }
        })
    }
}

impl StateMachine for ControlState {
    type Snapshot = Encoded;

    fn apply(&mut self, index: u64, command: &[u8]) -> Result<Vec<u8>, ApplyError> {
        let entry = ControlEntry::decode(command)?;
        Ok(self.apply_entry(index, entry)?.encode())
    }

    fn snapshot(&self) -> Encoded {
        let snapshot = SnapshotV1 {
            format: SNAPSHOT_FORMAT,
            core: postcard::to_stdvec(&self.core).expect("core state encodes"),
            sections: self
                .extensions
                .values()
                .map(|ext| Section {
                    id: ext.id(),
                    format: ext.snapshot_format(),
                    bytes: ext.snapshot(),
                })
                .collect(),
        };
        Encoded(bytes::Bytes::from(
            postcard::to_stdvec(&snapshot).expect("snapshot encodes"),
        ))
    }

    fn restore(&mut self, snapshot: &Encoded) -> Result<(), ApplyError> {
        let bad = |e: postcard::Error| ApplyError(format!("undecodable control snapshot: {e}"));
        let snapshot: SnapshotV1 = postcard::from_bytes(&snapshot.0).map_err(bad)?;
        if snapshot.format != SNAPSHOT_FORMAT {
            return Err(ApplyError(format!(
                "control snapshot format {} is not {SNAPSHOT_FORMAT}",
                snapshot.format
            )));
        }
        let core: CoreState = postcard::from_bytes(&snapshot.core).map_err(bad)?;
        let restored: BTreeSet<ExtId> = snapshot.sections.iter().map(|s| s.id).collect();
        let registered: BTreeSet<ExtId> = self.extensions.keys().copied().collect();
        if restored != registered {
            return Err(ApplyError(format!(
                "the snapshot has sections for {restored:?}; this node runs {registered:?}"
            )));
        }
        for section in snapshot.sections {
            let ext = self.extensions.get_mut(&section.id).expect("checked above");
            ext.restore(section.format, &section.bytes)?;
        }
        self.core = core;
        Ok(())
    }
}
