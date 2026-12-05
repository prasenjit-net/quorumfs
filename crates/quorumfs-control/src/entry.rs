use quorumfs_membership::ProcessId;
use quorumfs_raft::{ApplyError, RaftNodeId};
use serde::{Deserialize, Serialize};

/// An extension's fixed id, never reused: it tags the extension's control entries and its
/// snapshot section.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ExtId(pub u16);

impl ExtId {
    /// The replicated store, shared by `kv` and `volumes`.
    pub const STORE: ExtId = ExtId(1);
    /// The distributed cache.
    pub const CACHE: ExtId = ExtId(2);
}

/// A control-group log entry.
///
/// Encoded with postcard, which isn't self-describing: variants are append-only, and an
/// existing variant never changes shape. New core entries go at the end; extensions put
/// theirs in [`ControlEntry::Ext`], whose payload each extension encodes itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ControlEntry {
    /// The first entry of a cluster, written by the bootstrap node.
    Init {
        /// The cluster id.
        cluster_id: String,
        /// The cluster's profile, as extension bits.
        profile: u8,
        /// Bumped by each forced recovery; the top bits of every id.
        cluster_epoch: u64,
        /// The bootstrap process, which takes Raft id `cluster_epoch << 48`.
        bootstrap: ProcessId,
    },
    /// Give `process` a Raft node id, or return the one it has.
    AllocateId {
        /// The process asking.
        process: ProcessId,
    },
    /// Never give `process` an id or a lease again.
    Evict {
        /// The process to evict.
        process: ProcessId,
    },
    /// Raise the active wire protocol version.
    SetProto {
        /// The new version; ignored unless above the current one.
        version: u16,
    },
    /// An extension's entry, applied by the extension registered under `id`.
    Ext {
        /// The extension.
        id: ExtId,
        /// The extension's own encoding.
        payload: Vec<u8>,
    },
    /// Grant lease `name` to `holder`, if its current token is still `expected`
    /// (compare-and-set). The new token is `(cluster_epoch << 48) | index`.
    GrantLease {
        /// The lease name.
        name: String,
        /// The process that gets it.
        holder: ProcessId,
        /// Its time to live, in milliseconds.
        ttl_ms: u64,
        /// The token the proposer saw: `None` if the lease was free.
        expected: Option<u64>,
    },
    /// Free lease `name`, if `token` is still its current token.
    ReleaseLease {
        /// The lease name.
        name: String,
        /// The token being released.
        token: u64,
    },
}

impl ControlEntry {
    /// The log encoding.
    pub fn encode(&self) -> Vec<u8> {
        postcard::to_stdvec(self).expect("control entries encode")
    }

    /// Decode a log entry. A failure is fatal: replicas must not skip entries.
    pub fn decode(bytes: &[u8]) -> Result<Self, ApplyError> {
        postcard::from_bytes(bytes)
            .map_err(|e| ApplyError(format!("undecodable control entry: {e}")))
    }
}

/// What applying a [`ControlEntry`] returned.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ControlReply {
    /// Applied.
    Done,
    /// The process's Raft node id.
    Id(RaftNodeId),
    /// Not applied: its preconditions no longer hold. Every replica refuses it alike.
    Rejected(Rejection),
    /// An extension's reply, in its own encoding.
    Ext(Vec<u8>),
    /// A lease was granted with this fencing token.
    Lease(u64),
}

impl ControlReply {
    /// The log encoding of the reply.
    pub fn encode(&self) -> Vec<u8> {
        postcard::to_stdvec(self).expect("control replies encode")
    }

    /// Decode a reply returned by a write.
    pub fn decode(bytes: &[u8]) -> Result<Self, ApplyError> {
        postcard::from_bytes(bytes)
            .map_err(|e| ApplyError(format!("undecodable control reply: {e}")))
    }
}

/// Why an entry was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum Rejection {
    /// No `Init` entry yet.
    #[error("the cluster isn't initialized yet")]
    NotInitialized,
    /// A second `Init`.
    #[error("the cluster is already initialized")]
    AlreadyInitialized,
    /// The process was evicted.
    #[error("the process was evicted")]
    Evicted,
    /// A later process at the same address already has an id: this one has exited.
    #[error("a newer process at this address has an id")]
    Superseded,
    /// `SetProto` to a version not above the active one.
    #[error("the protocol version is already at least that")]
    StaleProto,
    /// A lease's token is no longer the one the entry expected.
    #[error("the lease changed hands")]
    LeaseChanged,
    /// The entry names a process with no Raft id.
    #[error("unknown process")]
    UnknownProcess,
}
