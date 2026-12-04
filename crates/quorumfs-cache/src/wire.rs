//! Cache traffic: commands to primaries, replication to backups, and requests to the control
//! leader. Encoded with postcard; variants are append-only.

use quorumfs_membership::ProcessId;
use quorumfs_transport::ServiceId;
use serde::{Deserialize, Serialize};

use crate::config::{CacheError, CacheSpec, CacheVersion};
use crate::data::{Change, Snapshot, WriteOp, WriteResult};
use crate::state::{CacheReply, CacheTable, TableOp};

/// The transport service cache traffic uses.
pub const CACHE_SERVICE: ServiceId = ServiceId(3);

/// The transport service near-cache invalidations use, apart from the rest so they can be
/// shed first.
pub const NEAR_SERVICE: ServiceId = ServiceId(4);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Request {
    /// A write, sent to the partition's primary.
    Write {
        cache: u64,
        partition: u32,
        client: u64,
        seq: u64,
        op: WriteOp,
    },
    /// A read: from the primary if `primary`, else from whatever copy receives it.
    Read {
        cache: u64,
        partition: u32,
        key: Vec<u8>,
        primary: bool,
    },
    /// Changes from a primary to a following backup, in `lsn` order within a tenure.
    Replicate {
        partition: u32,
        epoch: u64,
        primary: ProcessId,
        tenure: u64,
        lsn: u64,
        changes: Vec<Change>,
    },
    /// A primary's whole copy, for a backup to start following from `lsn`.
    Sync {
        partition: u32,
        epoch: u64,
        primary: ProcessId,
        tenure: u64,
        lsn: u64,
        lineage: u64,
        snapshot: Snapshot,
    },
    /// The control leader's cache state, unless its generation is `have`.
    Table { have: u64 },
    /// A change for the control leader to write.
    Leader(LeaderRequest),
    /// A primary read for `reader`'s near cache, which subscribes it to the partition's
    /// invalidations for `subscribe_ms`.
    NearRead {
        cache: u64,
        partition: u32,
        key: Vec<u8>,
        reader: ProcessId,
        subscribe_ms: u64,
    },
    /// Keys a primary changed, for the near caches subscribed to the partition. Sent on
    /// [`NEAR_SERVICE`].
    Invalidate {
        partition: u32,
        epoch: u64,
        keys: Vec<(u64, Vec<u8>)>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum LeaderRequest {
    Register { process: ProcessId, bytes: u64 },
    Table(Vec<TableOp>),
    Create { name: String, spec: CacheSpec },
    Delete { name: String },
    Drain { process: ProcessId, draining: bool },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Response {
    Written(WriteResult),
    Value(Option<(Vec<u8>, CacheVersion)>),
    /// This node doesn't serve that partition (as asked) at the epoch it knows.
    NotOwner {
        epoch: u64,
    },
    /// Try again shortly.
    Unavailable(String),
    /// Refused for good.
    Failed(CacheError),
    Acked,
    /// The backup can't apply that from where it is: send it the whole copy.
    NeedSync,
    Table(Option<Box<CacheTable>>),
    Leader(CacheReply),
    /// Not the control leader; ask `leader`, if known.
    NotLeader {
        leader: Option<std::net::SocketAddr>,
    },
    /// A near read's result, and the partition epoch it was read at.
    NearValue {
        found: Option<(Vec<u8>, CacheVersion)>,
        epoch: u64,
    },
}

impl Request {
    pub(crate) fn encode(&self) -> Vec<u8> {
        postcard::to_stdvec(self).expect("cache requests encode")
    }
}

impl Response {
    pub(crate) fn encode(&self) -> Vec<u8> {
        postcard::to_stdvec(self).expect("cache responses encode")
    }
}
