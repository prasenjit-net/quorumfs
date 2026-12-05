//! Store traffic: commands and reads to namespace replicas, and requests to the control
//! leader. Encoded with postcard; variants are append-only.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use bytes::Bytes;
use quorumfs_membership::ProcessId;
use quorumfs_raft::RaftNodeId;
use quorumfs_transport::ServiceId;
use serde::{Deserialize, Serialize};

use crate::config::{NamespaceKind, NamespaceSpec, ReadMode, Recovery, StoreError, Version};
use crate::state::{NamespaceRecord, StoreEntryReply, StoreTable};
use crate::tree::{StoreReply, WatchEvent};

/// The transport service store traffic uses.
pub const STORE_SERVICE: ServiceId = ServiceId(5);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Request {
    /// The control leader's store state, unless its generation is `have`.
    Table { have: u64 },
    /// A change for the control leader to make.
    Leader(LeaderRequest),
    /// An encoded [`Command`](crate::Command) for namespace `ns`'s leader.
    Write { ns: u64, epoch: u64, command: Bytes },
    /// Read one key.
    Get {
        ns: u64,
        epoch: u64,
        key: Bytes,
        mode: ReadMode,
    },
    /// Read a page of keys under `prefix`, after `after`.
    Scan {
        ns: u64,
        epoch: u64,
        prefix: Bytes,
        after: Option<Bytes>,
        limit: u32,
        mode: ReadMode,
    },
    /// How far this node's replica of a namespace got: for picking a survivor.
    Survivor { ns: u64, epoch: u64 },
    /// Read a page of keys from `start` (inclusive) to `end` (exclusive), after `after`.
    Range {
        ns: u64,
        epoch: u64,
        start: Bytes,
        end: Option<Bytes>,
        after: Option<Bytes>,
        limit: u32,
        mode: ReadMode,
    },
    /// The changes under `prefix` after revision `after`, waiting up to `wait_ms` for one
    /// if there are none yet. With no `after`, just the replica's revision.
    Watch {
        ns: u64,
        epoch: u64,
        prefix: Bytes,
        after: Option<u64>,
        wait_ms: u64,
    },
    /// Read up to `len` bytes of a key's value from `offset`.
    Read {
        ns: u64,
        epoch: u64,
        key: Bytes,
        offset: u64,
        len: u64,
        mode: ReadMode,
    },
    /// List up to `limit` keys under `prefix`, after `after`, without their values.
    List {
        ns: u64,
        epoch: u64,
        prefix: Bytes,
        after: Option<Bytes>,
        limit: u32,
        mode: ReadMode,
    },
}

/// A piece of a value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Piece {
    pub(crate) data: Bytes,
    pub(crate) version: Version,
    /// The whole value's length.
    pub(crate) len: u64,
}

/// A listed key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyInfo {
    /// The key.
    pub key: Bytes,
    /// Its version.
    pub version: Version,
    /// Its value's length in bytes.
    pub len: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum LeaderRequest {
    Register {
        process: ProcessId,
        bytes: u64,
    },
    Create {
        name: String,
        kind: NamespaceKind,
        spec: NamespaceSpec,
    },
    Delete {
        name: String,
    },
    /// From a namespace's leader: its group's voters, after a membership change.
    Finish {
        name: String,
        version: u64,
        voters: BTreeSet<RaftNodeId>,
    },
    Drain {
        process: ProcessId,
        shrink: bool,
        draining: bool,
    },
    Recover {
        name: String,
    },
    /// After a forced control recovery: a record this node knew that the table lacks or
    /// holds older.
    Adopt {
        name: String,
        record: NamespaceRecord,
    },
    /// Create namespace `name` from its snapshot in the sink.
    Restore {
        name: String,
    },
}

/// The control leader's answer to a [`LeaderRequest`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum LeaderReply {
    Entry(StoreEntryReply),
    /// Too few nodes have room for the namespace's replicas.
    NotEnoughReplicas,
    Recovered(Recovery),
    RecoveryRefused(String),
}

/// One entry of a scanned page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanEntry {
    /// The key.
    pub key: Bytes,
    /// The value.
    pub value: Bytes,
    /// The key's version.
    pub version: Version,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Response {
    Table(Option<Box<StoreTable>>),
    Leader(Box<LeaderReply>),
    /// Not the leader (of the control group, or of the namespace); ask `leader`, if known.
    NotLeader {
        leader: Option<SocketAddr>,
    },
    /// This node holds no replica of the namespace at that epoch.
    NotHosted,
    Written(StoreReply),
    Value {
        found: Option<(Bytes, Version)>,
        revision: u64,
    },
    Page {
        entries: Vec<ScanEntry>,
        more: bool,
        revision: u64,
    },
    /// Try again shortly.
    Unavailable(String),
    /// Refused for good.
    Failed(StoreError),
    /// A replica's progress: the last entry in its log, and the last it applied.
    Survivor {
        last_log: Option<u64>,
        applied: Option<u64>,
    },
    /// Changes for a watch, complete through `through`; or, if `resync`, none: the
    /// replica no longer holds them, and `through` is its revision.
    Events {
        epoch: u64,
        events: Vec<WatchEvent>,
        through: u64,
        resync: bool,
    },
    /// A piece of a value, if the key is present.
    Piece {
        found: Option<Piece>,
        revision: u64,
    },
    /// Listed keys.
    Keys {
        keys: Vec<KeyInfo>,
        more: bool,
        revision: u64,
    },
}

impl Request {
    /// Address the request to the namespace's group at `epoch`.
    pub(crate) fn set_epoch(&mut self, to: u64) {
        match self {
            Request::Write { epoch, .. }
            | Request::Get { epoch, .. }
            | Request::Scan { epoch, .. }
            | Request::Survivor { epoch, .. }
            | Request::Range { epoch, .. }
            | Request::Watch { epoch, .. }
            | Request::Read { epoch, .. }
            | Request::List { epoch, .. } => *epoch = to,
            Request::Table { .. } | Request::Leader(_) => {}
        }
    }

    pub(crate) fn encode(&self) -> Bytes {
        Bytes::from(postcard::to_stdvec(self).expect("store requests encode"))
    }

    /// How long the serving node may hold the request before answering.
    pub(crate) fn wait(&self) -> std::time::Duration {
        match self {
            Request::Watch { wait_ms, .. } => std::time::Duration::from_millis(*wait_ms),
            _ => std::time::Duration::ZERO,
        }
    }
}

impl Response {
    pub(crate) fn encode(&self) -> Bytes {
        Bytes::from(postcard::to_stdvec(self).expect("store responses encode"))
    }
}
