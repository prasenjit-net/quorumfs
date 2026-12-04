//! Store traffic: commands and reads to namespace replicas, and requests to the control
//! leader. Encoded with postcard; variants are append-only.

use std::net::SocketAddr;

use bytes::Bytes;
use quorumfs_membership::ProcessId;
use quorumfs_transport::ServiceId;
use serde::{Deserialize, Serialize};

use crate::config::{NamespaceKind, NamespaceSpec, ReadMode, StoreError, Version};
use crate::state::{StoreEntryReply, StoreTable};
use crate::tree::StoreReply;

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
}

/// The control leader's answer to a [`LeaderRequest`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum LeaderReply {
    Entry(StoreEntryReply),
    /// Too few nodes have room for the namespace's replicas.
    NotEnoughReplicas,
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
    Leader(LeaderReply),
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
}

impl Request {
    pub(crate) fn encode(&self) -> Bytes {
        Bytes::from(postcard::to_stdvec(self).expect("store requests encode"))
    }
}

impl Response {
    pub(crate) fn encode(&self) -> Bytes {
        Bytes::from(postcard::to_stdvec(self).expect("store responses encode"))
    }
}
