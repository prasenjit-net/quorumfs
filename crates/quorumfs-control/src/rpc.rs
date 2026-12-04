//! Control RPCs: requests any node sends to the control leader. Not log entries: they ride
//! the transport's [`CONTROL_SERVICE`], and the leader turns them into writes or answers
//! them from volatile state.

use std::net::SocketAddr;

use quorumfs_membership::ProcessId;
use quorumfs_raft::RaftNodeId;
use quorumfs_transport::ServiceId;
use serde::{Deserialize, Serialize};

/// The transport service the control leader answers on.
pub const CONTROL_SERVICE: ServiceId = ServiceId(2);

/// A request to the control leader. Variants are append-only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Request {
    /// Allocate (or return) this process's Raft node id.
    AllocateId { process: ProcessId },
    /// Renew this process's node lease.
    RenewLease { process: ProcessId },
    /// Take this process out of the control group: replace it if it is a voter. Answered
    /// `Retry` until done.
    Leave { process: ProcessId, shrink: bool },
    /// End this process's node lease now.
    ReleaseLease { process: ProcessId },
    /// Grant lease `name` to this process, with a new token, once no other process holds it.
    Lead {
        process: ProcessId,
        name: String,
        ttl_ms: u64,
    },
    /// Renew lease `name`, held by this process under `token`.
    RenewNamed {
        process: ProcessId,
        name: String,
        token: u64,
    },
    /// Release lease `name`, held by this process under `token`.
    Release {
        process: ProcessId,
        name: String,
        token: u64,
    },
}

/// The control leader's answer. Variants are append-only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Response {
    Id(RaftNodeId),
    Renewed,
    Left,
    Released,
    /// Not the leader; ask `leader`, if known.
    NotLeader {
        leader: Option<SocketAddr>,
    },
    /// Refused for good, with the reason.
    Rejected(String),
    /// Not done yet, or not possible right now: ask again.
    Retry(String),
    /// The lease was granted under this token.
    Granted(u64),
    /// Another process holds the lease; ask again in about this long.
    Taken {
        retry_after_ms: u64,
    },
}

impl Request {
    pub(crate) fn encode(&self) -> Vec<u8> {
        postcard::to_stdvec(self).expect("control requests encode")
    }
}

impl Response {
    pub(crate) fn encode(&self) -> Vec<u8> {
        postcard::to_stdvec(self).expect("control responses encode")
    }
}
