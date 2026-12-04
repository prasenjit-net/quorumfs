//! Shared Raft plumbing for quorumfs, generic over the state machine.
//!
//! - One Raft type config, [`GroupConfig`], for every group: commands and replies are opaque
//!   bytes that each group's [`StateMachine`] encodes and decodes itself.
//! - [`MemLogStore`]: the in-memory log.
//! - [`GroupStore`]: adapts a [`StateMachine`] to openraft. Snapshots are the state
//!   machine's own cheap handles ([`SnapshotData`]), streamed to peers as records.
//! - The network: Raft RPCs over the node's [`Transport`](quorumfs_transport::Transport),
//!   tagged with a [`GroupId`], and the [`GroupRouter`] that dispatches them on arrival.
//! - [`Group`]: one running Raft group, with the calls the rest of quorumfs needs.
//!
//! openraft's own types stay inside this crate, so an upgrade touches one crate.
//!
//! Internal crate: use the `quorumfs` crate instead.

mod group;
mod log_store;
mod network;
mod state_machine;

use std::fmt;

use serde::{Deserialize, Serialize};

pub use group::{Group, GroupError, GroupSettings, GroupStatus};
pub use log_store::MemLogStore;
pub use network::{GroupRouter, RAFT_SERVICE, RaftNetwork};
pub use state_machine::{
    ApplyError, Encoded, EncodedBuilder, GroupStore, SnapshotBuilder, SnapshotData, StateMachine,
};

/// A Raft node ID: one process's log in one group, never reused. Allocated by the control
/// group as `(cluster_epoch << 48) | index`.
pub type RaftNodeId = u64;

/// Which Raft group a message belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum GroupId {
    /// The control group.
    Control,
    /// A replicated namespace, at an epoch that force-recovery bumps.
    Namespace {
        /// The namespace's id.
        id: u64,
        /// The namespace's epoch.
        epoch: u64,
    },
}

/// A replicated command: bytes that the group's state machine decodes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command(pub Vec<u8>);

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "command({} bytes)", self.0.len())
    }
}

/// What applying a command returned: bytes that the group's state machine encoded.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reply(pub Vec<u8>);

openraft::declare_raft_types!(
    /// The Raft type config every quorumfs group uses. Defaults apply otherwise: `u64` node
    /// ids, `leader_id_adv` leader ids, majority membership, tokio.
    pub GroupConfig:
        D = Command,
        R = Reply,
        NodeId = RaftNodeId,
        Node = openraft::BasicNode,
);

pub(crate) type LogId = openraft::alias::LogIdOf<GroupConfig>;
pub(crate) type Vote = openraft::alias::VoteOf<GroupConfig>;
pub(crate) type Entry = <GroupConfig as openraft::RaftTypeConfig>::Entry;
pub(crate) type StoredMembership = openraft::alias::StoredMembershipOf<GroupConfig>;
pub(crate) type SnapshotMeta = openraft::alias::SnapshotMetaOf<GroupConfig>;
pub(crate) type Snapshot<D> = openraft::alias::SnapshotOf<GroupConfig, D>;
