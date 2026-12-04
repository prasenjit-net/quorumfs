use crate::{NodeId, NodeMeta};

/// A change in this node's view of the cluster.
///
/// Membership is a hint: Foca's view is eventually consistent, and Raft membership, the
/// partition table and node leases decide ownership.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MembershipEvent {
    /// This node is known to the cluster (Foca's `Active`, first time only).
    Joined(NodeId),
    /// This node was declared down, renewed its identity and rejoined. Same process, same RAM.
    Rejoined {
        /// The identity that was declared down.
        old: NodeId,
        /// The renewed identity.
        new: NodeId,
    },
    /// No live peers are visible (Foca's `Idle`).
    Isolated,
    /// A peer is alive.
    NodeUp(NodeId),
    /// A peer was declared down.
    NodeDown(NodeId),
    /// A peer renewed its identity after a false suspicion: same process, same RAM.
    NodeRenewed {
        /// The identity before the renewal.
        old: NodeId,
        /// The renewed identity.
        new: NodeId,
    },
    /// A peer's address now belongs to a new process: the old one restarted with empty RAM.
    NodeRestarted {
        /// The previous process's identity.
        old: NodeId,
        /// The new process's identity.
        new: NodeId,
    },
    /// A peer published new metadata.
    MetaUpdated(NodeId, NodeMeta),
}

/// A live peer, as seen by this node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    /// Its current identity.
    pub id: NodeId,
    /// Its metadata, once received.
    pub meta: Option<NodeMeta>,
}
