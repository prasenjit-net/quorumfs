use quorumfs_membership::{MembershipEvent, NodeId, NodeMeta};
use tokio::sync::broadcast::{self, error::RecvError};

/// A change in this node's view of the cluster.
///
/// Membership is a hint: it is eventually consistent. Leases and their fencing tokens, not
/// these events, decide who may act.
///
/// `#[non_exhaustive]`: enabling a feature or upgrading may add variants.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClusterEvent {
    /// This node joined: a peer knows it.
    Joined(NodeId),
    /// This node was declared down (a long pause, say), renewed its identity and rejoined.
    Rejoined {
        /// The identity that was declared down.
        old: NodeId,
        /// The renewed identity.
        new: NodeId,
    },
    /// No live peers are visible.
    Isolated,
    /// A peer is alive.
    NodeUp(NodeId),
    /// A peer was declared down.
    NodeDown(NodeId),
    /// A peer renewed its identity after a false suspicion: same process, same memory.
    NodeRenewed {
        /// The identity before the renewal.
        old: NodeId,
        /// The renewed identity.
        new: NodeId,
    },
    /// A peer restarted: a new process, with empty memory, at the same address.
    NodeRestarted {
        /// The previous process's identity.
        old: NodeId,
        /// The new process's identity.
        new: NodeId,
    },
    /// A peer published new metadata.
    NodeMeta(NodeId, NodeMeta),
    /// This subscriber fell behind and missed this many events. Re-read
    /// [`Cluster::members`](crate::Cluster::members) to resynchronize.
    Missed(u64),
}

impl ClusterEvent {
    /// The public form of a membership event; `None` for events not exposed (yet).
    fn from_membership(e: MembershipEvent) -> Option<Self> {
        Some(match e {
            MembershipEvent::Joined(id) => ClusterEvent::Joined(id),
            MembershipEvent::Rejoined { old, new } => ClusterEvent::Rejoined { old, new },
            MembershipEvent::Isolated => ClusterEvent::Isolated,
            MembershipEvent::NodeUp(id) => ClusterEvent::NodeUp(id),
            MembershipEvent::NodeDown(id) => ClusterEvent::NodeDown(id),
            MembershipEvent::NodeRenewed { old, new } => ClusterEvent::NodeRenewed { old, new },
            MembershipEvent::NodeRestarted { old, new } => ClusterEvent::NodeRestarted { old, new },
            MembershipEvent::MetaUpdated(id, meta) => ClusterEvent::NodeMeta(id, meta),
            _ => return None,
        })
    }
}

/// A subscription to [`ClusterEvent`]s, from [`Cluster::events`](crate::Cluster::events).
#[derive(Debug)]
pub struct Events {
    rx: broadcast::Receiver<MembershipEvent>,
}

impl Events {
    pub(crate) fn new(rx: broadcast::Receiver<MembershipEvent>) -> Self {
        Self { rx }
    }

    /// The next event, or `None` once the cluster has shut down.
    pub async fn next(&mut self) -> Option<ClusterEvent> {
        loop {
            match self.rx.recv().await {
                Ok(event) => {
                    if let Some(event) = ClusterEvent::from_membership(event) {
                        return Some(event);
                    }
                }
                Err(RecvError::Lagged(n)) => return Some(ClusterEvent::Missed(n)),
                Err(RecvError::Closed) => return None,
            }
        }
    }
}
