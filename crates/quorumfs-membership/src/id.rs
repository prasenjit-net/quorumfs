use std::fmt;
use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

/// A node's membership identity: its gossip address, which process it is, and how many
/// times that process has renewed its identity after being declared down.
///
/// - `incarnation` changes only when the process starts: `max(wall-clock ms, seen + 1)`,
///   where `seen` is the highest incarnation any reachable seed has recorded for the address.
/// - `renewal` starts at 0 and only Foca's `renew()` increments it, after a false suspicion.
///
/// So a renewed node keeps its incarnation (and its RAM), while a restarted node gets a
/// higher incarnation, even if its wall clock stepped backwards.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NodeId {
    /// The gossip address peers send to.
    pub addr: SocketAddr,
    /// Chosen once per process start.
    pub incarnation: u64,
    /// Incremented by each renewal of this process's identity.
    pub renewal: u32,
}

/// One process lifetime: a [`NodeId`] without its renewal count.
///
/// Raft IDs, leases and memory reservations are keyed by this, so they survive a renewal
/// but not a restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ProcessId {
    /// The gossip address.
    pub addr: SocketAddr,
    /// Chosen once per process start.
    pub incarnation: u64,
}

impl NodeId {
    /// A fresh identity for a process that just started.
    pub fn new(addr: SocketAddr, incarnation: u64) -> Self {
        Self {
            addr,
            incarnation,
            renewal: 0,
        }
    }

    /// The process this identity belongs to.
    pub fn process(&self) -> ProcessId {
        ProcessId {
            addr: self.addr,
            incarnation: self.incarnation,
        }
    }

    /// A stand-in identity for a seed whose real identity is not known yet. Any real identity
    /// at the same address wins against it.
    pub(crate) fn placeholder(addr: SocketAddr) -> Self {
        Self::new(addr, 0)
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}#{}.{}", self.addr, self.incarnation, self.renewal)
    }
}

impl fmt::Display for ProcessId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}#{}", self.addr, self.incarnation)
    }
}

impl foca::Identity for NodeId {
    type Addr = SocketAddr;

    fn renew(&self) -> Option<Self> {
        Some(Self {
            renewal: self.renewal.checked_add(1)?,
            ..self.clone()
        })
    }

    fn addr(&self) -> SocketAddr {
        self.addr
    }

    fn win_addr_conflict(&self, other: &Self) -> bool {
        (self.incarnation, self.renewal) > (other.incarnation, other.renewal)
    }
}

#[cfg(test)]
mod tests {
    use foca::Identity;

    use super::*;

    fn id(incarnation: u64, renewal: u32) -> NodeId {
        NodeId {
            addr: "10.0.0.1:7946".parse().unwrap(),
            incarnation,
            renewal,
        }
    }

    #[test]
    fn a_renewal_wins_over_the_identity_it_replaces() {
        let original = id(1_000, 0);
        let renewed = original.renew().unwrap();
        assert_eq!(renewed.incarnation, original.incarnation);
        assert_eq!(renewed.renewal, 1);
        assert!(renewed.win_addr_conflict(&original));
        assert!(!original.win_addr_conflict(&renewed));
        assert_eq!(renewed.process(), original.process());
    }

    #[test]
    fn a_restart_wins_over_every_renewal_of_the_old_process() {
        let old = id(1_000, 7);
        let restarted = id(1_001, 0);
        assert!(restarted.win_addr_conflict(&old));
        assert!(!old.win_addr_conflict(&restarted));
        assert_ne!(restarted.process(), old.process());
    }

    #[test]
    fn conflicts_are_never_a_tie() {
        let a = id(5, 2);
        assert!(!a.win_addr_conflict(&a.clone()));
        for (x, y) in [(id(5, 2), id(5, 3)), (id(4, 9), id(5, 0))] {
            assert_ne!(x.win_addr_conflict(&y), y.win_addr_conflict(&x));
        }
    }

    #[test]
    fn renewal_stops_at_the_counter_limit() {
        assert_eq!(id(1, u32::MAX).renew(), None);
    }

    #[test]
    fn placeholders_lose_to_real_identities() {
        let seed = NodeId::placeholder("10.0.0.1:7946".parse().unwrap());
        assert!(id(1, 0).win_addr_conflict(&seed));
    }
}
