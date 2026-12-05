use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use foca::{BroadcastHandler, Invalidates};
use serde::{Deserialize, Serialize};

use crate::{NodeId, Profile};

/// The largest encoded [`NodeMeta`] broadcast, so it fits in one datagram with Foca's own
/// messages.
pub const MAX_META_BYTES: usize = 512;

/// The wire protocol versions a node supports, inclusive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtoRange {
    /// Oldest supported version.
    pub min: u16,
    /// Newest supported version.
    pub max: u16,
}

impl ProtoRange {
    /// What this build speaks. Version 2 adds forced control recovery, snapshot-sink
    /// restores and the control snapshot format that records recoveries; a cluster moves to
    /// it once every member speaks it.
    pub const CURRENT: ProtoRange = ProtoRange { min: 1, max: 2 };

    /// Whether `version` is in the range.
    pub fn contains(&self, version: u16) -> bool {
        (self.min..=self.max).contains(&version)
    }
}

/// What a node tells the cluster about itself, by gossip.
///
/// Kept small: it rides along with Foca's messages. The core fields are fixed; each
/// extension adds its own opaque section, keyed by its extension id. The cluster id is not
/// repeated here, because every gossip datagram already carries it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeMeta {
    /// Where the node's QUIC transport listens (Raft and cache traffic).
    pub data_addr: SocketAddr,
    /// App-supplied tags, such as `zone`.
    pub tags: BTreeMap<String, String>,
    /// The node's profile.
    pub profile: Profile,
    /// The wire protocol versions the node supports.
    pub proto: ProtoRange,
    /// Per-extension sections, keyed by extension id.
    pub sections: BTreeMap<u16, Vec<u8>>,
    /// This process's Raft node id, once the control group has allocated one. Peers find
    /// control members by it.
    pub raft_id: Option<u64>,
}

impl NodeMeta {
    /// Metadata with no tags and no extension sections.
    pub fn new(data_addr: SocketAddr, profile: Profile) -> Self {
        Self {
            data_addr,
            tags: BTreeMap::new(),
            profile,
            proto: ProtoRange::CURRENT,
            sections: BTreeMap::new(),
            raft_id: None,
        }
    }

    /// The `zone` tag, used to spread replicas.
    pub fn zone(&self) -> Option<&str> {
        self.tags.get("zone").map(String::as_str)
    }
}

/// A node's metadata as gossiped: who it is about, and a version that only grows within one
/// process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MetaBroadcast {
    pub(crate) node: NodeId,
    pub(crate) version: u64,
    pub(crate) meta: NodeMeta,
}

impl MetaBroadcast {
    pub(crate) fn encode(&self) -> Vec<u8> {
        postcard::to_stdvec(self).expect("metadata encodes")
    }

    pub(crate) fn decode(data: &[u8]) -> Option<Self> {
        postcard::from_bytes(data).ok()
    }

    fn order(&self) -> (u64, u64) {
        (self.node.incarnation, self.version)
    }
}

/// The newest metadata known for each address.
#[derive(Debug, Default)]
pub(crate) struct MetaTable {
    entries: HashMap<SocketAddr, MetaBroadcast>,
    changed: Vec<(NodeId, NodeMeta)>,
}

impl MetaTable {
    /// Keep `b` if it is newer than what we have. Returns whether it was.
    pub(crate) fn offer(&mut self, b: MetaBroadcast) -> bool {
        let newer = self
            .entries
            .get(&b.node.addr)
            .is_none_or(|cur| b.order() > cur.order());
        if newer {
            self.changed.push((b.node.clone(), b.meta.clone()));
            self.entries.insert(b.node.addr, b);
        }
        newer
    }

    /// Metadata for `id`'s process, if known.
    pub(crate) fn get(&self, id: &NodeId) -> Option<&NodeMeta> {
        self.entries
            .get(&id.addr)
            .filter(|b| b.node.incarnation == id.incarnation)
            .map(|b| &b.meta)
    }

    /// Metadata accepted since the last call.
    pub(crate) fn take_changes(&mut self) -> Vec<(NodeId, NodeMeta)> {
        std::mem::take(&mut self.changed)
    }
}

/// Foca's dissemination key for a metadata broadcast.
#[derive(Debug)]
pub(crate) struct MetaKey {
    addr: SocketAddr,
    order: (u64, u64),
}

impl Invalidates for MetaKey {
    fn invalidates(&self, other: &Self) -> bool {
        self.addr == other.addr && self.order >= other.order
    }
}

/// Foca hands every metadata broadcast it receives to this handler.
pub(crate) struct MetaHandler {
    pub(crate) table: Arc<Mutex<MetaTable>>,
}

/// A metadata broadcast that didn't decode.
#[derive(Debug, thiserror::Error)]
#[error("undecodable node metadata")]
pub(crate) struct BadMeta;

impl BroadcastHandler<NodeId> for MetaHandler {
    type Key = MetaKey;
    type Error = BadMeta;

    fn receive_item(
        &mut self,
        data: &[u8],
        _sender: Option<&NodeId>,
    ) -> Result<Option<MetaKey>, BadMeta> {
        let b = MetaBroadcast::decode(data).ok_or(BadMeta)?;
        let key = MetaKey {
            addr: b.node.addr,
            order: b.order(),
        };
        let newer = self.table.lock().expect("meta table lock").offer(b);
        Ok(newer.then_some(key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn broadcast(incarnation: u64, version: u64) -> MetaBroadcast {
        let addr: SocketAddr = "10.0.0.1:7946".parse().unwrap();
        MetaBroadcast {
            node: NodeId::new(addr, incarnation),
            version,
            meta: NodeMeta::new("10.0.0.1:7947".parse().unwrap(), Profile::CORE),
        }
    }

    #[test]
    fn newer_metadata_replaces_older() {
        let mut table = MetaTable::default();
        assert!(table.offer(broadcast(5, 1)));
        assert!(!table.offer(broadcast(5, 1)), "same version is not news");
        assert!(table.offer(broadcast(5, 2)));
        assert!(!table.offer(broadcast(4, 9)), "an older process never wins");
        assert!(table.offer(broadcast(6, 1)), "a restart always wins");
        assert_eq!(table.take_changes().len(), 3);
        assert!(table.get(&broadcast(6, 0).node).is_some());
        assert!(table.get(&broadcast(5, 0).node).is_none());
    }

    #[test]
    fn a_typical_broadcast_fits() {
        let mut b = broadcast(1_800_000_000_000, 3);
        b.meta.tags.insert("zone".into(), "us-west-2a".into());
        b.meta.sections.insert(2, vec![0; 64]);
        assert!(b.encode().len() < MAX_META_BYTES);
        assert_eq!(MetaBroadcast::decode(&b.encode()), Some(b));
    }
}
