//! The quorumfs store: the `Store` control extension and replicated namespaces, shared by
//! the key-value store and volumes.
//!
//! - [`NamespaceTree`]: a namespace's state machine. An ordered map from keys to chunked
//!   values, the session table that applies a retried command once, and the fence table.
//!   Snapshots are O(1) clones, streamed to peers as records.
//! - [`StoreState`]: the store's part of the control group. Namespace records, node
//!   budgets and the reservations replicas hold.
//! - [`StoreNode`]: a node's store service. It hosts the replicas placed on the node,
//!   routes commands and reads to a node that can serve them, and runs placement while
//!   the node leads the control group.
//! - [`Namespace`]: a handle on one namespace, for the KV and volume APIs.
//!
//! Internal crate: use the `quorumfs` crate with the `kv` or `volumes` feature.

mod config;
mod node;
mod placement;
mod state;
mod tree;
mod wire;

pub use config::{
    MAX_KEY_BYTES, MAX_WRITE_BYTES, NamespaceKind, NamespaceSpec, ReadMode, StoreError, Version,
};
pub use node::{Namespace, ScanPage, StoreNode, StoreNodeSettings};
pub use placement::{Candidate, place};
pub use state::{
    NamespaceRecord, StoreEntry, StoreEntryReply, StoreRefusal, StoreState, StoreTable,
};
pub use tree::{
    ClientId, Command, MAX_CHUNKS, NamespaceTree, Outcome, Refusal, StoreOp, StoreReply,
    TreeBuilder, TreeLimits, TreeSnapshot, Value, valid_key,
};
pub use wire::{STORE_SERVICE, ScanEntry};
