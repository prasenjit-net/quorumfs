//! The quorumfs store: the `Store` control extension and replicated namespaces, shared by
//! the key-value store and volumes.
//!
//! - [`NamespaceTree`]: a namespace's state machine. An ordered map from keys to chunked
//!   values, the session table that applies a retried command once, and the fence table.
//!   Snapshots are O(1) clones, streamed to peers as records.
//! - [`StoreState`]: the store's part of the control group. Namespace records, node
//!   budgets and the reservations replicas hold.
//! - [`StoreNode`]: a node's store service. It hosts the replicas placed on the node,
//!   routes commands and reads to a node that can serve them, and makes membership
//!   changes to the groups it leads. While the node leads the control group, it places
//!   namespaces, replaces lost replicas and runs forced recovery.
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
    MAX_KEY_BYTES, MAX_WRITE_BYTES, NamespaceKind, NamespaceSpec, ReadMode, Recovery, StoreError,
    Version,
};
pub use node::{
    ChangeItem, Changes, ListPage, Namespace, ScanPage, StoreNode, StoreNodeSettings, ValueRead,
    WATCH_WAIT, WatchPage,
};
pub use placement::{Candidate, place, replacement};
pub use state::{
    NamespaceRecord, StoreEntry, StoreEntryReply, StoreRefusal, StoreState, StoreTable, VoterChange,
};
pub use tree::{
    Change, ClientId, Cmp, Command, Compare, MAX_CHUNKS, NamespaceTree, Outcome, Refusal, Replay,
    StoreOp, StoreReply, TreeBuilder, TreeLimits, TreeSnapshot, TxnOp, TxnResponse, Value,
    WatchEvent, valid_key, valid_path,
};
pub use wire::{KeyInfo, STORE_SERVICE, ScanEntry};
