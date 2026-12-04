//! The quorumfs key-value API over store namespaces: keys, transactions and `KvEvent`.
//!
//! Internal crate: use the `quorumfs` crate with the `kv` feature.

// Dependencies this crate builds on; they gain real uses in later milestones.
use quorumfs_store as _;
