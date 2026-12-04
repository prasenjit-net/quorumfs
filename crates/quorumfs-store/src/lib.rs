//! The quorumfs store: the `Store` control extension and replicated namespaces
//! (`NamespaceTree`, sessions, fences, placement, repair, recovery, watches, sinks),
//! shared by the key-value store and volumes.
//!
//! Internal crate: use the `quorumfs` crate with the `kv` or `volumes` feature.

// Dependencies this crate builds on; they gain real uses in later milestones.
use quorumfs_control as _;
use quorumfs_raft as _;
