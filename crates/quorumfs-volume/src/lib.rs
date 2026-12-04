//! The quorumfs file API over store namespaces: path rules, `FileContent` and `FsEvent`.
//!
//! Internal crate: use the `quorumfs` crate with the `volumes` feature.

// Dependencies this crate builds on; they gain real uses in later milestones.
use quorumfs_store as _;
