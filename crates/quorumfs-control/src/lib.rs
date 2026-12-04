//! The quorumfs control group: `ControlState`, the extension registry and the internal
//! `ControlExtension` trait, Raft ID allocation, node leases and named leases.
//!
//! Internal crate: use the `quorumfs` crate instead.

// Dependencies this crate builds on; they gain real uses in later milestones.
use quorumfs_membership as _;
use quorumfs_raft as _;
