//! Shared Raft plumbing for quorumfs: the in-memory log store, the QUIC `RaftNetworkV2`,
//! the `GroupRouter` and snapshot streaming, generic over the state machine.
//!
//! Internal crate: use the `quorumfs` crate instead.

// Dependencies this crate builds on; they gain real uses in later milestones.
use openraft as _;
use quorumfs_transport as _;
