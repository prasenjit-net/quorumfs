//! The quorumfs cache: the `Cache` control extension, the partition table, in-sync
//! replication from primaries to backups, failover, rebalancing, eviction and the near cache.
//!
//! Internal crate: use the `quorumfs` crate with the `cache` feature.

// Dependencies this crate builds on; they gain real uses in later milestones.
use quorumfs_control as _;
