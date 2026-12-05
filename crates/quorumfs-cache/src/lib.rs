//! The quorumfs cache: the `Cache` control extension, the partition table, in-sync
//! replication from primaries to backups, failover and eviction.
//!
//! Internal crate: use the `quorumfs` crate with the `cache` feature.

mod client;
mod config;
mod data;
mod hash;
mod near;
mod node;
mod placement;
mod state;
mod wire;

pub use client::{CacheEntry, CacheHandle};
pub use node::{CacheNode, CacheNodeSettings, DRAIN_STALL, MemoryUse};
pub use wire::{CACHE_SERVICE, NEAR_SERVICE};

pub use config::{CacheError, CacheRead, CacheSpec, CacheVersion, MAX_KEY, NearSpec};
pub use data::{WriteOp, WriteResult};
pub use hash::{PARTITION_SEED, partition_of};
pub use state::{
    CacheOp, CacheRecord, CacheReply, CacheState, CacheTable, Joining, PartitionInfo, Refusal,
    TableOp,
};
