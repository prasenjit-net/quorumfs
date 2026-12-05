use std::time::Duration;

use serde::{Deserialize, Serialize};

/// The longest key, in bytes.
pub const MAX_KEY: usize = 1024;

/// How a read picks the copy it reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum CacheRead {
    /// The partition's primary: linearizable per key. While the primary is unreachable, the
    /// read waits for failover.
    #[default]
    Primary,
    /// The closest copy, this node's own first: may be stale.
    Nearest,
}

/// A cache entry's version: the partition epoch it was written in, then a sequence number
/// within that epoch. Compared in that order, so a key's versions only grow, across
/// failovers too.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CacheVersion {
    /// The partition's epoch when the entry was written.
    pub epoch: u64,
    /// The write's place within the epoch, from 1.
    pub seq: u64,
}

/// A near cache: a local copy of recently read entries on every node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NearSpec {
    /// Cap on keys plus values held on each node.
    pub max_bytes: u64,
    /// How long after it was read from the primary an entry may be served, in milliseconds.
    pub max_staleness_ms: u64,
}

impl NearSpec {
    /// A near cache of `max_bytes` per node, with a `max_staleness` of 1 s.
    pub fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes,
            max_staleness_ms: 1000,
        }
    }

    /// The staleness bound.
    pub fn max_staleness(&self) -> Duration {
        Duration::from_millis(self.max_staleness_ms)
    }
}

/// A cache's settings, fixed when it is created. Every node opening the cache must ask for
/// the same ones.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheSpec {
    /// Cap on keys plus values for one copy of the cache, across the cluster.
    pub max_bytes: u64,
    /// Copies of each partition: a primary plus `replicas − 1` backups.
    pub replicas: u8,
    /// TTL for puts that don't set one, in milliseconds.
    pub default_ttl_ms: Option<u64>,
    /// Largest key plus value.
    pub max_entry_bytes: u64,
    /// Read mode when the caller doesn't pass one.
    pub default_read: CacheRead,
    /// Node tag that a partition's copies are spread across when possible.
    pub spread_by: Option<String>,
    /// How long a primary waits for a backup before removing it from the in-sync set, in
    /// milliseconds.
    pub backup_timeout_ms: u64,
    /// A near cache on every node, if any.
    pub near: Option<NearSpec>,
}

impl CacheSpec {
    /// Defaults for a cache of `max_bytes`.
    pub fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes,
            replicas: 2,
            default_ttl_ms: None,
            max_entry_bytes: 1 << 20,
            default_read: CacheRead::Primary,
            spread_by: Some("zone".into()),
            backup_timeout_ms: 1000,
            near: None,
        }
    }

    /// What one copy of one partition may hold.
    pub fn share(&self, partitions: u32) -> u64 {
        self.max_bytes / u64::from(partitions.max(1))
    }

    /// The backup timeout.
    pub fn backup_timeout(&self) -> Duration {
        Duration::from_millis(self.backup_timeout_ms)
    }

    /// Check the settings on their own.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_bytes == 0 {
            return Err("max_bytes must be above zero".into());
        }
        if self.replicas == 0 {
            return Err("replicas must be at least 1".into());
        }
        if self.max_entry_bytes == 0 {
            return Err("max_entry_bytes must be above zero".into());
        }
        if self.backup_timeout_ms == 0 {
            return Err("backup_timeout must be above zero".into());
        }
        if self.default_ttl_ms == Some(0) {
            return Err("default_ttl must be above zero".into());
        }
        if let Some(near) = &self.near {
            if near.max_bytes == 0 {
                return Err("a near cache's max_bytes must be above zero".into());
            }
            if near.max_staleness_ms == 0 {
                return Err("a near cache's max_staleness must be above zero".into());
            }
        }
        Ok(())
    }
}

/// Why a cache call failed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[non_exhaustive]
pub enum CacheError {
    /// Fewer nodes can hold a copy than the cache's `replicas`.
    #[error("not enough nodes for the cache's replicas")]
    NotEnoughReplicas,
    /// Some node's cache budget can't hold its share of the cache.
    #[error("not enough cache memory on some node")]
    NotEnoughCapacity,
    /// The key plus value is larger than `max_entry_bytes`, or than one copy's share.
    #[error("entry too large")]
    TooLarge,
    /// No cache by that name.
    #[error("no such cache")]
    NotFound,
    /// The cache exists with other settings.
    #[error("the cache exists with other settings")]
    ConfigMismatch,
    /// `put_if` found another version.
    #[error("version mismatch: current {current:?}")]
    VersionMismatch {
        /// The key's current version; `None` if absent.
        current: Option<CacheVersion>,
    },
    /// The key is empty or longer than 1,024 bytes.
    #[error("invalid key")]
    InvalidKey,
    /// The call didn't complete in time. For a write, the outcome is unknown.
    #[error("timed out")]
    Timeout,
    /// The settings are invalid.
    #[error("invalid cache settings: {0}")]
    Config(String),
    /// The cache service has stopped.
    #[error("the cache service has stopped")]
    Shutdown,
}
