//! The partitioned cache (feature `cache`).

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use quorumfs_cache::{CacheError, CacheHandle, CacheSpec, NearSpec};
use quorumfs_transport::QuicTransport;

pub use quorumfs_cache::{CacheEntry, CacheRead, CacheVersion};

use crate::Error;
use crate::lease::AbortOnDrop;
use crate::runtime::RuntimeHost;

/// A near cache: a local copy of recently read entries on every node, so repeat reads skip
/// the network. For [`CacheConfig::near_cache`].
///
/// [`Cache::get`] reads it; a miss reads the partition's primary and keeps the result.
/// Primaries send invalidations to the nodes that read a partition, best-effort, and every
/// entry also expires `max_staleness` after it was read, so a near read is never older than
/// that. A node's own writes update its near cache before they return.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NearCache {
    spec: NearSpec,
}

impl NearCache {
    /// A near cache of at most `max_bytes` of keys plus values on each node, which reserves
    /// that much of every node's `cache_memory`. `max_staleness` defaults to 1 s.
    pub fn new(max_bytes: u64) -> Self {
        Self {
            spec: NearSpec::new(max_bytes),
        }
    }

    /// The longest an entry is served after it was read from the primary.
    pub fn max_staleness(mut self, staleness: Duration) -> Self {
        self.spec.max_staleness_ms = u64::try_from(staleness.as_millis()).unwrap_or(u64::MAX);
        self
    }
}

/// A cache's settings, fixed when it is created. Every node that opens the cache with
/// [`Cluster::cache`](crate::Cluster::cache) must pass the same ones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheConfig {
    pub(crate) spec: CacheSpec,
}

impl CacheConfig {
    /// A cache holding up to `max_bytes` of keys plus values in one copy, across the
    /// cluster. Each copy of each partition holds at most `max_bytes / cache_partitions`
    /// and evicts the least recently used entries to stay under it.
    pub fn new(max_bytes: u64) -> Self {
        Self {
            spec: CacheSpec::new(max_bytes),
        }
    }

    /// Copies of each partition: a primary plus `replicas − 1` backups. Default 2.
    pub fn replicas(mut self, replicas: u8) -> Self {
        self.spec.replicas = replicas;
        self
    }

    /// TTL for puts that don't set one. Default: none.
    pub fn default_ttl(mut self, ttl: Duration) -> Self {
        self.spec.default_ttl_ms = Some(u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX));
        self
    }

    /// Largest key plus value. Default 1 MiB.
    pub fn max_entry_bytes(mut self, bytes: u64) -> Self {
        self.spec.max_entry_bytes = bytes;
        self
    }

    /// Read mode when the caller doesn't pass one. Default [`CacheRead::Primary`].
    pub fn default_read(mut self, mode: CacheRead) -> Self {
        self.spec.default_read = mode;
        self
    }

    /// Node tag that a partition's copies are spread across when possible; `None` turns
    /// spreading off. Default `zone`.
    pub fn spread_by(mut self, tag: Option<String>) -> Self {
        self.spec.spread_by = tag;
        self
    }

    /// A near cache on every node. Default: none.
    pub fn near_cache(mut self, near: NearCache) -> Self {
        self.spec.near = Some(near.spec);
        self
    }

    /// How long a primary waits for a backup before writing without it. Default 1 s.
    pub fn backup_timeout(mut self, timeout: Duration) -> Self {
        self.spec.backup_timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        self
    }
}

impl From<CacheError> for Error {
    fn from(e: CacheError) -> Self {
        match e {
            CacheError::NotEnoughReplicas => Error::NotEnoughReplicas,
            CacheError::NotEnoughCapacity => Error::NotEnoughCapacity,
            CacheError::TooLarge => Error::TooLarge,
            CacheError::NotFound => Error::NotFound,
            CacheError::ConfigMismatch => Error::ConfigMismatch,
            CacheError::VersionMismatch { current } => Error::VersionMismatch { current },
            CacheError::InvalidKey => Error::InvalidKey,
            CacheError::Timeout => Error::Timeout,
            CacheError::Shutdown => Error::Shutdown,
            CacheError::Config(msg) => Error::Config(msg),
            other => Error::Config(other.to_string()),
        }
    }
}

/// A handle on a cache, from [`Cluster::cache`](crate::Cluster::cache). Cheap to clone.
///
/// Every call works from any node: each key's commands go to its partition's primary.
/// A write returns once every in-sync copy of the partition holds it. A write that fails
/// with [`Error::Timeout`] may or may not have happened; resending it is safe, as a resent
/// command takes effect once only if sent through the same call.
#[derive(Clone)]
pub struct Cache {
    inner: CacheHandle<QuicTransport>,
    host: Arc<RuntimeHost>,
}

impl fmt::Debug for Cache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cache")
            .field("name", &self.inner.name())
            .finish()
    }
}

impl Cache {
    pub(crate) fn new(inner: CacheHandle<QuicTransport>, host: Arc<RuntimeHost>) -> Self {
        Self { inner, host }
    }

    /// The cache's name.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Run `f` on the cluster's runtime, so callers on any runtime (or none) can await it.
    /// Dropping the returned future cancels the call.
    async fn run<R, F, Fut>(&self, f: F) -> Result<R, Error>
    where
        R: Send + 'static,
        F: FnOnce(CacheHandle<QuicTransport>) -> Fut,
        Fut: Future<Output = Result<R, CacheError>> + Send + 'static,
    {
        let mut task = AbortOnDrop(self.host.handle.spawn(f(self.inner.clone())));
        Ok((&mut task.0)
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))??)
    }

    /// Read `key`: from the near cache if the cache has one, else with the cache's default
    /// read mode.
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<CacheEntry>, Error> {
        let key = key.as_ref().to_vec();
        self.run(move |c| async move { c.get(&key).await }).await
    }

    /// Read `key` with `mode`, bypassing the near cache.
    pub async fn get_with(
        &self,
        key: impl AsRef<[u8]>,
        mode: CacheRead,
    ) -> Result<Option<CacheEntry>, Error> {
        let key = key.as_ref().to_vec();
        self.run(move |c| async move { c.get_with(&key, mode).await })
            .await
    }

    /// Write `key`, with the cache's default TTL. Returns the new version.
    pub async fn put(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Bytes>,
    ) -> Result<CacheVersion, Error> {
        let (key, value) = (key.as_ref().to_vec(), value.into());
        self.run(move |c| async move { c.put(&key, value).await })
            .await
    }

    /// Write `key`, to expire after `ttl`.
    pub async fn put_with_ttl(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Bytes>,
        ttl: Duration,
    ) -> Result<CacheVersion, Error> {
        let (key, value) = (key.as_ref().to_vec(), value.into());
        self.run(move |c| async move { c.put_with_ttl(&key, value, ttl).await })
            .await
    }

    /// Write `key` if its version is `expected`; `None` creates it only if absent. Fails
    /// with [`Error::VersionMismatch`] otherwise.
    pub async fn put_if(
        &self,
        key: impl AsRef<[u8]>,
        expected: Option<CacheVersion>,
        value: impl Into<Bytes>,
    ) -> Result<CacheVersion, Error> {
        let (key, value) = (key.as_ref().to_vec(), value.into());
        self.run(move |c| async move { c.put_if(&key, expected, value).await })
            .await
    }

    /// Delete `key`. Returns whether it was present.
    pub async fn delete(&self, key: impl AsRef<[u8]>) -> Result<bool, Error> {
        let key = key.as_ref().to_vec();
        self.run(move |c| async move { c.delete(&key).await }).await
    }
}
