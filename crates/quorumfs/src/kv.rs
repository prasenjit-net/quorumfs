//! The key-value store (feature `kv`).

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use quorumfs_kv::KvError;
use quorumfs_store::NamespaceSpec;
use quorumfs_transport::QuicTransport;

pub use quorumfs_kv::{KvEntry, KvPage, ReadMode, Version};
pub use quorumfs_store::Recovery;

use crate::Error;
use crate::lease::AbortOnDrop;
use crate::runtime::RuntimeHost;

/// A KV namespace's settings, fixed when it is created. Every node that opens the
/// namespace with [`Cluster::kv`](crate::Cluster::kv) must pass the same ones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvConfig {
    pub(crate) spec: NamespaceSpec,
}

impl KvConfig {
    /// A namespace holding up to `max_bytes` of keys plus values. Each replica reserves
    /// `max_bytes + max_log_bytes` of its node's `store_memory`.
    pub fn new(max_bytes: u64) -> Self {
        Self {
            spec: quorumfs_kv::kv_spec(max_bytes),
        }
    }

    /// Voters in the namespace's Raft group, each on its own node. Default 3; odd numbers
    /// recommended.
    pub fn replicas(mut self, replicas: u8) -> Self {
        self.spec.replicas = replicas;
        self
    }

    /// Largest data in one write: key plus value. Default 1 MiB, at most 8 MiB.
    pub fn max_write_bytes(mut self, bytes: u64) -> Self {
        self.spec.max_write_bytes = bytes;
        self
    }

    /// Cap on the unpurged log; a snapshot is taken at half of it. Default `max_bytes / 4`,
    /// at least 16 MiB.
    pub fn max_log_bytes(mut self, bytes: u64) -> Self {
        self.spec.max_log_bytes = bytes;
        self
    }

    /// Read mode when the caller doesn't pass one. Default [`ReadMode::Linearizable`].
    pub fn default_read(mut self, mode: ReadMode) -> Self {
        self.spec.default_read = mode;
        self
    }

    /// Node tag the replicas are spread across when possible; `None` turns spreading off.
    /// Default `zone`.
    pub fn spread_by(mut self, tag: Option<String>) -> Self {
        self.spec.spread_by = tag;
        self
    }

    /// How long a replica's node may go without a node lease before the replica is
    /// replaced on another node. A replica whose process restarted is replaced at once.
    /// Default 30 s.
    pub fn replace_after(mut self, grace: std::time::Duration) -> Self {
        self.spec.replace_after = grace;
        self
    }
}

impl From<KvError> for Error {
    fn from(e: KvError) -> Self {
        match e {
            KvError::NotEnoughReplicas => Error::NotEnoughReplicas,
            KvError::TooLarge => Error::TooLarge,
            KvError::NotFound => Error::NotFound,
            KvError::ConfigMismatch => Error::ConfigMismatch,
            KvError::InvalidKey => Error::InvalidKey,
            KvError::QuotaExceeded => Error::QuotaExceeded,
            KvError::Fenced => Error::Fenced,
            KvError::NotEnabled => Error::NotEnabled,
            KvError::Timeout => Error::Timeout,
            KvError::Shutdown => Error::Shutdown,
            KvError::Config(msg) => Error::Config(msg),
            KvError::NoReplacementTarget => Error::NoReplacementTarget,
            KvError::RecoveryRefused(why) => Error::RecoveryRefused(why),
            other => Error::Config(other.to_string()),
        }
    }
}

/// A handle on a KV namespace, from [`Cluster::kv`](crate::Cluster::kv). Cheap to clone.
///
/// Every call works from any node: writes and linearizable reads go to the namespace's
/// leader, local reads to the closest replica. A write returns once a majority of the
/// replicas holds it. Calls retry across leader changes, and a retried write takes effect
/// once; a write that fails with [`Error::Timeout`] may or may not have happened.
#[derive(Clone)]
pub struct Kv {
    inner: quorumfs_kv::Kv<QuicTransport>,
    host: Arc<RuntimeHost>,
}

impl fmt::Debug for Kv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Kv")
            .field("name", &self.inner.name())
            .finish()
    }
}

impl Kv {
    pub(crate) fn new(inner: quorumfs_kv::Kv<QuicTransport>, host: Arc<RuntimeHost>) -> Self {
        Self { inner, host }
    }

    /// The namespace's name.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Run `f` on the cluster's runtime, so callers on any runtime (or none) can await it.
    /// Dropping the returned future cancels the call.
    async fn run<R, F, Fut>(&self, f: F) -> Result<R, Error>
    where
        R: Send + 'static,
        F: FnOnce(quorumfs_kv::Kv<QuicTransport>) -> Fut,
        Fut: Future<Output = Result<R, KvError>> + Send + 'static,
    {
        let mut task = AbortOnDrop(self.host.handle.spawn(f(self.inner.clone())));
        Ok((&mut task.0)
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))??)
    }

    /// Read `key` with the namespace's default read mode.
    pub async fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<KvEntry>, Error> {
        let key = key.as_ref().to_vec();
        self.run(move |kv| async move { kv.get(&key).await }).await
    }

    /// Read `key` with `mode`.
    pub async fn get_with(
        &self,
        key: impl AsRef<[u8]>,
        mode: ReadMode,
    ) -> Result<Option<KvEntry>, Error> {
        let key = key.as_ref().to_vec();
        self.run(move |kv| async move { kv.get_with(&key, mode).await })
            .await
    }

    /// Replace or create `key`. Returns its new version.
    pub async fn put(
        &self,
        key: impl AsRef<[u8]>,
        value: impl Into<Bytes>,
    ) -> Result<Version, Error> {
        let (key, value) = (key.as_ref().to_vec(), value.into());
        self.run(move |kv| async move { kv.put(&key, value).await })
            .await
    }

    /// Append `data` to `key`'s value, creating it if absent. Returns its new version.
    pub async fn append(
        &self,
        key: impl AsRef<[u8]>,
        data: impl Into<Bytes>,
    ) -> Result<Version, Error> {
        let (key, data) = (key.as_ref().to_vec(), data.into());
        self.run(move |kv| async move { kv.append(&key, data).await })
            .await
    }

    /// Remove `key`. Returns the delete's version, or [`Version::ABSENT`] if the key was
    /// absent.
    pub async fn delete(&self, key: impl AsRef<[u8]>) -> Result<Version, Error> {
        let key = key.as_ref().to_vec();
        self.run(move |kv| async move { kv.delete(&key).await })
            .await
    }

    /// Up to `limit` keys starting with `prefix`, in order, after `cursor` (the previous
    /// page's [`KvPage::cursor`]; `None` for the first page).
    pub async fn scan(
        &self,
        prefix: impl AsRef<[u8]>,
        cursor: Option<&[u8]>,
        limit: u32,
    ) -> Result<KvPage, Error> {
        let prefix = prefix.as_ref().to_vec();
        let cursor = cursor.map(<[u8]>::to_vec);
        self.run(move |kv| async move { kv.scan(&prefix, cursor.as_deref(), limit).await })
            .await
    }
}
