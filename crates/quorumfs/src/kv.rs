//! The key-value store (feature `kv`).

use std::fmt;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use bytes::Bytes;
use quorumfs_kv::KvError;
use quorumfs_store::NamespaceSpec;
use quorumfs_transport::QuicTransport;

pub use quorumfs_kv::{
    Cmp, Compare, KvEntry, KvEvent, KvPage, Op, OpResult, ReadMode, TxnResult, Version,
};
pub use quorumfs_store::Recovery;

use crate::lease::AbortOnDrop;
use crate::runtime::RuntimeHost;
use crate::{Error, Lease};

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
            KvError::VersionMismatch { current } => Error::KvVersionMismatch {
                current: (current != Version::ABSENT).then_some(current),
            },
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

    /// Up to `limit` keys in `range`, in key order, after `cursor` (the previous page's
    /// [`KvPage::cursor`]; `None` for the first page). Keys sort bytewise.
    pub async fn range<K: AsRef<[u8]>>(
        &self,
        range: impl RangeBounds<K>,
        cursor: Option<&[u8]>,
        limit: u32,
    ) -> Result<KvPage, Error> {
        let owned = |b: Bound<&K>| match b {
            Bound::Included(k) => Bound::Included(k.as_ref().to_vec()),
            Bound::Excluded(k) => Bound::Excluded(k.as_ref().to_vec()),
            Bound::Unbounded => Bound::Unbounded,
        };
        let bounds = (owned(range.start_bound()), owned(range.end_bound()));
        let cursor = cursor.map(<[u8]>::to_vec);
        self.run(move |kv| async move { kv.range(bounds, cursor.as_deref(), limit).await })
            .await
    }

    /// Write `key` only if it is at version `expected`; `None` writes it only if absent.
    /// Returns its new version, or fails with [`Error::KvVersionMismatch`] carrying the
    /// version it is at.
    pub async fn put_if(
        &self,
        key: impl AsRef<[u8]>,
        expected: Option<Version>,
        value: impl Into<Bytes>,
    ) -> Result<Version, Error> {
        let (key, value) = (key.as_ref().to_vec(), value.into());
        self.run(move |kv| async move { kv.put_if(&key, expected, value).await })
            .await
    }

    /// Remove `key` only if it is at version `expected`. Returns the delete's version, or
    /// fails with [`Error::KvVersionMismatch`] carrying the version it is at.
    pub async fn delete_if(
        &self,
        key: impl AsRef<[u8]>,
        expected: Version,
    ) -> Result<Version, Error> {
        let key = key.as_ref().to_vec();
        self.run(move |kv| async move { kv.delete_if(&key, expected).await })
            .await
    }

    /// Replace or create `key` as the holder of `lease`. The namespace keeps the highest
    /// fencing token each lease has written with, and refuses a lower one with
    /// [`Error::Fenced`]: a former holder that wakes up after a new holder wrote can't
    /// overwrite it. Returns the key's new version.
    pub async fn put_fenced(
        &self,
        lease: &Lease,
        key: impl AsRef<[u8]>,
        value: impl Into<Bytes>,
    ) -> Result<Version, Error> {
        let fence = (lease.name().to_owned(), lease.fencing_token().get());
        let (key, value) = (key.as_ref().to_vec(), value.into());
        self.run(move |kv| async move { kv.put_fenced(fence, &key, value).await })
            .await
    }

    /// Start a transaction: conditions with [`Txn::when`], then ops for when they all hold
    /// ([`Txn::then`]) and for when one fails ([`Txn::otherwise`]). It applies in one log
    /// entry, all or nothing, at one revision.
    pub fn txn(&self) -> Txn {
        Txn {
            kv: self.clone(),
            compare: Vec::new(),
            success: Vec::new(),
            failure: Vec::new(),
            fence: None,
        }
    }

    /// Watch the keys under `prefix`: every change after the call, in revision order.
    pub async fn watch(&self, prefix: impl AsRef<[u8]>) -> Result<KvWatch, Error> {
        let prefix = prefix.as_ref().to_vec();
        let watch = self
            .run(move |kv| async move { kv.watch(&prefix).await })
            .await?;
        Ok(KvWatch::start(watch, &self.host))
    }

    /// Watch the keys under `prefix`, replaying the changes after `revision` first. If the
    /// replica serving the watch no longer holds them, the first event is
    /// [`KvEvent::Resync`]: re-read the prefix, then carry on.
    pub fn watch_from(&self, prefix: impl AsRef<[u8]>, revision: u64) -> KvWatch {
        KvWatch::start(self.inner.watch_from(prefix.as_ref(), revision), &self.host)
    }
}

/// A transaction under construction, from [`Kv::txn`].
///
/// ```no_run
/// # async fn run(kv: quorumfs::Kv, v_a: quorumfs::Version) -> Result<(), quorumfs::Error> {
/// use quorumfs::{Compare, Op};
///
/// let result = kv
///     .txn()
///     .when(Compare::version("acct/a", v_a))
///     .when(Compare::missing("acct/lock"))
///     .then(Op::put("acct/a", "90"))
///     .then(Op::delete("acct/pending"))
///     .otherwise(Op::get("acct/a"))
///     .commit()
///     .await?;
/// # Ok(()) }
/// ```
#[derive(Clone, Debug)]
pub struct Txn {
    kv: Kv,
    compare: Vec<Compare>,
    success: Vec<Op>,
    failure: Vec<Op>,
    fence: Option<(String, u64)>,
}

impl Txn {
    /// Add a condition: the `then` ops run only if every condition holds.
    pub fn when(mut self, compare: Compare) -> Self {
        self.compare.push(compare);
        self
    }

    /// Add an op to run if every condition holds.
    pub fn then(mut self, op: Op) -> Self {
        self.success.push(op);
        self
    }

    /// Add an op to run if a condition fails.
    pub fn otherwise(mut self, op: Op) -> Self {
        self.failure.push(op);
        self
    }

    /// Apply the transaction only as the holder of `lease`: refused with
    /// [`Error::Fenced`] if a holder with a higher fencing token has written.
    pub fn fenced(mut self, lease: &Lease) -> Self {
        self.fence = Some((lease.name().to_owned(), lease.fencing_token().get()));
        self
    }

    /// Apply the transaction. Its keys and data together count against the namespace's
    /// `max_write_bytes`, and so do the values it reads.
    pub async fn commit(self) -> Result<TxnResult, Error> {
        let Txn {
            kv,
            compare,
            success,
            failure,
            fence,
        } = self;
        kv.run(move |inner| async move {
            let mut txn = inner.txn();
            for c in compare {
                txn = txn.when(c);
            }
            for op in success {
                txn = txn.then(op);
            }
            for op in failure {
                txn = txn.otherwise(op);
            }
            if let Some(fence) = fence {
                txn = txn.fenced(fence);
            }
            txn.commit().await
        })
        .await
    }
}

/// A watch on the keys under a prefix, from [`Kv::watch`] or [`Kv::watch_from`].
///
/// Changes arrive in revision order. The watch reads from the closest replica and moves
/// to another if that one fails or is replaced, resuming after the last revision it
/// delivered. Dropping it stops the watch.
pub struct KvWatch {
    rx: tokio::sync::mpsc::Receiver<Result<KvEvent, Error>>,
    _task: AbortOnDrop<()>,
}

impl fmt::Debug for KvWatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KvWatch").finish_non_exhaustive()
    }
}

/// Events a watch buffers ahead of its reader.
const WATCH_BUFFER: usize = 256;

impl KvWatch {
    fn start(mut watch: quorumfs_kv::KvWatch<QuicTransport>, host: &RuntimeHost) -> Self {
        let (tx, rx) = tokio::sync::mpsc::channel(WATCH_BUFFER);
        let task = host.handle.spawn(async move {
            loop {
                let next = watch.next().await.map_err(Error::from);
                let done = next.is_err();
                if tx.send(next).await.is_err() || done {
                    return;
                }
            }
        });
        Self {
            rx,
            _task: AbortOnDrop(task),
        }
    }

    /// The next change. `None` once the watch has ended: after the namespace was deleted
    /// ([`Error::NotFound`] is returned first) or the cluster shut down.
    pub async fn next(&mut self) -> Option<Result<KvEvent, Error>> {
        self.rx.recv().await
    }
}
