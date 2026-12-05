//! The quorumfs key-value API over store namespaces.
//!
//! A KV store is a namespace of kind [`NamespaceKind::Kv`]: keys are 1 to 1,024 arbitrary
//! bytes, sorted bytewise; values are any bytes up to the namespace's `max_write_bytes`.
//! Every call works from any node: writes and linearizable reads go to the namespace's
//! leader, local reads to the closest replica. Conditional writes are transactions; a
//! watch is a sequence of long polls to the closest replica's change history.
//!
//! Internal crate: use the `quorumfs` crate with the `kv` feature.

use std::collections::VecDeque;
use std::ops::{Bound, RangeBounds};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_store::{
    Change, Namespace, NamespaceKind, NamespaceSpec, Outcome, StoreOp, StoreReply, TxnResponse,
    WATCH_WAIT,
};
use quorumfs_transport::Transport;

pub use quorumfs_store::{Cmp, Compare, ReadMode, StoreError as KvError, TxnOp as Op, Version};

/// The settings of a new KV namespace with `max_bytes` of keys plus values: 3 replicas
/// spread by `zone`, writes up to 1 MiB, linearizable reads.
pub fn kv_spec(max_bytes: u64) -> NamespaceSpec {
    NamespaceSpec::new(NamespaceKind::Kv, max_bytes)
}

/// A key's value and version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvEntry {
    /// The value.
    pub value: Bytes,
    /// The revision that last changed it.
    pub version: Version,
}

/// One page of a scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvPage {
    /// Keys and entries, in key order.
    pub entries: Vec<(Bytes, KvEntry)>,
    /// Pass this as the next call's cursor to read the next page; `None` after the last.
    pub cursor: Option<Bytes>,
    /// The revision the page was read at. Each page is consistent at its revision, but
    /// pages may see different revisions.
    pub revision: u64,
}

/// A handle on a KV namespace. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Kv<T: Transport> {
    ns: Namespace<T>,
}

fn version_of(outcome: Outcome) -> Version {
    match outcome {
        Outcome::Written(v) | Outcome::Deleted(v) | Outcome::Moved(v) => v,
        // `Namespace::execute` turns refusals into errors; transactions aren't sent here.
        Outcome::Refused(_) | Outcome::Txn { .. } => Version::ABSENT,
    }
}

/// A lease's fence: its name and fencing token.
pub type Fence = (String, u64);

/// What one op of a transaction did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpResult {
    /// A get: the entry, if present.
    Get(Option<KvEntry>),
    /// A put or append: the key's new version.
    Written(Version),
    /// A delete: its revision, or [`Version::ABSENT`] if the key was absent.
    Deleted(Version),
    /// A version read: [`Version::ABSENT`] if absent.
    Version(Version),
}

/// What a transaction did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnResult {
    /// Whether every condition held, so the `then` ops ran; else the `otherwise` ops did.
    pub succeeded: bool,
    /// One result per op that ran, in order.
    pub responses: Vec<OpResult>,
    /// The revision the transaction was applied at.
    pub revision: u64,
}

fn txn_result(reply: StoreReply) -> TxnResult {
    let (succeeded, responses) = match reply.outcome {
        Outcome::Txn {
            succeeded,
            responses,
        } => (succeeded, responses),
        _ => (false, Vec::new()),
    };
    TxnResult {
        succeeded,
        responses: responses
            .into_iter()
            .map(|r| match r {
                TxnResponse::Get(found) => {
                    OpResult::Get(found.map(|(value, version)| KvEntry { value, version }))
                }
                TxnResponse::Written(v) => OpResult::Written(v),
                TxnResponse::Deleted(v) => OpResult::Deleted(v),
                TxnResponse::Version(v) => OpResult::Version(v),
            })
            .collect(),
        revision: reply.revision,
    }
}

/// A transaction under construction, from [`Kv::txn`]: conditions, then the ops to run if
/// they all hold and the ops to run otherwise. It applies in one log entry, all or nothing.
#[derive(Clone, Debug)]
pub struct Txn<T: Transport> {
    kv: Kv<T>,
    compare: Vec<Compare>,
    success: Vec<Op>,
    failure: Vec<Op>,
    fence: Option<Fence>,
}

impl<T: Transport> Txn<T> {
    /// Add a condition. The `then` ops run only if every condition holds.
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

    /// Check the transaction against the namespace's fence table for a lease: it is
    /// refused with [`KvError::Fenced`] if a newer holder of the lease has written.
    pub fn fenced(mut self, fence: Fence) -> Self {
        self.fence = Some(fence);
        self
    }

    /// Apply the transaction.
    pub async fn commit(self) -> Result<TxnResult, KvError> {
        let op = StoreOp::Txn {
            compare: self.compare,
            success: self.success,
            failure: self.failure,
        };
        let reply = self.kv.ns.execute_fenced(op, self.fence).await?;
        Ok(txn_result(reply))
    }
}

/// A change to a watched key, or a gap in the changes.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum KvEvent {
    /// `key` was replaced or created with `value`, at version `Version(revision)`.
    Put {
        /// The revision of the write.
        revision: u64,
        /// The key.
        key: Bytes,
        /// The new value.
        value: Bytes,
    },
    /// `data` was appended to `key`'s value, creating it if absent; its version is now
    /// `Version(revision)`.
    Append {
        /// The revision of the write.
        revision: u64,
        /// The key.
        key: Bytes,
        /// The data appended.
        data: Bytes,
    },
    /// `key` was removed.
    Delete {
        /// The revision of the delete.
        revision: u64,
        /// The key.
        key: Bytes,
    },
    /// Changes were lost: the replica serving the watch no longer held them, or the
    /// namespace was recovered under a new epoch. Re-read the prefix; changes after
    /// `revision` follow.
    Resync {
        /// The revision changes resume after.
        revision: u64,
    },
}

impl KvEvent {
    /// The revision of the change, or the one a resync resumes after.
    pub fn revision(&self) -> u64 {
        match self {
            KvEvent::Put { revision, .. }
            | KvEvent::Append { revision, .. }
            | KvEvent::Delete { revision, .. }
            | KvEvent::Resync { revision } => *revision,
        }
    }
}

/// A watch on the keys under a prefix, from [`Kv::watch`] or [`Kv::watch_from`].
///
/// It reads from the closest replica, and moves to another if that one fails or is
/// replaced, resuming after the last revision it delivered.
#[derive(Debug)]
pub struct KvWatch<T: Transport> {
    kv: Kv<T>,
    prefix: Bytes,
    after: u64,
    epoch: Option<u64>,
    ready: VecDeque<KvEvent>,
}

impl<T: Transport> KvWatch<T> {
    /// The revision the watch has delivered changes through.
    pub fn revision(&self) -> u64 {
        self.after
    }

    /// The next change. Fails only once the namespace is gone ([`KvError::NotFound`]) or
    /// the node shuts down; other failures are retried.
    pub async fn next(&mut self) -> Result<KvEvent, KvError> {
        loop {
            if let Some(event) = self.ready.pop_front() {
                return Ok(event);
            }
            let page = match self
                .kv
                .ns
                .changes(&self.prefix, Some(self.after), WATCH_WAIT)
                .await
            {
                Ok(page) => page,
                Err(e @ (KvError::NotFound | KvError::Shutdown)) => return Err(e),
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            if self.epoch.is_some_and(|e| e != page.epoch) || page.resync {
                // A recovered namespace's revisions don't continue the old changes, and a
                // replica past them can't replay them.
                self.epoch = Some(page.epoch);
                self.after = page.through;
                return Ok(KvEvent::Resync {
                    revision: page.through,
                });
            }
            self.epoch = Some(page.epoch);
            for e in page.events {
                self.ready.push_back(match e.change {
                    Change::Put { value } => KvEvent::Put {
                        revision: e.revision,
                        key: e.key,
                        value,
                    },
                    Change::Append { data } => KvEvent::Append {
                        revision: e.revision,
                        key: e.key,
                        data,
                    },
                    Change::Delete => KvEvent::Delete {
                        revision: e.revision,
                        key: e.key,
                    },
                    // KV namespaces take no moves.
                    Change::Move { .. } => KvEvent::Resync {
                        revision: e.revision,
                    },
                });
            }
            self.after = self.after.max(page.through);
        }
    }
}

/// The smallest key above `key`.
fn successor(key: &[u8]) -> Bytes {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    Bytes::from(next)
}

impl<T: Transport> Kv<T> {
    /// A handle on `ns`, which must be a KV namespace.
    pub fn new(ns: Namespace<T>) -> Result<Self, KvError> {
        if ns.record().kind != NamespaceKind::Kv {
            return Err(KvError::ConfigMismatch);
        }
        Ok(Self { ns })
    }

    /// The namespace's name.
    pub fn name(&self) -> &str {
        self.ns.name()
    }

    /// The namespace's id, unique for the cluster's lifetime.
    pub fn id(&self) -> u64 {
        self.ns.record().id
    }

    /// Read `key` with the namespace's default read mode.
    pub async fn get(&self, key: &[u8]) -> Result<Option<KvEntry>, KvError> {
        self.get_with(key, self.ns.record().spec.default_read).await
    }

    /// Read `key` with `mode`.
    pub async fn get_with(&self, key: &[u8], mode: ReadMode) -> Result<Option<KvEntry>, KvError> {
        let (found, _) = self.ns.get(key, mode).await?;
        Ok(found.map(|(value, version)| KvEntry { value, version }))
    }

    /// Replace or create `key`. Returns its new version.
    pub async fn put(&self, key: &[u8], value: Bytes) -> Result<Version, KvError> {
        let key = Bytes::copy_from_slice(key);
        let reply = self.ns.execute(StoreOp::Put { key, value }).await?;
        Ok(version_of(reply.outcome))
    }

    /// Write `key` only if it is at version `expected` (`None`: only if absent). Returns
    /// its new version, or fails with [`KvError::VersionMismatch`] carrying its version.
    pub async fn put_if(
        &self,
        key: &[u8],
        expected: Option<Version>,
        value: Bytes,
    ) -> Result<Version, KvError> {
        self.write_if(
            key,
            expected.unwrap_or(Version::ABSENT),
            Op::put(key, value),
        )
        .await
    }

    /// Remove `key` only if it is at version `expected`. Returns the delete's revision, or
    /// fails with [`KvError::VersionMismatch`] carrying its version.
    pub async fn delete_if(&self, key: &[u8], expected: Version) -> Result<Version, KvError> {
        self.write_if(key, expected, Op::delete(key)).await
    }

    async fn write_if(&self, key: &[u8], expected: Version, op: Op) -> Result<Version, KvError> {
        self.ns.check_key(key)?;
        let result = self
            .txn()
            .when(Compare::version(key, expected))
            .then(op)
            .otherwise(Op::version(key))
            .commit()
            .await?;
        match result.responses.first() {
            Some(OpResult::Written(v) | OpResult::Deleted(v)) if result.succeeded => Ok(*v),
            Some(OpResult::Version(current)) => Err(KvError::VersionMismatch { current: *current }),
            _ => Err(KvError::Config("unexpected transaction result".into())),
        }
    }

    /// Replace or create `key`, checked against the namespace's fence table for the lease
    /// named in `fence`: refused with [`KvError::Fenced`] if a holder with a higher token
    /// has written. Returns the key's new version.
    pub async fn put_fenced(
        &self,
        fence: Fence,
        key: &[u8],
        value: Bytes,
    ) -> Result<Version, KvError> {
        let key = Bytes::copy_from_slice(key);
        let reply = self
            .ns
            .execute_fenced(StoreOp::Put { key, value }, Some(fence))
            .await?;
        Ok(version_of(reply.outcome))
    }

    /// Start a transaction.
    pub fn txn(&self) -> Txn<T> {
        Txn {
            kv: self.clone(),
            compare: Vec::new(),
            success: Vec::new(),
            failure: Vec::new(),
            fence: None,
        }
    }

    /// Watch the keys under `prefix` from now on.
    pub async fn watch(&self, prefix: &[u8]) -> Result<KvWatch<T>, KvError> {
        let page = self.ns.changes(prefix, None, Duration::ZERO).await?;
        Ok(KvWatch {
            kv: self.clone(),
            prefix: Bytes::copy_from_slice(prefix),
            after: page.through,
            epoch: Some(page.epoch),
            ready: VecDeque::new(),
        })
    }

    /// Watch the keys under `prefix`, replaying the changes after `revision` first. If a
    /// replica no longer holds them, the watch starts with [`KvEvent::Resync`].
    pub fn watch_from(&self, prefix: &[u8], revision: u64) -> KvWatch<T> {
        KvWatch {
            kv: self.clone(),
            prefix: Bytes::copy_from_slice(prefix),
            after: revision,
            epoch: None,
            ready: VecDeque::new(),
        }
    }

    /// Up to `limit` keys in `range`, in order, after `cursor`, read with the namespace's
    /// default read mode.
    pub async fn range<K: AsRef<[u8]>>(
        &self,
        range: impl RangeBounds<K>,
        cursor: Option<&[u8]>,
        limit: u32,
    ) -> Result<KvPage, KvError> {
        self.range_with(range, cursor, limit, self.ns.record().spec.default_read)
            .await
    }

    /// [`range`](Self::range), read with `mode`.
    pub async fn range_with<K: AsRef<[u8]>>(
        &self,
        range: impl RangeBounds<K>,
        cursor: Option<&[u8]>,
        limit: u32,
        mode: ReadMode,
    ) -> Result<KvPage, KvError> {
        if limit == 0 {
            return Err(KvError::Config("a range's limit must be above zero".into()));
        }
        let start = match range.start_bound() {
            Bound::Included(k) => Bytes::copy_from_slice(k.as_ref()),
            Bound::Excluded(k) => successor(k.as_ref()),
            Bound::Unbounded => Bytes::new(),
        };
        let end = match range.end_bound() {
            Bound::Included(k) => Some(successor(k.as_ref())),
            Bound::Excluded(k) => Some(Bytes::copy_from_slice(k.as_ref())),
            Bound::Unbounded => None,
        };
        let page = self
            .ns
            .range(&start, end.as_deref(), cursor, limit, mode)
            .await?;
        Ok(page_of(page))
    }

    /// Append `data` to `key`'s value, creating it if absent. Returns its new version.
    pub async fn append(&self, key: &[u8], data: Bytes) -> Result<Version, KvError> {
        let key = Bytes::copy_from_slice(key);
        let reply = self.ns.execute(StoreOp::Append { key, data }).await?;
        Ok(version_of(reply.outcome))
    }

    /// Remove `key`. Returns the delete's revision, or [`Version::ABSENT`] if the key was
    /// absent.
    pub async fn delete(&self, key: &[u8]) -> Result<Version, KvError> {
        let key = Bytes::copy_from_slice(key);
        let reply = self.ns.execute(StoreOp::Delete { key }).await?;
        Ok(version_of(reply.outcome))
    }

    /// Up to `limit` keys starting with `prefix`, in order, after `cursor`, read with the
    /// namespace's default read mode.
    pub async fn scan(
        &self,
        prefix: &[u8],
        cursor: Option<&[u8]>,
        limit: u32,
    ) -> Result<KvPage, KvError> {
        self.scan_with(prefix, cursor, limit, self.ns.record().spec.default_read)
            .await
    }

    /// [`scan`](Self::scan), read with `mode`.
    pub async fn scan_with(
        &self,
        prefix: &[u8],
        cursor: Option<&[u8]>,
        limit: u32,
        mode: ReadMode,
    ) -> Result<KvPage, KvError> {
        if limit == 0 {
            return Err(KvError::Config("a scan's limit must be above zero".into()));
        }
        let page = self.ns.scan(prefix, cursor, limit, mode).await?;
        Ok(page_of(page))
    }
}

fn page_of(page: quorumfs_store::ScanPage) -> KvPage {
    let cursor = page
        .more
        .then(|| page.entries.last().map(|e| e.key.clone()))
        .flatten();
    KvPage {
        entries: page
            .entries
            .into_iter()
            .map(|e| {
                (
                    e.key,
                    KvEntry {
                        value: e.value,
                        version: e.version,
                    },
                )
            })
            .collect(),
        cursor,
        revision: page.revision,
    }
}
