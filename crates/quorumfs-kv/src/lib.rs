//! The quorumfs key-value API over store namespaces.
//!
//! A KV store is a namespace of kind [`NamespaceKind::Kv`]: keys are 1 to 1,024 arbitrary
//! bytes, sorted bytewise; values are any bytes up to the namespace's `max_write_bytes`.
//! Every call works from any node: writes and linearizable reads go to the namespace's
//! leader, local reads to the closest replica.
//!
//! Internal crate: use the `quorumfs` crate with the `kv` feature.

use bytes::Bytes;
use quorumfs_store::{Namespace, NamespaceKind, NamespaceSpec, Outcome, StoreOp};
use quorumfs_transport::Transport;

pub use quorumfs_store::{ReadMode, StoreError as KvError, Version};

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
        // `Namespace::execute` turns refusals into errors.
        Outcome::Refused(_) => Version::ABSENT,
    }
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
        let cursor = page
            .more
            .then(|| page.entries.last().map(|e| e.key.clone()))
            .flatten();
        Ok(KvPage {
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
        })
    }
}
