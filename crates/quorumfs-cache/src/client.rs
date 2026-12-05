//! Cache handles: open or create a cache, and send each key's commands to its partition's
//! primary from any node.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use quorumfs_membership::ProcessId;
use quorumfs_transport::Transport;
use tokio::time::Instant;

use crate::config::{CacheError, CacheRead, CacheSpec, CacheVersion, MAX_KEY, NearSpec};
use crate::data::{WriteOp, WriteResult};
use crate::near::Mark;
use crate::node::{CacheNode, Inner, RETRY, written};
use crate::state::{CacheReply, Refusal};
use crate::wire::{LeaderRequest, Request, Response};

/// A cache entry: its value and version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheEntry {
    /// The value.
    pub value: Bytes,
    /// Its version.
    pub version: CacheVersion,
}

/// A handle on one cache. Cheap to clone.
pub struct CacheHandle<T: Transport> {
    inner: Arc<Inner<T>>,
    name: Arc<str>,
    id: u64,
    spec: Arc<CacheSpec>,
    metrics: Arc<ReadMetrics>,
}

/// A cache's read counters, made once per handle.
#[derive(Debug)]
struct ReadMetrics {
    hits: metrics::Counter,
    misses: metrics::Counter,
    near_hits: metrics::Counter,
    near_misses: metrics::Counter,
}

impl ReadMetrics {
    fn new(cache: &str) -> Self {
        let counter = |name: &'static str, result: &'static str| metrics::counter!(name, "cache" => cache.to_owned(), "result" => result);
        Self {
            hits: counter("quorumfs_cache_reads_total", "hit"),
            misses: counter("quorumfs_cache_reads_total", "miss"),
            near_hits: counter("quorumfs_near_cache_reads_total", "hit"),
            near_misses: counter("quorumfs_near_cache_reads_total", "miss"),
        }
    }

    /// Count a read of the cache itself: whether the key was there.
    fn read<V>(&self, found: &Option<V>) {
        match found {
            Some(_) => self.hits.increment(1),
            None => self.misses.increment(1),
        }
    }
}

impl<T: Transport> Clone for CacheHandle<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            name: self.name.clone(),
            id: self.id,
            spec: self.spec.clone(),
            metrics: self.metrics.clone(),
        }
    }
}

impl<T: Transport> std::fmt::Debug for CacheHandle<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheHandle")
            .field("name", &self.name)
            .field("id", &self.id)
            .finish()
    }
}

fn refusal(r: Refusal) -> CacheError {
    match r {
        Refusal::NotSetUp => CacheError::Timeout,
        Refusal::ConfigMismatch => CacheError::ConfigMismatch,
        Refusal::NotEnoughReplicas => CacheError::NotEnoughReplicas,
        Refusal::NotEnoughCapacity => CacheError::NotEnoughCapacity,
        Refusal::NotFound => CacheError::NotFound,
        Refusal::InvalidSpec => CacheError::Config("invalid cache settings".into()),
    }
}

impl<T: Transport> CacheNode<T> {
    /// Open cache `name`, creating it with `spec` if it doesn't exist. Fails with
    /// `ConfigMismatch` if it exists with other settings.
    pub async fn create(&self, name: &str, spec: CacheSpec) -> Result<CacheHandle<T>, CacheError> {
        spec.validate().map_err(CacheError::Config)?;
        let inner = &self.inner;
        let deadline = Instant::now() + inner.settings.request_timeout;
        loop {
            inner.check_running()?;
            let request = LeaderRequest::Create {
                name: name.to_owned(),
                spec: spec.clone(),
            };
            match inner.leader_request(request).await {
                Some(CacheReply::Created(_) | CacheReply::Opened(_)) => {
                    return self.open_until(name, deadline).await;
                }
                // Not set up yet: the control leader does that shortly.
                Some(CacheReply::Refused(Refusal::NotSetUp)) | None => {}
                Some(CacheReply::Refused(r)) => return Err(refusal(r)),
                Some(other) => {
                    return Err(CacheError::Config(format!("unexpected reply {other:?}")));
                }
            }
            if Instant::now() >= deadline {
                return Err(CacheError::Timeout);
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    /// Open cache `name`, which must exist.
    pub async fn open(&self, name: &str) -> Result<CacheHandle<T>, CacheError> {
        self.inner.fetch_table().await;
        let view = self.inner.view();
        let record = view.caches.get(name).ok_or(CacheError::NotFound)?;
        Ok(self.handle(name, record.id, record.spec.clone()))
    }

    async fn open_until(
        &self,
        name: &str,
        deadline: Instant,
    ) -> Result<CacheHandle<T>, CacheError> {
        loop {
            self.inner.fetch_table().await;
            let view = self.inner.view();
            if let Some(record) = view.caches.get(name) {
                return Ok(self.handle(name, record.id, record.spec.clone()));
            }
            if Instant::now() >= deadline {
                return Err(CacheError::Timeout);
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    fn handle(&self, name: &str, id: u64, spec: CacheSpec) -> CacheHandle<T> {
        CacheHandle {
            inner: self.inner.clone(),
            name: name.into(),
            id,
            spec: Arc::new(spec),
            metrics: Arc::new(ReadMetrics::new(name)),
        }
    }

    /// Delete cache `name` and every entry in it.
    pub async fn delete(&self, name: &str) -> Result<(), CacheError> {
        self.inner.check_running()?;
        let request = LeaderRequest::Delete {
            name: name.to_owned(),
        };
        match self.inner.leader_request(request).await {
            Some(CacheReply::Done) => {
                self.inner.fetch_table().await;
                Ok(())
            }
            Some(CacheReply::Refused(r)) => Err(refusal(r)),
            _ => Err(CacheError::Timeout),
        }
    }
}

impl<T: Transport> CacheHandle<T> {
    /// The cache's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The cache's id, unique for the cluster's lifetime.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// The cache's settings.
    pub fn spec(&self) -> &CacheSpec {
        &self.spec
    }

    /// The partition `key` belongs to.
    pub fn partition(&self, key: &[u8]) -> u32 {
        crate::partition_of(key, self.inner.view().partitions.max(1))
    }

    /// Read `key`: from the near cache if the cache has one, else with the cache's default
    /// read mode.
    pub async fn get(&self, key: &[u8]) -> Result<Option<CacheEntry>, CacheError> {
        match &self.spec.near {
            Some(near) => self.near_get(key, near).await,
            None => self.get_with(key, self.spec.default_read).await,
        }
    }

    /// A near-cache read: a fresh local entry, else a primary read that is kept.
    async fn near_get(
        &self,
        key: &[u8],
        near: &NearSpec,
    ) -> Result<Option<CacheEntry>, CacheError> {
        check_key(key)?;
        let inner = &self.inner;
        let now = inner.clock.now();
        if let Some((value, version)) = inner.with_near(self.id, near, |s| s.get(key, now)) {
            self.metrics.near_hits.increment(1);
            return Ok(Some(CacheEntry { value, version }));
        }
        self.metrics.near_misses.increment(1);
        let deadline = Instant::now() + inner.settings.request_timeout;
        loop {
            inner.check_running()?;
            let view = inner.view();
            if view.cache_by_id(self.id).is_none() {
                return Err(CacheError::NotFound);
            }
            let partition = crate::partition_of(key, view.partitions.max(1));
            if let Some(primary) = view.table[partition as usize].primary() {
                let mark = inner.with_near(self.id, near, |s| s.mark(partition));
                // Counted from before the request: the entry is no older than that.
                let sent = inner.clock.now();
                let request = Request::NearRead {
                    cache: self.id,
                    partition,
                    key: key.to_vec(),
                    reader: inner.process,
                    subscribe_ms: near.max_staleness_ms,
                };
                match self.ask(&primary, &request).await {
                    Some(Response::NearValue { found, epoch }) => {
                        let found = found.map(|(value, version)| (Bytes::from(value), version));
                        self.metrics.read(&found);
                        inner.with_near(self.id, near, |s| {
                            s.fill(partition, key, found.clone(), epoch, mark, sent);
                        });
                        return Ok(found.map(|(value, version)| CacheEntry { value, version }));
                    }
                    Some(Response::NotOwner { .. }) => inner.refresh_now(),
                    Some(Response::Failed(e)) => return Err(e),
                    _ => {}
                }
            }
            if Instant::now() >= deadline {
                return Err(CacheError::Timeout);
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    /// Before this node writes `key`: where its near entry's partition stands.
    fn near_mark(&self, key: &[u8]) -> Option<(u32, Mark)> {
        let near = self.spec.near.as_ref()?;
        let partition = self.partition(key);
        Some((
            partition,
            self.inner.with_near(self.id, near, |s| s.mark(partition)),
        ))
    }

    /// After this node wrote `key`: keep what it wrote in its near cache, or drop the entry.
    fn near_written(
        &self,
        key: &[u8],
        mark: Option<(u32, Mark)>,
        written: Option<(Bytes, CacheVersion)>,
    ) {
        let (Some(near), Some((partition, mark))) = (&self.spec.near, mark) else {
            return;
        };
        let now = self.inner.clock.now();
        self.inner.with_near(self.id, near, |s| {
            s.own_write(partition, key, written, mark, now);
        });
    }

    /// Read `key` with `mode`.
    pub async fn get_with(
        &self,
        key: &[u8],
        mode: CacheRead,
    ) -> Result<Option<CacheEntry>, CacheError> {
        check_key(key)?;
        let inner = &self.inner;
        let deadline = Instant::now() + inner.settings.request_timeout;
        loop {
            inner.check_running()?;
            let view = inner.view();
            if view.cache_by_id(self.id).is_none() {
                return Err(CacheError::NotFound);
            }
            let partition = crate::partition_of(key, view.partitions.max(1));
            let info = view.table[partition as usize].clone();
            let request = |primary| Request::Read {
                cache: self.id,
                partition,
                key: key.to_vec(),
                primary,
            };
            // Copies to try, in order, and whether each is asked as the primary.
            let mut order: Vec<(ProcessId, bool)> = Vec::new();
            if mode == CacheRead::Nearest {
                let zone = inner.process;
                let mut backups: Vec<ProcessId> = info.in_sync.clone();
                backups.sort_by_key(|p| *p != zone);
                order.extend(backups.into_iter().map(|p| (p, info.primary() == Some(p))));
            } else if let Some(primary) = info.primary() {
                // Only the primary: a backup may hold a write the primary hasn't applied,
                // or miss one after it fell out of sync, so reading it could go back in time.
                order.push((primary, true));
            }
            for (process, as_primary) in order {
                let response = self.ask(&process, &request(as_primary)).await;
                match response {
                    Some(Response::Value(found)) => {
                        self.metrics.read(&found);
                        return Ok(found.map(|(value, version)| CacheEntry {
                            value: Bytes::from(value),
                            version,
                        }));
                    }
                    Some(Response::NotOwner { .. }) => {
                        inner.refresh_now();
                        break;
                    }
                    Some(Response::Failed(e)) => return Err(e),
                    // Reachable but not ready: wait for it rather than read a backup.
                    Some(Response::Unavailable(_)) if as_primary => break,
                    _ => continue,
                }
            }
            if Instant::now() >= deadline {
                return Err(CacheError::Timeout);
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    /// Write `key` with the cache's default TTL.
    pub async fn put(
        &self,
        key: &[u8],
        value: impl Into<Bytes>,
    ) -> Result<CacheVersion, CacheError> {
        let value = value.into();
        let op = WriteOp::Put {
            key: key.to_vec(),
            value: value.to_vec(),
            ttl_ms: None,
        };
        self.put_op(key, value, op).await
    }

    /// Send a put, keeping the near cache in step.
    async fn put_op(
        &self,
        key: &[u8],
        value: Bytes,
        op: WriteOp,
    ) -> Result<CacheVersion, CacheError> {
        let mark = self.near_mark(key);
        let result = match self.write(op).await {
            Ok(r) => self.version_of(r),
            Err(e) => Err(e),
        };
        let written = result.as_ref().ok().map(|v| (value, *v));
        self.near_written(key, mark, written);
        result
    }

    /// Write `key`, to expire after `ttl`.
    pub async fn put_with_ttl(
        &self,
        key: &[u8],
        value: impl Into<Bytes>,
        ttl: Duration,
    ) -> Result<CacheVersion, CacheError> {
        if ttl.is_zero() {
            return Err(CacheError::Config("a TTL must be above zero".into()));
        }
        let value = value.into();
        let op = WriteOp::Put {
            key: key.to_vec(),
            value: value.to_vec(),
            ttl_ms: Some(u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX).max(1)),
        };
        self.put_op(key, value, op).await
    }

    /// Write `key` if its version is `expected`; `None` creates it only if absent. Fails
    /// with `VersionMismatch` otherwise.
    pub async fn put_if(
        &self,
        key: &[u8],
        expected: Option<CacheVersion>,
        value: impl Into<Bytes>,
    ) -> Result<CacheVersion, CacheError> {
        let value = value.into();
        let op = WriteOp::PutIf {
            key: key.to_vec(),
            expected,
            value: value.to_vec(),
            ttl_ms: None,
        };
        self.put_op(key, value, op).await
    }

    /// Delete `key`. Returns whether it was present.
    pub async fn delete(&self, key: &[u8]) -> Result<bool, CacheError> {
        let mark = self.near_mark(key);
        let result = self.write(WriteOp::Delete { key: key.to_vec() }).await;
        self.near_written(key, mark, None);
        match result? {
            WriteResult::Deleted(present) => Ok(present),
            other => Err(CacheError::Config(format!("unexpected result {other:?}"))),
        }
    }

    fn version_of(&self, result: WriteResult) -> Result<CacheVersion, CacheError> {
        match written(result)? {
            WriteResult::Written(version) => Ok(version),
            other => Err(CacheError::Config(format!("unexpected result {other:?}"))),
        }
    }

    /// Send a write to its partition's primary until it is acknowledged. A resend carries
    /// the same `(client, seq)`, so it takes effect once.
    async fn write(&self, op: WriteOp) -> Result<WriteResult, CacheError> {
        check_key(op.key())?;
        if op.entry_bytes() > self.spec.max_entry_bytes {
            return Err(CacheError::TooLarge);
        }
        let inner = &self.inner;
        let seq = inner.seq.fetch_add(1, Ordering::Relaxed);
        let deadline = Instant::now() + inner.settings.request_timeout;
        loop {
            inner.check_running()?;
            let view = inner.view();
            if view.cache_by_id(self.id).is_none() {
                return Err(CacheError::NotFound);
            }
            let partition = crate::partition_of(op.key(), view.partitions.max(1));
            let request = Request::Write {
                cache: self.id,
                partition,
                client: inner.client,
                seq,
                op: op.clone(),
            };
            if let Some(primary) = view.table[partition as usize].primary() {
                match self.ask(&primary, &request).await {
                    Some(Response::Written(result)) => return Ok(result),
                    Some(Response::Failed(e)) => return Err(e),
                    Some(Response::NotOwner { .. }) => inner.refresh_now(),
                    other => tracing::debug!(?other, "cache write not done yet"),
                }
            }
            if Instant::now() >= deadline {
                return Err(CacheError::Timeout);
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    /// Send `request` to `process`, or handle it here if it is this node.
    async fn ask(&self, process: &ProcessId, request: &Request) -> Option<Response> {
        let inner = &self.inner;
        if *process == inner.process {
            return Some(inner.handle(request.clone()).await);
        }
        let addr = inner.addr_of(process)?;
        // A write may wait for a slow backup to be dropped first.
        let timeout = inner.settings.rpc_timeout + self.spec.backup_timeout() * 3;
        inner.send(addr, request, timeout).await.ok()
    }
}

fn check_key(key: &[u8]) -> Result<(), CacheError> {
    if key.is_empty() || key.len() > MAX_KEY {
        Err(CacheError::InvalidKey)
    } else {
        Ok(())
    }
}
