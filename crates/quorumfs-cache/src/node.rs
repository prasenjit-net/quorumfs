//! A node's cache service: its partition copies, the primary write path with in-sync
//! replication, backups following primaries, moves of copies between nodes, near caches,
//! the table kept fresh from the control leader, and the control leader's placement,
//! failover and rebalancing duties.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_control::{Control, ControlReply, ExtId};
use quorumfs_membership::{Membership, ProcessId};
use quorumfs_transport::{Clock, Transport};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use crate::config::{CacheError, CacheVersion};
use crate::data::{CacheLimits, Change, PartitionData, WriteOp, WriteResult};
use crate::near::NearStore;
use crate::placement::{self, Candidate};
use crate::state::{CacheOp, CacheReply, CacheState, CacheTable, PartitionInfo, TableOp};
use crate::wire::{CACHE_SERVICE, LeaderRequest, NEAR_SERVICE, Request, Response};

/// Wait between attempts at something that should soon succeed.
pub(crate) const RETRY: Duration = Duration::from_millis(50);
/// How often the control leader checks placement.
const PLAN_EVERY: Duration = Duration::from_millis(500);
/// How long a drain waits with no copy moving before it gives up.
pub const DRAIN_STALL: Duration = Duration::from_secs(10);
/// How often primaries remove expired entries.
const EXPIRE_EVERY: Duration = Duration::from_secs(1);

/// A node's cache memory, in bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryUse {
    /// What the node may reserve.
    pub budget: u64,
    /// What its partition copies and near caches reserve.
    pub reserved: u64,
    /// What their entries use: keys plus values.
    pub used: u64,
}

/// A node's cache service settings.
#[derive(Clone, Debug)]
pub struct CacheNodeSettings {
    /// This node's cache budget, in bytes, shared by every cache.
    pub budget: u64,
    /// The partition count the bootstrap node sets; ignored once the cluster has one.
    pub partitions: u32,
    /// How long a cache call may take before it fails with `Timeout`.
    pub request_timeout: Duration,
    /// Timeout of one request to another node.
    pub rpc_timeout: Duration,
    /// How often the node fetches the table from the control leader.
    pub refresh_every: Duration,
    /// How long the control leader waits past a node lease's expiry before failing its
    /// partitions over: `node_lease_ttl × max_clock_drift`.
    pub failover_grace: Duration,
    /// How often primaries check their backups.
    pub maintain_every: Duration,
    /// Partitions the control leader moves at once when rebalancing or draining.
    pub max_moves: usize,
}

impl CacheNodeSettings {
    /// Defaults for a node with `budget` bytes.
    pub fn new(budget: u64) -> Self {
        Self {
            budget,
            partitions: 256,
            request_timeout: Duration::from_secs(30),
            rpc_timeout: Duration::from_secs(1),
            refresh_every: Duration::from_millis(200),
            failover_grace: Duration::from_millis(100),
            maintain_every: Duration::from_millis(250),
            max_moves: 16,
        }
    }
}

/// A backup's place in its primary's stream.
#[derive(Debug, Default)]
struct Follow {
    /// The primary followed, and its tenure.
    primary: Option<ProcessId>,
    tenure: u64,
    lsn: u64,
    /// The data lineage this copy holds.
    lineage: u64,
    /// The highest partition epoch a primary sent this copy at.
    epoch: u64,
}

/// A primary's state, held for the whole of each write, so writes to a partition are
/// replicated and applied one at a time.
#[derive(Debug, Default)]
struct Primary {
    /// This node's count of tenures it has started, across partitions; 0 before one.
    tenure: u64,
    /// The node-lease epoch the tenure started under: a lapse ends the tenure.
    lease_epoch: u64,
    lsn: u64,
    version_epoch: u64,
    version_seq: u64,
    /// Backups synced in this tenure, which receive every change.
    following: BTreeSet<ProcessId>,
    last_expiry: Option<Duration>,
}

/// One local copy of a partition.
#[derive(Debug, Default)]
struct Copy {
    data: Mutex<PartitionData>,
    follow: Mutex<Follow>,
    primary: tokio::sync::Mutex<Primary>,
    /// The tenure serving primary reads and writes; 0 when this copy isn't serving.
    serving: AtomicU64,
    /// The node-lease epoch of the serving tenure.
    serving_lease: AtomicU64,
    /// A primary handing its copy to a joining node stops serving at this partition epoch,
    /// for good: it serves again only under a later epoch that still names it.
    fenced: AtomicU64,
    /// Near caches to send this partition's invalidations to, until when.
    subscribers: Mutex<HashMap<ProcessId, Duration>>,
}

impl Copy {
    fn stop_serving(&self) {
        self.serving.store(0, Ordering::Release);
    }
}

/// The control leader's memory of when it first saw each node lease expired.
#[derive(Debug, Default)]
struct LeaderState {
    expired_since: HashMap<ProcessId, Instant>,
}

pub(crate) struct Inner<T: Transport> {
    control: Arc<Control<T>>,
    membership: Arc<Membership>,
    transport: T,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) settings: CacheNodeSettings,
    pub(crate) process: ProcessId,
    view: watch::Sender<Arc<CacheTable>>,
    refresh: Notify,
    /// The control leader's address, as last seen.
    leader_hint: Mutex<Option<SocketAddr>>,
    copies: Mutex<BTreeMap<u32, Arc<Copy>>>,
    leader: Mutex<LeaderState>,
    pub(crate) client: u64,
    pub(crate) seq: AtomicU64,
    tenures: AtomicU64,
    stopped: AtomicBool,
    /// This node's near caches, by cache id.
    near: Mutex<HashMap<u64, NearStore>>,
    /// Invalidations to send: the subscribers, and the request.
    invalidations: mpsc::UnboundedSender<(Vec<ProcessId>, Request)>,
}

/// A node's cache service.
pub struct CacheNode<T: Transport> {
    pub(crate) inner: Arc<Inner<T>>,
    tasks: Vec<AbortHandle>,
}

impl<T: Transport> std::fmt::Debug for CacheNode<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheNode")
            .field("process", &self.inner.process)
            .finish_non_exhaustive()
    }
}

impl<T: Transport> Drop for CacheNode<T> {
    fn drop(&mut self) {
        self.abort();
    }
}

impl<T: Transport> CacheNode<T> {
    /// Start the cache service on a node whose control group runs the
    /// [`CacheState`](crate::CacheState) extension.
    pub fn start(
        control: Arc<Control<T>>,
        membership: Arc<Membership>,
        transport: T,
        clock: Arc<dyn Clock>,
        settings: CacheNodeSettings,
    ) -> Result<Self, CacheError> {
        if settings.partitions == 0 {
            return Err(CacheError::Config("partitions must be above zero".into()));
        }
        let incoming = transport
            .serve(CACHE_SERVICE)
            .map_err(|e| CacheError::Config(format!("serving cache traffic: {e}")))?;
        let near_incoming = transport
            .serve(NEAR_SERVICE)
            .map_err(|e| CacheError::Config(format!("serving near-cache traffic: {e}")))?;
        let (invalidations, outgoing) = mpsc::unbounded_channel();
        let process = control.process();
        let client = {
            use std::hash::BuildHasher;
            std::collections::hash_map::RandomState::new().hash_one((process, clock.wall_ms()))
        };
        let inner = Arc::new(Inner {
            control,
            membership,
            transport,
            clock,
            settings,
            process,
            view: watch::Sender::new(Arc::new(CacheTable::default())),
            refresh: Notify::new(),
            leader_hint: Mutex::new(None),
            copies: Mutex::new(BTreeMap::new()),
            leader: Mutex::new(LeaderState::default()),
            client,
            seq: AtomicU64::new(1),
            tenures: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
            near: Mutex::new(HashMap::new()),
            invalidations,
        });
        let tasks = vec![
            tokio::spawn(inner.clone().serve(incoming)).abort_handle(),
            tokio::spawn(inner.clone().serve(near_incoming)).abort_handle(),
            tokio::spawn(inner.clone().invalidate_loop(outgoing)).abort_handle(),
            tokio::spawn(inner.clone().refresh_loop()).abort_handle(),
            tokio::spawn(inner.clone().maintain_loop()).abort_handle(),
            tokio::spawn(inner.clone().leader_loop()).abort_handle(),
        ];
        Ok(Self { inner, tasks })
    }

    /// The table as this node last saw it.
    pub fn table(&self) -> Arc<CacheTable> {
        self.inner.view.borrow().clone()
    }

    /// This node's cache memory: its budget, what its partition copies and near caches
    /// reserve, and what their entries use.
    pub fn memory(&self) -> MemoryUse {
        let inner = &self.inner;
        let copies: Vec<Arc<Copy>> = inner
            .copies
            .lock()
            .expect("copies lock")
            .values()
            .cloned()
            .collect();
        let data: u64 = copies
            .iter()
            .map(|c| c.data.lock().expect("data lock").total_bytes())
            .sum();
        let near: u64 = inner
            .near
            .lock()
            .expect("near lock")
            .values()
            .map(NearStore::bytes)
            .sum();
        MemoryUse {
            budget: inner.settings.budget,
            reserved: inner.view().reserved(&inner.process),
            used: data + near,
        }
    }

    /// Wait until this node's table satisfies `ready`, up to `timeout`.
    pub async fn wait_for_table(
        &self,
        timeout: Duration,
        ready: impl Fn(&CacheTable) -> bool,
    ) -> bool {
        let mut rx = self.inner.view.subscribe();
        tokio::time::timeout(timeout, async {
            loop {
                if ready(&rx.borrow_and_update()) {
                    return;
                }
                if rx.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        })
        .await
        .is_ok()
    }

    /// Wait until the control group has recorded this node's budget, so placement can give
    /// it copies.
    pub async fn registered(&self) {
        let me = self.inner.process;
        let mut rx = self.inner.view.subscribe();
        loop {
            if rx.borrow_and_update().budgets.contains_key(&me) {
                return;
            }
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// Bytes this node's copy of `partition` holds for `cache`, if it holds a copy.
    pub fn copy_bytes(&self, partition: u32, cache: u64) -> Option<u64> {
        let copy = self.inner.copy(partition)?;
        let bytes = copy.data.lock().expect("data lock").bytes(cache);
        Some(bytes)
    }

    /// The local entry for `key` in this node's copy of its partition, whatever its role.
    pub fn peek(&self, cache: u64, key: &[u8]) -> Option<(Bytes, CacheVersion)> {
        let view = self.table();
        let partition = crate::partition_of(key, view.partitions.max(1));
        let copy = self.inner.copy(partition)?;
        let now = self.inner.clock.now();
        copy.data
            .lock()
            .expect("data lock")
            .get(cache, key, now, false)
    }

    /// Whether this node serves `partition` as its primary right now.
    pub fn is_serving(&self, partition: u32) -> bool {
        self.inner
            .copy(partition)
            .is_some_and(|c| c.serving.load(Ordering::Acquire) != 0)
    }

    /// Move every copy this node holds to other nodes, before it leaves: wait until it holds
    /// none, up to `timeout`, or until no copy has moved for [`DRAIN_STALL`] (no node can
    /// take them). Then it takes copies again and fails with `Timeout`.
    pub async fn drain(&self, timeout: Duration) -> Result<(), CacheError> {
        let inner = &self.inner;
        inner.check_running()?;
        let me = inner.process;
        let deadline = Instant::now() + timeout;
        let set = |draining| LeaderRequest::Drain {
            process: me,
            draining,
        };
        loop {
            if matches!(
                inner.leader_request(set(true)).await,
                Some(CacheReply::Done)
            ) {
                break;
            }
            if Instant::now() >= deadline {
                return Err(CacheError::Timeout);
            }
            tokio::time::sleep(RETRY).await;
        }
        inner.refresh_now();
        let mut rx = inner.view.subscribe();
        let mut held = usize::MAX;
        let mut progress = Instant::now();
        loop {
            let (now_held, moving, stuck) = {
                let t = rx.borrow_and_update();
                if t.draining.contains(&me) {
                    let mine: Vec<&PartitionInfo> =
                        t.table.iter().filter(|p| p.slot(&me).is_some()).collect();
                    let moving = mine
                        .iter()
                        .any(|p| p.joining.is_some_and(|j| j.replaces == me));
                    // No node could take any of them: every other one holds a copy already.
                    let others: Vec<&ProcessId> = t
                        .budgets
                        .keys()
                        .filter(|p| **p != me && !t.draining.contains(p))
                        .collect();
                    let stuck = !mine.is_empty()
                        && mine
                            .iter()
                            .all(|p| others.iter().all(|o| p.slot(o).is_some()));
                    (mine.len(), moving, stuck)
                } else {
                    (usize::MAX, true, false)
                }
            };
            if now_held == 0 {
                return Ok(());
            }
            let now = Instant::now();
            if now_held < held || moving {
                progress = now;
            }
            held = held.min(now_held);
            if stuck || now >= deadline || now.duration_since(progress) >= DRAIN_STALL {
                break;
            }
            let _ = tokio::time::timeout(PLAN_EVERY, rx.changed()).await;
        }
        let _ = inner.leader_request(set(false)).await;
        Err(CacheError::Timeout)
    }

    /// Stop the service at once.
    pub fn abort(&self) {
        self.inner.stopped.store(true, Ordering::Release);
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl<T: Transport> Inner<T> {
    pub(crate) fn view(&self) -> Arc<CacheTable> {
        self.view.borrow().clone()
    }

    /// Run `f` on cache `id`'s near store, made on first use.
    pub(crate) fn with_near<R>(
        &self,
        id: u64,
        spec: &crate::config::NearSpec,
        f: impl FnOnce(&mut NearStore) -> R,
    ) -> R {
        let mut near = self.near.lock().expect("near lock");
        f(near
            .entry(id)
            .or_insert_with(|| NearStore::new(spec.clone())))
    }

    pub(crate) fn check_running(&self) -> Result<(), CacheError> {
        if self.stopped.load(Ordering::Acquire) {
            Err(CacheError::Shutdown)
        } else {
            Ok(())
        }
    }

    fn copy(&self, partition: u32) -> Option<Arc<Copy>> {
        self.copies
            .lock()
            .expect("copies lock")
            .get(&partition)
            .cloned()
    }

    fn copy_or_create(&self, partition: u32) -> Arc<Copy> {
        self.copies
            .lock()
            .expect("copies lock")
            .entry(partition)
            .or_default()
            .clone()
    }

    /// Ask for a fresh table now.
    pub(crate) fn refresh_now(&self) {
        self.refresh.notify_one();
    }

    /// Where `process` takes cache traffic.
    pub(crate) fn addr_of(&self, process: &ProcessId) -> Option<SocketAddr> {
        if *process == self.process {
            return Some(self.transport.local_addr());
        }
        self.membership
            .members()
            .into_iter()
            .find(|m| m.id.process() == *process)
            .and_then(|m| m.meta.map(|meta| meta.data_addr))
    }

    /// The value of `tag` on `process`'s node: `None` until its metadata is known, then
    /// `Some(None)` if it has no such tag.
    fn tag_of(&self, process: &ProcessId, tag: &str) -> Option<Option<String>> {
        if *process == self.process {
            return Some(self.membership.local_meta().tags.get(tag).cloned());
        }
        self.membership
            .members()
            .into_iter()
            .find(|m| m.id.process() == *process)
            .and_then(|m| m.meta.map(|meta| meta.tags.get(tag).cloned()))
    }

    pub(crate) async fn send(
        &self,
        to: SocketAddr,
        request: &Request,
        timeout: Duration,
    ) -> Result<Response, String> {
        let reply = self
            .transport
            .request(to, CACHE_SERVICE, Bytes::from(request.encode()), timeout)
            .await
            .map_err(|e| e.to_string())?;
        postcard::from_bytes(&reply).map_err(|e| format!("undecodable response: {e}"))
    }

    // ---- Serving requests ----

    async fn serve(
        self: Arc<Self>,
        mut incoming: tokio::sync::mpsc::Receiver<quorumfs_transport::Incoming>,
    ) {
        while let Some(request) = incoming.recv().await {
            let inner = self.clone();
            tokio::spawn(async move {
                inner.clock.until_running().await;
                let response = match postcard::from_bytes::<Request>(&request.body) {
                    Ok(req) => inner.handle(req).await,
                    Err(_) => Response::Unavailable("undecodable cache request".into()),
                };
                inner.clock.until_running().await;
                request.respond(Bytes::from(response.encode()));
            });
        }
    }

    pub(crate) async fn handle(&self, request: Request) -> Response {
        if self.stopped.load(Ordering::Acquire) {
            return Response::Unavailable("stopped".into());
        }
        match request {
            Request::Write {
                cache,
                partition,
                client,
                seq,
                op,
            } => self.write(cache, partition, client, seq, op).await,
            Request::Read {
                cache,
                partition,
                key,
                primary,
            } => self.read(cache, partition, &key, primary),
            Request::Replicate {
                partition,
                epoch,
                primary,
                tenure,
                lsn,
                changes,
            } => self.on_replicate(partition, epoch, primary, tenure, lsn, &changes),
            Request::Sync {
                partition,
                epoch,
                primary,
                tenure,
                lsn,
                lineage,
                snapshot,
            } => {
                if let Some(stale) = self.stale_sender(partition, epoch, primary) {
                    return stale;
                }
                let copy = self.copy_or_create(partition);
                let now = self.clock.now();
                *copy.data.lock().expect("data lock") = PartitionData::restore(snapshot, now);
                let mut follow = copy.follow.lock().expect("follow lock");
                *follow = Follow {
                    primary: Some(primary),
                    tenure,
                    lsn,
                    lineage,
                    epoch: epoch.max(follow.epoch),
                };
                Response::Acked
            }
            Request::Table { have } => self.table_since(have),
            Request::Leader(request) => self.on_leader_request(request).await,
            Request::NearRead {
                cache,
                partition,
                key,
                reader,
                subscribe_ms,
            } => self.near_read(cache, partition, &key, reader, subscribe_ms),
            Request::Invalidate {
                partition,
                epoch,
                keys,
            } => {
                self.on_invalidate(partition, epoch, &keys);
                Response::Acked
            }
        }
    }

    /// A primary read that also subscribes `reader`'s near cache to the partition's
    /// invalidations. The subscription comes first, so every change applied after the read
    /// is sent to it.
    fn near_read(
        &self,
        cache: u64,
        partition: u32,
        key: &[u8],
        reader: ProcessId,
        subscribe_ms: u64,
    ) -> Response {
        let view = self.view();
        let Some(info) = view.table.get(partition as usize) else {
            return Response::Unavailable("no table yet".into());
        };
        if info.primary() == Some(self.process)
            && let Some(copy) = self.copy(partition)
        {
            let until = self.clock.now() + Duration::from_millis(subscribe_ms);
            copy.subscribers
                .lock()
                .expect("subscribers lock")
                .insert(reader, until);
        }
        match self.read(cache, partition, key, true) {
            Response::Value(found) => Response::NearValue {
                found,
                epoch: info.epoch,
            },
            other => other,
        }
    }

    fn on_invalidate(&self, partition: u32, epoch: u64, keys: &[(u64, Vec<u8>)]) {
        let mut near = self.near.lock().expect("near lock");
        for (cache, key) in keys {
            if let Some(store) = near.get_mut(cache) {
                store.invalidate(partition, epoch, key);
            }
        }
    }

    /// Queue invalidations of the keys `changes` touch, for the partition's subscribers.
    fn send_invalidations(
        &self,
        partition: u32,
        view: &CacheTable,
        epoch: u64,
        copy: &Copy,
        changes: &[Change],
    ) {
        let keys: Vec<(u64, Vec<u8>)> = changes
            .iter()
            .filter_map(|c| match c {
                Change::Put { cache, key, .. } | Change::Delete { cache, key } => {
                    Some((*cache, key.clone()))
                }
                Change::Session { .. } => None,
            })
            .filter(|(cache, _)| {
                view.cache_by_id(*cache)
                    .is_some_and(|(_, r)| r.spec.near.is_some())
            })
            .collect();
        if keys.is_empty() {
            return;
        }
        let now = self.clock.now();
        let targets: Vec<ProcessId> = {
            let mut subscribers = copy.subscribers.lock().expect("subscribers lock");
            subscribers.retain(|_, until| *until > now);
            subscribers.keys().copied().collect()
        };
        if !targets.is_empty() {
            let request = Request::Invalidate {
                partition,
                epoch,
                keys,
            };
            let _ = self.invalidations.send((targets, request));
        }
    }

    /// Send queued invalidations, each on its own: best-effort, as near entries also
    /// expire.
    async fn invalidate_loop(
        self: Arc<Self>,
        mut outgoing: mpsc::UnboundedReceiver<(Vec<ProcessId>, Request)>,
    ) {
        while let Some((targets, request)) = outgoing.recv().await {
            let body = Bytes::from(request.encode());
            for target in targets {
                if target == self.process {
                    if let Request::Invalidate {
                        partition,
                        epoch,
                        keys,
                    } = &request
                    {
                        self.on_invalidate(*partition, *epoch, keys);
                    }
                    continue;
                }
                let Some(addr) = self.addr_of(&target) else {
                    continue;
                };
                let inner = self.clone();
                let body = body.clone();
                tokio::spawn(async move {
                    let timeout = inner.settings.rpc_timeout;
                    let _ = inner
                        .transport
                        .request(addr, NEAR_SERVICE, body, timeout)
                        .await;
                });
            }
        }
    }

    /// `Some(refusal)` if a primary's message about `partition` at `epoch` comes from a
    /// node this one knows is no longer the primary.
    fn stale_sender(&self, partition: u32, epoch: u64, primary: ProcessId) -> Option<Response> {
        let view = self.view();
        let info = view.table.get(partition as usize)?;
        (info.epoch > epoch && info.primary() != Some(primary))
            .then_some(Response::NotOwner { epoch: info.epoch })
    }

    fn on_replicate(
        &self,
        partition: u32,
        epoch: u64,
        primary: ProcessId,
        tenure: u64,
        lsn: u64,
        changes: &[Change],
    ) -> Response {
        if let Some(stale) = self.stale_sender(partition, epoch, primary) {
            return stale;
        }
        let Some(copy) = self.copy(partition) else {
            return Response::NeedSync;
        };
        let mut follow = copy.follow.lock().expect("follow lock");
        if follow.primary != Some(primary) || follow.tenure != tenure || follow.lsn + 1 != lsn {
            return Response::NeedSync;
        }
        let now = self.clock.now();
        copy.data.lock().expect("data lock").apply(changes, now);
        follow.lsn = lsn;
        follow.epoch = follow.epoch.max(epoch);
        Response::Acked
    }

    fn read(&self, cache: u64, partition: u32, key: &[u8], primary: bool) -> Response {
        let view = self.view();
        let Some(info) = view.table.get(partition as usize) else {
            return Response::Unavailable("no table yet".into());
        };
        let Some(copy) = self.copy(partition) else {
            return Response::NotOwner { epoch: info.epoch };
        };
        if primary {
            if info.primary() != Some(self.process) {
                return Response::NotOwner { epoch: info.epoch };
            }
            // Serving under the node-lease epoch its tenure started in: a lapse, after which
            // the partition may have failed over, stops it until a new tenure.
            let serving = copy.serving.load(Ordering::Acquire) != 0
                && self.control.node_lease_epoch()
                    == Some(copy.serving_lease.load(Ordering::Acquire))
                && info.epoch > copy.fenced.load(Ordering::Acquire);
            if !serving {
                return Response::Unavailable("not serving".into());
            }
        } else {
            let lineage = copy.follow.lock().expect("follow lock").lineage;
            if info.slot(&self.process).is_none() || lineage != info.lineage {
                return Response::NotOwner { epoch: info.epoch };
            }
        }
        let now = self.clock.now();
        let found = copy
            .data
            .lock()
            .expect("data lock")
            .get(cache, key, now, primary);
        Response::Value(found.map(|(v, version)| (v.to_vec(), version)))
    }

    // ---- The primary's write path ----

    async fn write(
        &self,
        cache: u64,
        partition: u32,
        client: u64,
        seq: u64,
        op: WriteOp,
    ) -> Response {
        if !self.control.node_lease_valid() {
            return Response::Unavailable("no node lease".into());
        }
        let view = self.view();
        let Some(info) = view.table.get(partition as usize) else {
            return Response::Unavailable("no table yet".into());
        };
        if info.primary() != Some(self.process) {
            return Response::NotOwner { epoch: info.epoch };
        }
        let copy = self.copy_or_create(partition);
        let mut primary = copy.primary.lock().await;
        let (view, info) = match self.primary_ready(partition, &copy, &mut primary).await {
            Ok(ready) => ready,
            Err(response) => return response,
        };
        let Some((cache_name, record)) = view.cache_by_id(cache) else {
            return Response::Failed(CacheError::NotFound);
        };
        if let Some(result) = copy.data.lock().expect("data lock").session(client, seq) {
            return Response::Written(result);
        }
        let share = record.spec.share(view.partitions);
        if op.entry_bytes() > record.spec.max_entry_bytes || op.entry_bytes() > share {
            return Response::Failed(CacheError::TooLarge);
        }
        if primary.version_epoch != info.epoch {
            primary.version_epoch = info.epoch;
            primary.version_seq = 0;
        }
        primary.version_seq += 1;
        let version = CacheVersion {
            epoch: info.epoch,
            seq: primary.version_seq,
        };
        let limits = CacheLimits {
            id: cache,
            share,
            default_ttl: record.spec.default_ttl_ms.map(Duration::from_millis),
        };
        let now = self.clock.now();
        let (mut changes, result) = copy
            .data
            .lock()
            .expect("data lock")
            .plan(limits, &op, version, now);
        // A put's deletes are evictions, to make room for it.
        let evicted = match op {
            WriteOp::Delete { .. } => 0,
            _ => changes
                .iter()
                .filter(|c| matches!(c, Change::Delete { .. }))
                .count(),
        };
        changes.push(Change::Session {
            client,
            seq,
            result,
        });
        if let Err(response) = self
            .replicate(partition, &view, &info, &copy, &mut primary, &changes)
            .await
        {
            return response;
        }
        if evicted > 0 {
            metrics::counter!("quorumfs_cache_evictions_total", "cache" => cache_name.to_owned())
                .increment(evicted as u64);
        }
        self.send_invalidations(partition, &view, info.epoch, &copy, &changes);
        Response::Written(result)
    }

    /// Make sure this node serves `partition` as primary: its tenure started and every
    /// in-sync backup follows it. Returns the table it checked against.
    async fn primary_ready(
        &self,
        partition: u32,
        copy: &Copy,
        primary: &mut Primary,
    ) -> Result<(Arc<CacheTable>, PartitionInfo), Response> {
        let mut refreshed = false;
        for _ in 0..4 {
            let view = self.view();
            let Some(info) = view.table.get(partition as usize).cloned() else {
                return Err(Response::Unavailable("no table yet".into()));
            };
            if info.primary() != Some(self.process) {
                return Err(Response::NotOwner { epoch: info.epoch });
            }
            let Some(lease) = self.control.node_lease_epoch() else {
                return Err(Response::Unavailable("no node lease".into()));
            };
            if info.epoch <= copy.fenced.load(Ordering::Acquire) {
                return Err(Response::Unavailable("handing the partition off".into()));
            }
            let serving = copy.serving.load(Ordering::Acquire);
            if serving == 0 || serving != primary.tenure || primary.lease_epoch != lease {
                copy.stop_serving();
                // A tenure starts only on a table fresh from the control leader: after a
                // lapse of its node lease, this node may have been replaced.
                if !refreshed {
                    refreshed = true;
                    if !self.fetch_table().await {
                        return Err(Response::Unavailable(
                            "the control leader is unreachable".into(),
                        ));
                    }
                    continue;
                }
                self.start_tenure(copy, primary, &info, lease);
            }
            // Every in-sync backup must follow this tenure before a write is acknowledged.
            let missing: Vec<ProcessId> = info
                .in_sync
                .iter()
                .filter(|p| **p != self.process && !primary.following.contains(p))
                .copied()
                .collect();
            if missing.is_empty() {
                self.serve_tenure(copy, primary);
                return Ok((view, info));
            }
            let mut failed = Vec::new();
            for backup in missing {
                if !self
                    .sync_backup(partition, &view, &info, copy, primary, backup)
                    .await
                {
                    failed.push(backup);
                }
            }
            if failed.is_empty() {
                self.serve_tenure(copy, primary);
                return Ok((view, info));
            }
            self.shrink(partition, &info, &failed).await?;
        }
        Err(Response::Unavailable("the partition keeps changing".into()))
    }

    fn serve_tenure(&self, copy: &Copy, primary: &Primary) {
        copy.serving_lease
            .store(primary.lease_epoch, Ordering::Release);
        copy.serving.store(primary.tenure, Ordering::Release);
    }

    fn start_tenure(
        &self,
        copy: &Copy,
        primary: &mut Primary,
        info: &PartitionInfo,
        lease_epoch: u64,
    ) {
        {
            let mut follow = copy.follow.lock().expect("follow lock");
            if follow.lineage != info.lineage {
                // Data from another lineage: the partition started over without it.
                *copy.data.lock().expect("data lock") = PartitionData::default();
                follow.lineage = info.lineage;
            }
            follow.primary = None;
        }
        // Versions keep counting within the epoch: a new tenure never reuses one.
        *primary = Primary {
            tenure: self.tenures.fetch_add(1, Ordering::Relaxed) + 1,
            lease_epoch,
            version_epoch: primary.version_epoch,
            version_seq: primary.version_seq,
            ..Primary::default()
        };
        tracing::debug!(partition = ?info, "primary tenure starts");
    }

    /// Send `backup` this copy, so it follows from the current lsn.
    async fn sync_backup(
        &self,
        partition: u32,
        view: &CacheTable,
        info: &PartitionInfo,
        copy: &Copy,
        primary: &mut Primary,
        backup: ProcessId,
    ) -> bool {
        let Some(position) = info.slot(&backup) else {
            return false;
        };
        let Some(addr) = self.addr_of(&backup) else {
            return false;
        };
        let now = self.clock.now();
        let snapshot = copy
            .data
            .lock()
            .expect("data lock")
            .snapshot(now, |id| kept_at(view, id, position));
        let request = Request::Sync {
            partition,
            epoch: info.epoch,
            primary: self.process,
            tenure: primary.tenure,
            lsn: primary.lsn,
            lineage: info.lineage,
            snapshot,
        };
        let timeout = self.backup_timeout(view) + self.settings.rpc_timeout;
        match self.send(addr, &request, timeout).await {
            Ok(Response::Acked) => {
                primary.following.insert(backup);
                true
            }
            other => {
                tracing::debug!(partition, %backup.addr, ?other, "syncing a backup failed");
                false
            }
        }
    }

    fn backup_timeout(&self, view: &CacheTable) -> Duration {
        view.caches
            .values()
            .map(|r| r.spec.backup_timeout())
            .max()
            .unwrap_or(Duration::from_secs(1))
    }

    /// Stream `changes` to every following backup, then apply them here. A backup that
    /// doesn't acknowledge stops following; an in-sync one is first dropped from the
    /// in-sync set. On error nothing was applied here, and every backup will be synced
    /// again before the next write.
    async fn replicate(
        &self,
        partition: u32,
        view: &CacheTable,
        info: &PartitionInfo,
        copy: &Copy,
        primary: &mut Primary,
        changes: &[Change],
    ) -> Result<(), Response> {
        primary.lsn += 1;
        let lsn = primary.lsn;
        let timeout = self.backup_timeout(view);
        let mut sends = Vec::new();
        for backup in primary.following.clone() {
            let (Some(position), Some(addr)) = (info.slot(&backup), self.addr_of(&backup)) else {
                primary.following.remove(&backup);
                continue;
            };
            let filtered: Vec<Change> = changes
                .iter()
                .filter(|c| c.cache().is_none_or(|id| kept_at(view, id, position)))
                .cloned()
                .collect();
            let request = Request::Replicate {
                partition,
                epoch: info.epoch,
                primary: self.process,
                tenure: primary.tenure,
                lsn,
                changes: filtered,
            };
            sends.push(async move {
                let ok = matches!(
                    self.send(addr, &request, timeout).await,
                    Ok(Response::Acked)
                );
                (backup, ok)
            });
        }
        let results = futures_join(sends).await;
        let failed: Vec<ProcessId> = results
            .into_iter()
            .filter(|(_, ok)| !ok)
            .map(|(p, _)| p)
            .collect();
        for backup in &failed {
            primary.following.remove(backup);
        }
        let in_sync_failed: Vec<ProcessId> = failed
            .iter()
            .filter(|p| info.is_in_sync(p))
            .copied()
            .collect();
        if !in_sync_failed.is_empty()
            && let Err(response) = self.shrink(partition, info, &in_sync_failed).await
        {
            // The backups that did apply the change hold something this copy doesn't:
            // they get the whole copy again before the next write.
            primary.following.clear();
            copy.stop_serving();
            return Err(response);
        }
        let now = self.clock.now();
        copy.data.lock().expect("data lock").apply(changes, now);
        Ok(())
    }

    /// Drop `backups` from `partition`'s in-sync set, and wait until this node's table
    /// shows them out of it.
    async fn shrink(
        &self,
        partition: u32,
        info: &PartitionInfo,
        backups: &[ProcessId],
    ) -> Result<(), Response> {
        let deadline = Instant::now() + self.settings.rpc_timeout * 3;
        let mut expected = info.epoch;
        loop {
            let ops: Vec<TableOp> = backups
                .iter()
                .map(|process| TableOp::Shrink {
                    partition,
                    expected,
                    process: *process,
                })
                .collect();
            tracing::info!(partition, ?backups, "dropping backups from the in-sync set");
            let _ = self.leader_request(LeaderRequest::Table(ops)).await;
            self.fetch_table().await;
            let view = self.view();
            let Some(now) = view.table.get(partition as usize) else {
                return Err(Response::Unavailable("no table".into()));
            };
            if now.primary() != Some(self.process) {
                return Err(Response::NotOwner { epoch: now.epoch });
            }
            if backups.iter().all(|b| !now.is_in_sync(b)) {
                metrics::counter!("quorumfs_cache_in_sync_shrinks_total")
                    .increment(backups.len() as u64);
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Response::Unavailable(
                    "couldn't drop an unresponsive backup".into(),
                ));
            }
            expected = now.epoch;
            tokio::time::sleep(RETRY).await;
        }
    }

    // ---- Requests to the control leader ----

    fn table_since(&self, have: u64) -> Response {
        if !self.control.status().is_leader {
            return self.not_leader();
        }
        let table = self.local_table();
        if table.generation == have {
            Response::Table(None)
        } else {
            Response::Table(Some(Box::new(table)))
        }
    }

    fn not_leader(&self) -> Response {
        let status = self.control.status();
        Response::NotLeader {
            leader: status.leader.and_then(|l| status.addrs.get(&l).copied()),
        }
    }

    /// Send `request` to the control leader: the last known one, then any control member,
    /// following their hints. `None` if none answers as leader.
    async fn to_leader(&self, request: &Request) -> Option<Response> {
        let status = self.control.status();
        if status.is_leader {
            return Some(match request {
                Request::Leader(r) => self.on_leader_request(r.clone()).await,
                Request::Table { have } => self.table_since(*have),
                _ => Response::Unavailable("not a control leader request".into()),
            });
        }
        let mut queue: std::collections::VecDeque<SocketAddr> = std::collections::VecDeque::new();
        queue.extend(*self.leader_hint.lock().expect("hint lock"));
        queue.extend(status.leader.and_then(|l| status.addrs.get(&l).copied()));
        queue.extend(
            self.membership
                .members()
                .into_iter()
                .filter_map(|m| m.meta.filter(|meta| meta.raft_id.is_some()))
                .map(|meta| meta.data_addr),
        );
        let own = self.transport.local_addr();
        let mut tried = BTreeSet::from([own]);
        while let Some(addr) = queue.pop_front() {
            if !tried.insert(addr) {
                continue;
            }
            match self.send(addr, request, self.settings.rpc_timeout).await {
                Ok(Response::NotLeader { leader }) => {
                    if let Some(leader) = leader {
                        queue.push_front(leader);
                    }
                }
                Ok(response) => {
                    *self.leader_hint.lock().expect("hint lock") = Some(addr);
                    return Some(response);
                }
                Err(_) => {}
            }
        }
        *self.leader_hint.lock().expect("hint lock") = None;
        None
    }

    async fn on_leader_request(&self, request: LeaderRequest) -> Response {
        if !self.control.status().is_leader {
            return self.not_leader();
        }
        let op = match request {
            LeaderRequest::Register { process, bytes } => CacheOp::Budget { process, bytes },
            LeaderRequest::Table(ops) => CacheOp::Table(ops),
            LeaderRequest::Create { name, spec } => CacheOp::Create { name, spec },
            LeaderRequest::Delete { name } => CacheOp::Delete { name },
            LeaderRequest::Drain { process, draining } => CacheOp::Drain { process, draining },
        };
        match self.control_write(&op).await {
            Some(reply) => Response::Leader(reply),
            None => self.not_leader(),
        }
    }

    async fn control_write(&self, op: &CacheOp) -> Option<CacheReply> {
        match self.control.write(op.entry()).await {
            Ok(ControlReply::Ext(bytes)) => CacheReply::decode(&bytes),
            Ok(other) => {
                tracing::warn!(?other, "unexpected reply to a cache entry");
                None
            }
            Err(e) => {
                tracing::debug!(error = %e, "writing a cache entry");
                None
            }
        }
    }

    /// Send `request` to the control leader, retrying until `rpc_timeout × 3` passes.
    pub(crate) async fn leader_request(&self, request: LeaderRequest) -> Option<CacheReply> {
        let deadline = Instant::now() + self.settings.rpc_timeout * 3;
        let wrapped = Request::Leader(request);
        loop {
            if let Some(Response::Leader(reply)) = self.to_leader(&wrapped).await {
                return Some(reply);
            }
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    // ---- Keeping the table fresh ----

    fn local_table(&self) -> CacheTable {
        self.control.read(|s| {
            s.extension::<CacheState>(ExtId::CACHE)
                .map(|c| c.table().clone())
                .unwrap_or_default()
        })
    }

    /// Fetch the table from the control leader once, and adopt it if newer. Whether the
    /// leader answered.
    pub(crate) async fn fetch_table(&self) -> bool {
        let have = self.view.borrow().generation;
        let fresh = if self.control.status().is_leader {
            self.local_table()
        } else {
            match self.to_leader(&Request::Table { have }).await {
                Some(Response::Table(Some(table))) => *table,
                Some(Response::Table(None)) => return true,
                _ => return false,
            }
        };
        if fresh.generation > have {
            self.adopt(fresh);
        }
        true
    }

    fn adopt(&self, table: CacheTable) {
        let table = Arc::new(table);
        let mut copies = self.copies.lock().expect("copies lock");
        for (index, info) in table.table.iter().enumerate() {
            let partition = index as u32;
            match info.slot(&self.process) {
                Some(_) => {
                    let copy = copies.entry(partition).or_default();
                    if info.primary() != Some(self.process) {
                        copy.stop_serving();
                    }
                }
                None => {
                    // Only a table at least as new as what the primary last sent drops a
                    // copy, so a backup synced under a newer epoch keeps its data.
                    if let Some(copy) = copies.get(&partition) {
                        let seen = copy.follow.lock().expect("follow lock").epoch;
                        if info.epoch >= seen {
                            copies.remove(&partition);
                        }
                    }
                }
            }
        }
        for copy in copies.values() {
            copy.data
                .lock()
                .expect("data lock")
                .retain_caches(|id| table.cache_by_id(id).is_some());
        }
        drop(copies);
        {
            let mut near = self.near.lock().expect("near lock");
            near.retain(|id, _| table.cache_by_id(*id).is_some());
            for store in near.values_mut() {
                for (index, info) in table.table.iter().enumerate() {
                    store.on_epoch(index as u32, info.epoch);
                }
            }
        }
        self.view.send_replace(table);
    }

    async fn refresh_loop(self: Arc<Self>) {
        loop {
            self.clock.until_running().await;
            self.fetch_table().await;
            self.register().await;
            tokio::select! {
                () = tokio::time::sleep(self.settings.refresh_every) => {}
                () = self.refresh.notified() => {}
            }
        }
    }

    /// Record this node's budget with the control leader, once.
    async fn register(&self) {
        let view = self.view();
        if view.partitions == 0 || view.budgets.get(&self.process) == Some(&self.settings.budget) {
            return;
        }
        self.leader_request(LeaderRequest::Register {
            process: self.process,
            bytes: self.settings.budget,
        })
        .await;
    }

    // ---- Primaries' upkeep ----

    async fn maintain_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.settings.maintain_every).await;
            self.clock.until_running().await;
            let view = self.view();
            for (index, info) in view.table.iter().enumerate() {
                if info.primary() != Some(self.process) {
                    continue;
                }
                let partition = index as u32;
                let copy = self.copy_or_create(partition);
                let Ok(mut primary) = copy.primary.try_lock() else {
                    continue;
                };
                self.maintain(partition, &copy, &mut primary).await;
            }
        }
    }

    async fn maintain(&self, partition: u32, copy: &Copy, primary: &mut Primary) {
        // A hand-off whose outcome isn't known yet: try it again, and do nothing else.
        let fenced = copy.fenced.load(Ordering::Acquire);
        if fenced != 0 {
            let view = self.view();
            if let Some(info) = view.table.get(partition as usize)
                && info.epoch <= fenced
            {
                match info.joining {
                    Some(j) if j.replaces == self.process && info.is_in_sync(&j.process) => {
                        self.finish_move(partition, copy, info, j.process, j.replaces)
                            .await;
                    }
                    _ => {
                        self.fetch_table().await;
                    }
                }
                return;
            }
        }
        let Ok((view, info)) = self.primary_ready(partition, copy, primary).await else {
            return;
        };
        // Bring new backups and the joining copy up to date, then into the in-sync set.
        let catching_up: Vec<ProcessId> = info
            .holders()
            .filter(|p| !info.is_in_sync(p))
            .copied()
            .collect();
        for backup in catching_up {
            if !self
                .sync_backup(partition, &view, &info, copy, primary, backup)
                .await
            {
                continue;
            }
            let op = TableOp::Expand {
                partition,
                expected: info.epoch,
                process: backup,
            };
            let reply = self.leader_request(LeaderRequest::Table(vec![op])).await;
            let epoch = match reply {
                Some(CacheReply::Table(ref results)) => results.first().copied().flatten(),
                _ => None,
            };
            let fresh = self.fetch_table().await;
            let seen = self
                .view()
                .table
                .get(partition as usize)
                .map_or(0, |p| p.epoch);
            match epoch {
                Some(epoch) => {
                    tracing::info!(partition, %backup.addr, "backup joined the in-sync set");
                    // Writes must count it as in sync from now on: not before this node's
                    // table says so.
                    if !fresh || seen < epoch {
                        copy.stop_serving();
                    }
                }
                // Unknown outcome: the backup may be in sync, unknown to this node.
                None if reply.is_none() => copy.stop_serving(),
                None => {}
            }
            // One change per round: the epoch just moved.
            return;
        }
        // A joining copy in sync: swap it in for the copy it replaces.
        if let Some(j) = info.joining
            && info.is_in_sync(&j.process)
        {
            self.finish_move(partition, copy, &info, j.process, j.replaces)
                .await;
            return;
        }
        // Expire entries.
        let now = self.clock.now();
        if primary
            .last_expiry
            .is_none_or(|at| now.saturating_sub(at) >= EXPIRE_EVERY)
        {
            primary.last_expiry = Some(now);
            let expired = copy.data.lock().expect("data lock").expired(now);
            if !expired.is_empty() {
                let _ = self
                    .replicate(partition, &view, &info, copy, primary, &expired)
                    .await;
            }
        }
    }

    /// Swap `joining` in for `replaces`. If this primary hands its own copy off, it stops
    /// serving the partition at this epoch first, so it never serves alongside the new one.
    async fn finish_move(
        &self,
        partition: u32,
        copy: &Copy,
        info: &PartitionInfo,
        joining: ProcessId,
        replaces: ProcessId,
    ) {
        if replaces == self.process {
            copy.fenced.store(info.epoch, Ordering::Release);
            copy.stop_serving();
        }
        let copies: Vec<ProcessId> = info
            .copies
            .iter()
            .map(|p| if *p == replaces { joining } else { *p })
            .collect();
        let op = TableOp::Assign {
            partition,
            expected: info.epoch,
            copies,
            reset: false,
        };
        let reply = self.leader_request(LeaderRequest::Table(vec![op])).await;
        if let Some(CacheReply::Table(results)) = &reply
            && results.first().is_some_and(Option::is_some)
        {
            tracing::info!(partition, from = %replaces.addr, to = %joining.addr, "copy moved");
        }
        self.fetch_table().await;
    }

    // ---- The control leader's duties ----

    async fn leader_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(PLAN_EVERY).await;
            self.clock.until_running().await;
            if !self.control.status().is_leader {
                self.leader
                    .lock()
                    .expect("leader lock")
                    .expired_since
                    .clear();
                continue;
            }
            self.lead_round().await;
        }
    }

    async fn lead_round(&self) {
        let table = self.local_table();
        if table.partitions == 0 {
            self.control_write(&CacheOp::Setup {
                partitions: self.settings.partitions,
            })
            .await;
            return;
        }
        let live: BTreeSet<ProcessId> = self
            .control
            .read(|s| s.core().ids.keys().copied().collect());
        let held: BTreeSet<ProcessId> = table
            .table
            .iter()
            .flat_map(|p| p.holders().copied())
            .collect();
        for process in table.budgets.keys() {
            if !live.contains(process) && !held.contains(process) {
                self.control_write(&CacheOp::Forget { process: *process })
                    .await;
            }
        }
        let now = Instant::now();
        let mut dead = BTreeSet::new();
        let mut usable = BTreeSet::new();
        {
            let mut state = self.leader.lock().expect("leader lock");
            for process in held.iter().chain(table.budgets.keys()) {
                if !live.contains(process) {
                    dead.insert(*process);
                    continue;
                }
                match self.control.node_lease_expired(process) {
                    Some(false) => {
                        state.expired_since.remove(process);
                        usable.insert(*process);
                    }
                    Some(true) => {
                        let since = *state.expired_since.entry(*process).or_insert(now);
                        if now.duration_since(since) >= self.settings.failover_grace {
                            dead.insert(*process);
                        }
                    }
                    None => return,
                }
            }
        }
        let spread_by = table.spread_by().map(str::to_owned);
        let candidates: Vec<Candidate> = table
            .budgets
            .keys()
            .filter(|p| usable.contains(p))
            .map(|p| {
                // A node whose zone isn't known yet takes no copies: it could share one.
                let zone = spread_by.as_deref().map(|tag| self.tag_of(p, tag));
                Candidate {
                    process: *p,
                    zone: zone.clone().flatten().flatten(),
                    accepts: !table.draining.contains(p) && zone.is_none_or(|z| z.is_some()),
                }
            })
            .collect();
        let ops = placement::plan(&table, &candidates, &dead);
        if !ops.is_empty() {
            tracing::info!(changes = ops.len(), ?dead, "cache placement changes");
            // Failovers: changes that replace a partition's dead primary.
            let failover: Vec<bool> = ops
                .iter()
                .map(|op| match op {
                    TableOp::Assign {
                        partition, copies, ..
                    } => table
                        .table
                        .get(*partition as usize)
                        .and_then(PartitionInfo::primary)
                        .is_some_and(|old| dead.contains(&old) && copies.first() != Some(&old)),
                    _ => false,
                })
                .collect();
            if let Some(CacheReply::Table(applied)) = self.control_write(&CacheOp::Table(ops)).await
            {
                let done = failover
                    .iter()
                    .zip(&applied)
                    .filter(|(failover, epoch)| **failover && epoch.is_some())
                    .count();
                metrics::counter!("quorumfs_cache_failovers_total").increment(done as u64);
            }
            return;
        }
        // Moves only while every node holding a copy is well.
        if held.iter().any(|p| !usable.contains(p)) {
            return;
        }
        let moves = placement::rebalance(&table, &candidates, self.settings.max_moves);
        if !moves.is_empty() {
            tracing::info!(moves = moves.len(), "moving cache partitions");
            self.control_write(&CacheOp::Table(moves)).await;
        }
    }
}

/// Whether a copy at `position` keeps cache `id`.
fn kept_at(view: &CacheTable, id: u64, position: usize) -> bool {
    view.cache_by_id(id)
        .is_some_and(|(_, r)| usize::from(r.spec.replicas) > position)
}

/// Run futures concurrently and collect their outputs, in order.
async fn futures_join<F: std::future::Future>(futures: Vec<F>) -> Vec<F::Output> {
    let mut pinned: Vec<_> = futures.into_iter().map(Box::pin).collect();
    let mut outputs: Vec<Option<F::Output>> = pinned.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut pending = false;
        for (future, output) in pinned.iter_mut().zip(outputs.iter_mut()) {
            if output.is_none() {
                match future.as_mut().poll(cx) {
                    std::task::Poll::Ready(v) => *output = Some(v),
                    std::task::Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(())
        }
    })
    .await;
    outputs
        .into_iter()
        .map(|o| o.expect("every future completed"))
        .collect()
}

/// The result of a write that succeeded, or the error to report.
pub(crate) fn written(result: WriteResult) -> Result<WriteResult, CacheError> {
    match result {
        WriteResult::Mismatch(current) => Err(CacheError::VersionMismatch { current }),
        other => Ok(other),
    }
}
