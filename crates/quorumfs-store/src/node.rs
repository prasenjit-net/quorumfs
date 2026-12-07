//! A node's store service: the namespace replicas it hosts, the table kept fresh from the
//! control leader, commands and reads routed to whichever node can serve them, and the
//! control leader's placement duties.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_control::{Control, ControlEntry, ControlReply, ExtId};
use quorumfs_membership::{Membership, ProcessId};
use quorumfs_raft::{
    Group, GroupError, GroupId, GroupRouter, GroupSettings, RaftNodeId, StateMachine,
};
use quorumfs_transport::{Clock, Transport};
use tokio::sync::{Notify, watch};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use crate::config::{NamespaceKind, NamespaceSpec, ReadMode, Recovery, StoreError, Version};
use crate::placement::{self, Candidate};
use crate::sink::{SinkSnapshot, SnapshotSink};
use crate::state::{
    NamespaceRecord, PROTO_RESTORE, StoreEntry, StoreEntryReply, StoreRefusal, StoreState,
    StoreTable,
};
use crate::tree::{
    ClientId, Command, NamespaceTree, Outcome, Refusal, Replay, StoreOp, StoreReply, TreeLimits,
    TreeSnapshot, WatchEvent, valid_key,
};
use crate::wire::{
    KeyInfo, LeaderReply, LeaderRequest, Piece, Request, Response, STORE_SERVICE, ScanEntry,
};

/// Wait between attempts at something that should soon succeed.
const RETRY: Duration = Duration::from_millis(50);
/// How often the control leader looks after the store.
const LEAD_EVERY: Duration = Duration::from_millis(500);
/// How many times the control leader plans a placement again after it stopped fitting.
/// Its plans are serialized, so that takes a write the leader didn't plan, such as one a
/// previous leader committed.
const PLACEMENT_TRIES: usize = 5;
/// How long the control leader waits for nodes it doesn't know well enough to place on yet
/// (their node lease or zone hasn't reached it), when the others can't take a namespace.
const PLACEMENT_WAIT: Duration = Duration::from_secs(5);
/// How long a namespace's leader waits for a new replica to catch up before trying again.
const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(60);
/// A drain gives up when none of the node's replicas has moved for this long.
const DRAIN_STALL: Duration = Duration::from_secs(10);
/// Clock drift allowed for when waiting out a node lease: 10%.
const LEASE_DRIFT: f64 = 1.1;
/// How long a replica holds a watch request open waiting for a change.
pub const WATCH_WAIT: Duration = Duration::from_secs(2);
/// About how many bytes of changes one watch reply carries.
const WATCH_REPLY_BYTES: u64 = (quorumfs_transport::MAX_MESSAGE_BYTES / 4) as u64;
/// The most bytes of values one read or scan reply carries (a scan always carries at
/// least one entry).
const READ_PIECE: u64 = (quorumfs_transport::MAX_MESSAGE_BYTES / 4) as u64;
/// How many times a read of a value in pieces starts over when the value changes midway.
const READ_RESTARTS: usize = 8;

/// A node's store service settings.
#[derive(Clone, Debug)]
pub struct StoreNodeSettings {
    /// This node's store budget, in bytes, shared by every namespace it holds.
    pub budget: u64,
    /// How long a store call may take before it fails with `Timeout`.
    pub request_timeout: Duration,
    /// Timeout of one request to another node.
    pub rpc_timeout: Duration,
    /// How often the node fetches the table from the control leader and starts or stops
    /// its replicas to match.
    pub refresh_every: Duration,
    /// Namespace groups' heartbeat.
    pub heartbeat: Duration,
    /// Namespace groups' election timeout range.
    pub election_timeout: (Duration, Duration),
    /// Where namespace leaders copy their namespaces' snapshots, and restores read them
    /// from. Every node of the cluster should see the same sink.
    pub sink: Option<Arc<dyn SnapshotSink>>,
    /// How often a namespace's leader copies its snapshot to the sink, if it changed.
    pub sink_every: Duration,
}

impl StoreNodeSettings {
    /// Defaults for a node with `budget` bytes.
    pub fn new(budget: u64) -> Self {
        Self {
            budget,
            request_timeout: Duration::from_secs(30),
            rpc_timeout: Duration::from_secs(1),
            refresh_every: Duration::from_millis(200),
            heartbeat: Duration::from_millis(100),
            election_timeout: (Duration::from_millis(500), Duration::from_millis(1000)),
            sink: None,
            sink_every: Duration::from_secs(30),
        }
    }
}

/// One replica this node hosts.
struct Replica {
    epoch: u64,
    /// Its Raft node id.
    id: RaftNodeId,
    initialized: AtomicBool,
    /// Set while a membership change of the group runs from here, as its leader.
    driving: AtomicBool,
    group: Group<NamespaceTree>,
}

/// Sequence numbers for this node's commands, and which are still waiting for a result.
#[derive(Debug, Default)]
struct Sessions {
    next: u64,
    outstanding: BTreeSet<u64>,
}

impl Sessions {
    /// A new seq, and the highest seq every command up to which has its result.
    fn begin(&mut self) -> (u64, u64) {
        self.next += 1;
        let seq = self.next;
        let acked = self.outstanding.first().map_or(seq - 1, |s| s - 1);
        self.outstanding.insert(seq);
        (seq, acked)
    }

    fn end(&mut self, seq: u64) {
        self.outstanding.remove(&seq);
    }
}

pub(crate) struct Inner<T: Transport> {
    control: Arc<Control<T>>,
    membership: Arc<Membership>,
    transport: T,
    router: GroupRouter,
    clock: Arc<dyn Clock>,
    pub(crate) settings: StoreNodeSettings,
    process: ProcessId,
    view: watch::Sender<Arc<StoreTable>>,
    refresh: Notify,
    /// The control leader's address, as last seen.
    leader_hint: Mutex<Option<SocketAddr>>,
    /// Each namespace's leader, as last seen.
    hints: Mutex<HashMap<u64, SocketAddr>>,
    replicas: Mutex<BTreeMap<u64, Arc<Replica>>>,
    reconciling: tokio::sync::Mutex<()>,
    /// Held while the control leader plans and commits a placement, so each plan sees the
    /// ones before it.
    placing: tokio::sync::Mutex<()>,
    client: ClientId,
    sessions: Mutex<Sessions>,
    stopped: AtomicBool,
    /// Raft node ids of replicas this node stopped: never started again, since their
    /// state is gone and Raft would count them as voters that kept it.
    retired: Mutex<BTreeSet<RaftNodeId>>,
    /// On the control leader: since when each process's node lease has been expired.
    expired_since: Mutex<HashMap<ProcessId, Instant>>,
    /// After a forced control recovery: records this node knew that the recovered table
    /// lacks or holds older, by name, still to report. Their replicas keep running
    /// meanwhile.
    adopting: Mutex<BTreeMap<String, NamespaceRecord>>,
    /// The revision each namespace's snapshot was last copied to the sink at, by
    /// namespace id and epoch.
    uploaded: Mutex<HashMap<(u64, u64), u64>>,
}

/// A node's store memory, in bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryUse {
    /// What the node may reserve.
    pub budget: u64,
    /// What its replicas reserve: their data and logs, plus headroom for one snapshot.
    pub reserved: u64,
    /// What its replicas' data uses.
    pub used: u64,
}

/// A node's store service.
pub struct StoreNode<T: Transport> {
    pub(crate) inner: Arc<Inner<T>>,
    tasks: Vec<AbortHandle>,
}

impl<T: Transport> std::fmt::Debug for StoreNode<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreNode")
            .field("process", &self.inner.process)
            .finish_non_exhaustive()
    }
}

impl<T: Transport> Drop for StoreNode<T> {
    fn drop(&mut self) {
        self.abort();
    }
}

impl<T: Transport> StoreNode<T> {
    /// Start the store service on a node whose control group runs the
    /// [`StoreState`] extension, hosting its namespace groups on `router`.
    pub fn start(
        control: Arc<Control<T>>,
        membership: Arc<Membership>,
        transport: T,
        router: GroupRouter,
        clock: Arc<dyn Clock>,
        settings: StoreNodeSettings,
    ) -> Result<Self, StoreError> {
        let incoming = transport
            .serve(STORE_SERVICE)
            .map_err(|e| StoreError::Config(format!("serving store traffic: {e}")))?;
        let process = control.process();
        let client = ClientId {
            node: control.id(),
            handle: {
                use std::hash::BuildHasher;
                std::collections::hash_map::RandomState::new().hash_one((process, clock.wall_ms()))
            },
        };
        let inner = Arc::new(Inner {
            control,
            membership,
            transport,
            router,
            clock,
            settings,
            process,
            view: watch::Sender::new(Arc::new(StoreTable::default())),
            refresh: Notify::new(),
            leader_hint: Mutex::new(None),
            hints: Mutex::new(HashMap::new()),
            replicas: Mutex::new(BTreeMap::new()),
            reconciling: tokio::sync::Mutex::new(()),
            placing: tokio::sync::Mutex::new(()),
            client,
            sessions: Mutex::new(Sessions::default()),
            stopped: AtomicBool::new(false),
            retired: Mutex::new(BTreeSet::new()),
            expired_since: Mutex::new(HashMap::new()),
            adopting: Mutex::new(BTreeMap::new()),
            uploaded: Mutex::new(HashMap::new()),
        });
        let mut tasks = vec![
            tokio::spawn(inner.clone().serve(incoming)).abort_handle(),
            tokio::spawn(inner.clone().refresh_loop()).abort_handle(),
            tokio::spawn(inner.clone().leader_loop()).abort_handle(),
        ];
        if inner.settings.sink.is_some() {
            tasks.push(tokio::spawn(inner.clone().sink_loop()).abort_handle());
        }
        Ok(Self { inner, tasks })
    }

    /// The table as this node last saw it.
    pub fn table(&self) -> Arc<StoreTable> {
        self.inner.view()
    }

    /// This node's store memory: its budget, what its replicas reserve, and what their
    /// data uses.
    pub fn memory(&self) -> MemoryUse {
        let replicas: Vec<Arc<Replica>> = self
            .inner
            .replicas
            .lock()
            .expect("replicas lock")
            .values()
            .cloned()
            .collect();
        MemoryUse {
            budget: self.inner.settings.budget,
            reserved: self.inner.view().reserved(&self.inner.process),
            used: replicas
                .iter()
                .map(|r| r.group.read(NamespaceTree::used))
                .sum(),
        }
    }

    /// Wait until the control group has recorded this node's budget, so placement can give
    /// it replicas.
    pub async fn registered(&self) {
        let me = self.inner.process;
        let mut rx = self.inner.view.subscribe();
        loop {
            if rx.borrow_and_update().budgets.contains_key(&me) {
                return;
            }
            self.inner.refresh.notify_one();
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    /// Wait until this node's table satisfies `ready`, up to `timeout`.
    pub async fn wait_for_table(
        &self,
        timeout: Duration,
        ready: impl Fn(&StoreTable) -> bool,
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

    /// Open namespace `name` as `kind`, creating it with `spec` if it doesn't exist.
    pub async fn create(
        &self,
        name: &str,
        kind: NamespaceKind,
        spec: NamespaceSpec,
    ) -> Result<Namespace<T>, StoreError> {
        self.inner.check_running()?;
        spec.validate().map_err(StoreError::Config)?;
        let request = LeaderRequest::Create {
            name: name.to_owned(),
            kind,
            spec,
        };
        let record = match self.inner.leader_request(request).await {
            Some(LeaderReply::Entry(
                StoreEntryReply::Created(record) | StoreEntryReply::Opened(record),
            )) => record,
            Some(LeaderReply::NotEnoughReplicas) => return Err(StoreError::NotEnoughReplicas),
            Some(LeaderReply::Entry(StoreEntryReply::Refused(refusal))) => {
                return Err(refused(refusal));
            }
            _ => return Err(StoreError::Timeout),
        };
        self.inner.refresh.notify_one();
        Ok(Namespace::new(self.inner.clone(), name, record))
    }

    /// Open namespace `name`, which must exist as `kind`.
    pub async fn open(&self, name: &str, kind: NamespaceKind) -> Result<Namespace<T>, StoreError> {
        self.inner.check_running()?;
        self.inner.fetch_table().await;
        let view = self.inner.view();
        let record = view.namespaces.get(name).ok_or(StoreError::NotFound)?;
        if record.kind != kind {
            return Err(StoreError::ConfigMismatch);
        }
        Ok(Namespace::new(self.inner.clone(), name, record.clone()))
    }

    /// Delete namespace `name` and everything in it, on every node.
    pub async fn delete(&self, name: &str) -> Result<(), StoreError> {
        self.inner.check_running()?;
        let request = LeaderRequest::Delete {
            name: name.to_owned(),
        };
        match self.inner.leader_request(request).await {
            Some(LeaderReply::Entry(StoreEntryReply::Done)) => {
                self.inner.refresh.notify_one();
                Ok(())
            }
            Some(LeaderReply::Entry(StoreEntryReply::Refused(refusal))) => Err(refused(refusal)),
            _ => Err(StoreError::Timeout),
        }
    }

    /// Hand this node's replicas to other nodes before it leaves: wait until it holds none,
    /// up to `timeout`, or until none has moved for a while (no node can take them). Then
    /// it takes replicas again and fails with [`StoreError::NoReplacementTarget`].
    ///
    /// With `shrink`, a replica no node can take is dropped instead: its namespace runs
    /// one voter short until a node returns.
    pub async fn drain(&self, shrink: bool, timeout: Duration) -> Result<(), StoreError> {
        let inner = &self.inner;
        inner.check_running()?;
        let me = inner.process;
        let deadline = Instant::now() + timeout;
        let set = |draining| LeaderRequest::Drain {
            process: me,
            shrink,
            draining,
        };
        loop {
            if matches!(
                inner.leader_request(set(true)).await,
                Some(LeaderReply::Entry(StoreEntryReply::Done))
            ) {
                break;
            }
            if Instant::now() >= deadline {
                return Err(StoreError::Timeout);
            }
            tokio::time::sleep(RETRY).await;
        }
        let mut held = usize::MAX;
        let mut progress = Instant::now();
        loop {
            inner.fetch_table().await;
            let view = inner.view();
            let mine: Vec<&NamespaceRecord> = view.hosted_by(&me).collect();
            if mine.is_empty() {
                return Ok(());
            }
            let now = Instant::now();
            if mine.len() < held || mine.iter().any(|r| r.change.is_some()) {
                progress = now;
            }
            held = held.min(mine.len());
            if now >= deadline || now.duration_since(progress) >= DRAIN_STALL {
                break;
            }
            tokio::time::sleep(inner.settings.refresh_every).await;
        }
        let _ = inner.leader_request(set(false)).await;
        Err(StoreError::NoReplacementTarget)
    }

    /// Start namespace `name` again from its most up-to-date surviving replica, after a
    /// majority of its replicas was lost. An explicit operator call: writes the lost
    /// replicas held that the survivor doesn't are gone.
    ///
    /// Refused while a majority of the replicas holds node leases (the namespace isn't
    /// stalled; the caller may be cut off from it) or while none does. Otherwise the lost
    /// replicas' processes are evicted, so they never serve again; once their node leases
    /// have run out, a new group starts from the survivor's state, and repair adds
    /// replicas back.
    pub async fn force_recover(&self, name: &str) -> Result<Recovery, StoreError> {
        self.inner.check_running()?;
        let request = LeaderRequest::Recover {
            name: name.to_owned(),
        };
        match self.inner.leader_request(request).await {
            Some(LeaderReply::Recovered(recovery)) => {
                self.inner.refresh.notify_one();
                Ok(recovery)
            }
            Some(LeaderReply::RecoveryRefused(why)) => Err(StoreError::RecoveryRefused(why)),
            Some(LeaderReply::Entry(StoreEntryReply::Refused(refusal))) => Err(refused(refusal)),
            _ => Err(StoreError::Timeout),
        }
    }

    /// Create namespace `name` from its snapshot in the snapshot sink, with the kind and
    /// settings it had: on one node first, whose replica starts from the snapshot, then
    /// repair adds the other replicas. Writes after the snapshot was taken are gone;
    /// revisions go on from the snapshot's.
    ///
    /// Fails with [`StoreError::Exists`] if the namespace exists, [`StoreError::NotFound`]
    /// if the sink has no snapshot of it, and [`StoreError::Config`] without a sink or
    /// before the cluster speaks protocol 2.
    pub async fn restore_namespace(&self, name: &str) -> Result<NamespaceRecord, StoreError> {
        self.inner.check_running()?;
        let request = LeaderRequest::Restore {
            name: name.to_owned(),
        };
        match self.inner.leader_request(request).await {
            Some(LeaderReply::Entry(StoreEntryReply::Created(record))) => {
                self.inner.refresh.notify_one();
                Ok(record)
            }
            Some(LeaderReply::NotEnoughReplicas) => Err(StoreError::NotEnoughReplicas),
            Some(LeaderReply::RecoveryRefused(why)) => Err(StoreError::Config(why)),
            Some(LeaderReply::Entry(StoreEntryReply::Refused(refusal))) => Err(refused(refusal)),
            _ => Err(StoreError::Timeout),
        }
    }

    /// Restore every namespace the snapshot sink holds that the cluster lacks, as
    /// [`restore_namespace`](Self::restore_namespace) does: after bootstrapping a cluster
    /// again. Returns the names restored.
    pub async fn restore_all(&self) -> Result<Vec<String>, StoreError> {
        self.inner.check_running()?;
        let sink = self.inner.sink()?;
        let names = tokio::task::spawn_blocking(move || sink.list())
            .await
            .map_err(|e| StoreError::Config(e.to_string()))?
            .map_err(|e| StoreError::Config(format!("listing the snapshot sink: {e}")))?;
        let mut restored = Vec::new();
        for name in names {
            match self.restore_namespace(&name).await {
                Ok(_) => restored.push(name),
                Err(StoreError::Exists) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(restored)
    }

    /// Copy the snapshot of every namespace this node leads to the sink now, if it
    /// changed since the last copy.
    pub async fn sync_sink(&self) {
        self.inner.upload_all().await;
    }

    /// The namespaces this node holds a replica of, by id, with the hash of each replica's
    /// state and its revision.
    pub fn replica_states(&self) -> BTreeMap<u64, (u64, u64)> {
        self.inner
            .replicas
            .lock()
            .expect("replicas lock")
            .iter()
            .map(|(id, r)| (*id, r.group.read(|t| (t.revision(), t.state_hash()))))
            .collect()
    }

    /// Whether this node leads namespace `id`'s group.
    pub fn leads(&self, id: u64) -> bool {
        self.inner
            .replica(id, None)
            .is_some_and(|r| r.group.status().is_leader)
    }

    /// Stop the service and every replica it hosts.
    pub fn abort(&self) {
        self.inner.stopped.store(true, Ordering::Release);
        for task in &self.tasks {
            task.abort();
        }
        let replicas = std::mem::take(&mut *self.inner.replicas.lock().expect("replicas lock"));
        if !replicas.is_empty() {
            tokio::spawn(async move {
                for replica in replicas.into_values() {
                    replica.group.shutdown().await;
                }
            });
        }
    }
}

fn refused(refusal: StoreRefusal) -> StoreError {
    match refusal {
        StoreRefusal::ConfigMismatch => StoreError::ConfigMismatch,
        StoreRefusal::NotEnabled => StoreError::NotEnabled,
        StoreRefusal::InvalidSpec => StoreError::Config("invalid namespace settings".into()),
        StoreRefusal::NotFound => StoreError::NotFound,
        StoreRefusal::Placement => StoreError::NotEnoughReplicas,
        StoreRefusal::Stale => StoreError::Timeout,
        StoreRefusal::Exists => StoreError::Exists,
    }
}

/// A handle on one namespace, for the KV and volume APIs. Cheap to clone.
pub struct Namespace<T: Transport> {
    inner: Arc<Inner<T>>,
    name: Arc<str>,
    record: Arc<NamespaceRecord>,
}

impl<T: Transport> Clone for Namespace<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            name: self.name.clone(),
            record: self.record.clone(),
        }
    }
}

impl<T: Transport> std::fmt::Debug for Namespace<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Namespace")
            .field("name", &self.name)
            .field("id", &self.record.id)
            .finish()
    }
}

/// A value read in pieces: its pieces in order, which together are the whole value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValueRead {
    /// The value's pieces, in order.
    pub pieces: Vec<Bytes>,
    /// The value's version.
    pub version: Version,
    /// The value's length in bytes.
    pub len: u64,
}

impl ValueRead {
    /// The whole value as one buffer: free for a single piece, a copy otherwise.
    pub fn to_bytes(&self) -> Bytes {
        match self.pieces.len() {
            0 => Bytes::new(),
            1 => self.pieces[0].clone(),
            _ => {
                let mut all = bytes::BytesMut::with_capacity(self.len as usize);
                for piece in &self.pieces {
                    all.extend_from_slice(piece);
                }
                all.freeze()
            }
        }
    }
}

/// A page of listed keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListPage {
    /// The keys, in order.
    pub keys: Vec<KeyInfo>,
    /// Whether more keys follow: list again after the last one.
    pub more: bool,
    /// The revision the page was read at.
    pub revision: u64,
}

/// One item of a [`Changes`] stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeItem {
    /// A change to a key under the prefix.
    Change(WatchEvent),
    /// Changes were lost: the replica no longer held them, or the namespace was recovered
    /// under a new epoch. Re-read; changes after this revision follow.
    Resync(u64),
}

/// The changes to the keys under a prefix, in revision order, from the closest replica,
/// moving to another if it fails.
#[derive(Debug)]
pub struct Changes<T: Transport> {
    ns: Namespace<T>,
    prefix: Bytes,
    after: u64,
    epoch: Option<u64>,
    ready: VecDeque<WatchEvent>,
}

impl<T: Transport> Changes<T> {
    /// The revision the stream has delivered changes through.
    pub fn revision(&self) -> u64 {
        self.after
    }

    /// The next change. Fails only once the namespace is gone ([`StoreError::NotFound`])
    /// or the node shuts down; other failures are retried.
    pub async fn next(&mut self) -> Result<ChangeItem, StoreError> {
        loop {
            if let Some(event) = self.ready.pop_front() {
                return Ok(ChangeItem::Change(event));
            }
            let page = match self
                .ns
                .changes(&self.prefix, Some(self.after), WATCH_WAIT)
                .await
            {
                Ok(page) => page,
                Err(e @ (StoreError::NotFound | StoreError::Shutdown)) => return Err(e),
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
                self.ready.clear();
                return Ok(ChangeItem::Resync(page.through));
            }
            self.epoch = Some(page.epoch);
            self.ready.extend(page.events);
            self.after = self.after.max(page.through);
        }
    }
}

/// Changes for a watch, from one replica.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchPage {
    /// The namespace's epoch at the replica: a recovery starts a new one, whose revisions
    /// don't continue the old one's changes.
    pub epoch: u64,
    /// The changes, in revision order.
    pub events: Vec<WatchEvent>,
    /// The revision the changes are complete through: watch on after it.
    pub through: u64,
    /// The replica no longer holds the changes asked for; `through` is its revision.
    pub resync: bool,
}

/// A page of a scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanPage {
    /// The entries, in key order.
    pub entries: Vec<ScanEntry>,
    /// Whether more keys follow: scan again after the last one.
    pub more: bool,
    /// The revision the page was read at.
    pub revision: u64,
}

impl<T: Transport> Namespace<T> {
    fn new(inner: Arc<Inner<T>>, name: &str, record: NamespaceRecord) -> Self {
        Self {
            inner,
            name: name.into(),
            record: Arc::new(record),
        }
    }

    /// The namespace's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The namespace's record, as opened.
    pub fn record(&self) -> &NamespaceRecord {
        &self.record
    }

    /// The namespace's record as this node last saw it: voters change with repair, the
    /// epoch with recovery.
    pub fn current(&self) -> NamespaceRecord {
        self.inner
            .view()
            .namespace_by_id(self.record.id)
            .map_or_else(|| (*self.record).clone(), |(_, r)| r.clone())
    }

    /// Check a key against the namespace's rules before sending it anywhere.
    pub fn check_key(&self, key: &[u8]) -> Result<(), StoreError> {
        if valid_key(self.record.kind, key) {
            Ok(())
        } else {
            Err(self.invalid_key())
        }
    }

    fn invalid_key(&self) -> StoreError {
        match self.record.kind {
            NamespaceKind::Kv => StoreError::InvalidKey,
            NamespaceKind::Volume => StoreError::InvalidPath,
        }
    }

    /// Apply `op` once, through the namespace's leader. Retried until the namespace's
    /// request timeout passes; a retry is applied once at most.
    pub async fn execute(&self, op: StoreOp) -> Result<StoreReply, StoreError> {
        self.execute_fenced(op, None).await
    }

    /// [`execute`](Self::execute), checked against the namespace's fence table if `fence`
    /// names a lease and its fencing token: refused with [`StoreError::Fenced`] if a
    /// higher token for that lease has written.
    pub async fn execute_fenced(
        &self,
        op: StoreOp,
        fence: Option<(String, u64)>,
    ) -> Result<StoreReply, StoreError> {
        self.inner.check_running()?;
        let command = {
            let (seq, acked) = self.inner.sessions.lock().expect("sessions lock").begin();
            Command {
                client: self.inner.client,
                seq,
                acked,
                fence,
                op,
            }
        };
        let result = self.send_command(&command).await;
        self.inner
            .sessions
            .lock()
            .expect("sessions lock")
            .end(command.seq);
        result
    }

    async fn send_command(&self, command: &Command) -> Result<StoreReply, StoreError> {
        for key in command.op.keys() {
            self.check_key(key)?;
        }
        if command.data_bytes() > self.record.spec.max_write_bytes {
            return Err(StoreError::TooLarge);
        }
        let request = Request::Write {
            ns: self.record.id,
            epoch: self.record.epoch,
            command: Bytes::from(command.encode()),
        };
        match self.inner.route(&self.record, request, true).await? {
            Response::Written(reply) => match reply.outcome {
                Outcome::Refused(refusal) => Err(match refusal {
                    Refusal::InvalidKey => self.invalid_key(),
                    Refusal::TooLarge => StoreError::TooLarge,
                    Refusal::QuotaExceeded => StoreError::QuotaExceeded,
                    Refusal::NotFound => StoreError::NotFound,
                    Refusal::Fenced => {
                        let kind = match self.record.kind {
                            NamespaceKind::Kv => "kv",
                            NamespaceKind::Volume => "volume",
                        };
                        metrics::counter!("quorumfs_fenced_writes_rejected_total", "kind" => kind)
                            .increment(1);
                        StoreError::Fenced
                    }
                    // Its result was already dropped: what happened is unknown.
                    Refusal::Stale => StoreError::Timeout,
                    Refusal::Malformed => StoreError::Config("malformed command".into()),
                }),
                _ => Ok(reply),
            },
            other => Err(unexpected(other)),
        }
    }

    /// Read `key` with `mode`: its value and version, and the revision read at.
    pub async fn get(
        &self,
        key: &[u8],
        mode: ReadMode,
    ) -> Result<(Option<(Bytes, Version)>, u64), StoreError> {
        let (found, revision) = self.read(key, mode).await?;
        Ok((found.map(|v| (v.to_bytes(), v.version)), revision))
    }

    /// Read `key`'s value with `mode`, in pieces that each fit in one message, and the
    /// revision the first piece was read at. Every piece is of the same version: if the
    /// value changes midway, the read starts over.
    pub async fn read(
        &self,
        key: &[u8],
        mode: ReadMode,
    ) -> Result<(Option<ValueRead>, u64), StoreError> {
        self.inner.check_running()?;
        self.check_key(key)?;
        let key = Bytes::copy_from_slice(key);
        'restart: for _ in 0..READ_RESTARTS {
            let (first, revision) = self.piece(&key, 0, mode).await?;
            let Some(first) = first else {
                return Ok((None, revision));
            };
            let (version, len) = (first.version, first.len);
            let mut at = first.data.len() as u64;
            let mut pieces = vec![first.data];
            while at < len {
                let (next, _) = self.piece(&key, at, mode).await?;
                match next {
                    Some(p) if p.version == version && !p.data.is_empty() => {
                        at += p.data.len() as u64;
                        pieces.push(p.data);
                    }
                    _ => continue 'restart,
                }
            }
            return Ok((
                Some(ValueRead {
                    pieces,
                    version,
                    len,
                }),
                revision,
            ));
        }
        Err(StoreError::Timeout)
    }

    async fn piece(
        &self,
        key: &Bytes,
        offset: u64,
        mode: ReadMode,
    ) -> Result<(Option<Piece>, u64), StoreError> {
        let request = Request::Read {
            ns: self.record.id,
            epoch: self.record.epoch,
            key: key.clone(),
            offset,
            len: READ_PIECE,
            mode,
        };
        match self
            .inner
            .route(&self.record, request, mode != ReadMode::Local)
            .await?
        {
            Response::Piece { found, revision } => Ok((found, revision)),
            other => Err(unexpected(other)),
        }
    }

    /// List up to `limit` keys starting with `prefix`, after `after`, with their versions
    /// and lengths but not their values.
    pub async fn list(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: u32,
        mode: ReadMode,
    ) -> Result<ListPage, StoreError> {
        self.inner.check_running()?;
        let request = Request::List {
            ns: self.record.id,
            epoch: self.record.epoch,
            prefix: Bytes::copy_from_slice(prefix),
            after: after.map(Bytes::copy_from_slice),
            limit,
            mode,
        };
        match self
            .inner
            .route(&self.record, request, mode != ReadMode::Local)
            .await?
        {
            Response::Keys {
                keys,
                more,
                revision,
            } => Ok(ListPage {
                keys,
                more,
                revision,
            }),
            other => Err(unexpected(other)),
        }
    }

    /// Watch the keys under `prefix` from now on.
    pub async fn watch(&self, prefix: &[u8]) -> Result<Changes<T>, StoreError> {
        let page = self.changes(prefix, None, Duration::ZERO).await?;
        Ok(Changes {
            ns: self.clone(),
            prefix: Bytes::copy_from_slice(prefix),
            after: page.through,
            epoch: Some(page.epoch),
            ready: VecDeque::new(),
        })
    }

    /// Watch the keys under `prefix`, replaying the changes after `revision` first.
    pub fn watch_from(&self, prefix: &[u8], revision: u64) -> Changes<T> {
        Changes {
            ns: self.clone(),
            prefix: Bytes::copy_from_slice(prefix),
            after: revision,
            epoch: None,
            ready: VecDeque::new(),
        }
    }

    /// Read up to `limit` entries whose keys start with `prefix`, after `after`.
    pub async fn scan(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: u32,
        mode: ReadMode,
    ) -> Result<ScanPage, StoreError> {
        self.inner.check_running()?;
        let request = Request::Scan {
            ns: self.record.id,
            epoch: self.record.epoch,
            prefix: Bytes::copy_from_slice(prefix),
            after: after.map(Bytes::copy_from_slice),
            limit,
            mode,
        };
        match self
            .inner
            .route(&self.record, request, mode != ReadMode::Local)
            .await?
        {
            Response::Page {
                entries,
                more,
                revision,
            } => Ok(ScanPage {
                entries,
                more,
                revision,
            }),
            other => Err(unexpected(other)),
        }
    }

    /// Read up to `limit` entries with keys from `start` (inclusive) to `end` (exclusive,
    /// or no end), after `after`.
    pub async fn range(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        after: Option<&[u8]>,
        limit: u32,
        mode: ReadMode,
    ) -> Result<ScanPage, StoreError> {
        self.inner.check_running()?;
        let request = Request::Range {
            ns: self.record.id,
            epoch: self.record.epoch,
            start: Bytes::copy_from_slice(start),
            end: end.map(Bytes::copy_from_slice),
            after: after.map(Bytes::copy_from_slice),
            limit,
            mode,
        };
        match self
            .inner
            .route(&self.record, request, mode != ReadMode::Local)
            .await?
        {
            Response::Page {
                entries,
                more,
                revision,
            } => Ok(ScanPage {
                entries,
                more,
                revision,
            }),
            other => Err(unexpected(other)),
        }
    }

    /// The changes to keys under `prefix` after revision `after`, from the closest
    /// replica, waiting up to `wait` for one. With no `after`, no changes: just the
    /// replica's revision and epoch, to watch from.
    pub async fn changes(
        &self,
        prefix: &[u8],
        after: Option<u64>,
        wait: Duration,
    ) -> Result<WatchPage, StoreError> {
        self.inner.check_running()?;
        let request = Request::Watch {
            ns: self.record.id,
            epoch: self.record.epoch,
            prefix: Bytes::copy_from_slice(prefix),
            after,
            wait_ms: wait.as_millis() as u64,
        };
        match self.inner.route(&self.record, request, false).await? {
            Response::Events {
                epoch,
                events,
                through,
                resync,
            } => Ok(WatchPage {
                epoch,
                events,
                through,
                resync,
            }),
            other => Err(unexpected(other)),
        }
    }
}

/// A scan page, cut short once it carries [`READ_PIECE`] bytes of values (after at least
/// one entry), so it fits in one message unless a single value doesn't.
fn page_response(page: Vec<(Bytes, &crate::Value)>, more: bool, revision: u64) -> Response {
    let mut entries = Vec::with_capacity(page.len());
    let mut bytes = 0u64;
    let total = page.len();
    for (key, v) in page {
        if !entries.is_empty() && bytes + v.len() > READ_PIECE {
            break;
        }
        bytes += key.len() as u64 + v.len();
        entries.push(ScanEntry {
            key,
            value: v.to_bytes(),
            version: v.version(),
        });
    }
    let more = more || entries.len() < total;
    Response::Page {
        entries,
        more,
        revision,
    }
}

fn unexpected(response: Response) -> StoreError {
    match response {
        Response::Failed(e) => e,
        other => StoreError::Config(format!("unexpected response: {other:?}")),
    }
}

/// The voter a change of `record` removes, if one is under way.
fn replacing(record: &NamespaceRecord) -> Option<RaftNodeId> {
    record
        .change
        .as_ref()
        .filter(|c| !c.abandoned)
        .and_then(|c| c.remove)
}

/// The voter that initializes a new namespace's group: the lowest-id one, or the lowest
/// other one once a change replaces it. A first voter that stopped before reaching the
/// others leaves them with no membership, so no leader, and without this no change could
/// ever replace it.
fn initializer(record: &NamespaceRecord) -> Option<RaftNodeId> {
    let removed = replacing(record);
    record
        .voters
        .keys()
        .copied()
        .find(|id| Some(*id) != removed)
}

impl<T: Transport> Inner<T> {
    fn view(&self) -> Arc<StoreTable> {
        self.view.borrow().clone()
    }

    fn check_running(&self) -> Result<(), StoreError> {
        if self.stopped.load(Ordering::Acquire) {
            Err(StoreError::Shutdown)
        } else {
            Ok(())
        }
    }

    fn replica(&self, ns: u64, epoch: Option<u64>) -> Option<Arc<Replica>> {
        self.replicas
            .lock()
            .expect("replicas lock")
            .get(&ns)
            .filter(|r| epoch.is_none_or(|e| r.epoch == e))
            .cloned()
    }

    /// Where `process` takes store traffic.
    fn addr_of(&self, process: &ProcessId) -> Option<SocketAddr> {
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

    async fn send(
        &self,
        to: SocketAddr,
        request: &Request,
        timeout: Duration,
    ) -> Result<Response, String> {
        let reply = self
            .transport
            .request(to, STORE_SERVICE, request.encode(), timeout)
            .await
            .map_err(|e| e.to_string())?;
        postcard::from_bytes(&reply).map_err(|e| format!("undecodable response: {e}"))
    }

    // ---- Routing commands and reads ----

    /// The nodes to try for `record`: for the leader, its last known address first; else
    /// this node's own replica first, then replicas in this node's zone.
    fn targets(&self, record: &NamespaceRecord, leader: bool) -> Vec<SocketAddr> {
        let mut voters: Vec<ProcessId> = record.voters.values().copied().collect();
        let zone = record
            .spec
            .spread_by
            .as_deref()
            .and_then(|tag| self.tag_of(&self.process, tag).flatten());
        voters.sort_by_key(|p| {
            let mine = *p == self.process;
            let near = zone.is_some()
                && record
                    .spec
                    .spread_by
                    .as_deref()
                    .and_then(|tag| self.tag_of(p, tag).flatten())
                    == zone;
            (!mine, !near)
        });
        let mut targets = Vec::new();
        if leader
            && let Some(hint) = self
                .hints
                .lock()
                .expect("hints lock")
                .get(&record.id)
                .copied()
        {
            targets.push(hint);
        }
        for p in voters {
            if let Some(addr) = self.addr_of(&p)
                && !targets.contains(&addr)
            {
                targets.push(addr);
            }
        }
        targets
    }

    /// The namespace's current record: the table's, else `opened`'s if the table can't be
    /// fetched. `None` if it is gone.
    async fn current(&self, opened: &NamespaceRecord, refetch: bool) -> Option<NamespaceRecord> {
        if !refetch && let Some((_, r)) = self.view().namespace_by_id(opened.id) {
            return Some(r.clone());
        }
        let fetched = self.fetch_table().await;
        match self.view().namespace_by_id(opened.id) {
            Some((_, r)) => Some(r.clone()),
            None if fetched => None,
            None => Some(opened.clone()),
        }
    }

    /// Send `request` to a node that serves it: the namespace's leader if `leader`, else
    /// any replica, at the namespace's current epoch. Retries until the request timeout.
    async fn route(
        &self,
        opened: &NamespaceRecord,
        mut request: Request,
        leader: bool,
    ) -> Result<Response, StoreError> {
        let deadline = Instant::now() + self.settings.request_timeout;
        let own = self.transport.local_addr();
        let mut refetch = false;
        loop {
            let record = self
                .current(opened, refetch)
                .await
                .ok_or(StoreError::NotFound)?;
            request.set_epoch(record.epoch);
            let request = &request;
            let record = &record;
            refetch = false;
            let mut queue: VecDeque<SocketAddr> = self.targets(record, leader).into();
            let mut tried = BTreeSet::new();
            while let Some(addr) = queue.pop_front() {
                if Instant::now() >= deadline {
                    return Err(StoreError::Timeout);
                }
                if !tried.insert(addr) {
                    continue;
                }
                let response = if addr == own {
                    Ok(self.handle(request.clone()).await)
                } else {
                    let left = deadline.saturating_duration_since(Instant::now());
                    let rpc = self.settings.rpc_timeout + request.wait();
                    self.send(addr, request, rpc.min(left)).await
                };
                match response {
                    Ok(Response::NotLeader { leader: Some(hint) }) => {
                        self.hints
                            .lock()
                            .expect("hints lock")
                            .insert(record.id, hint);
                        queue.push_front(hint);
                    }
                    // The table may be behind: a replica moved, or the epoch changed.
                    Ok(Response::NotHosted) => refetch = true,
                    Ok(Response::NotLeader { leader: None } | Response::Unavailable(_))
                    | Err(_) => {}
                    Ok(Response::Failed(e)) => return Err(e),
                    Ok(response) => {
                        if leader {
                            self.hints
                                .lock()
                                .expect("hints lock")
                                .insert(record.id, addr);
                        }
                        return Ok(response);
                    }
                }
            }
            if Instant::now() >= deadline {
                return Err(StoreError::Timeout);
            }
            self.check_running()?;
            tokio::time::sleep(RETRY).await;
        }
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
                    Err(_) => Response::Unavailable("undecodable store request".into()),
                };
                inner.clock.until_running().await;
                request.respond(response.encode());
            });
        }
    }

    async fn handle(&self, request: Request) -> Response {
        match request {
            Request::Table { have } => self.table_since(have),
            Request::Leader(r) => self.on_leader_request(r).await,
            Request::Write { ns, epoch, command } => self.serve_write(ns, epoch, command).await,
            Request::Get {
                ns,
                epoch,
                key,
                mode,
            } => match self.readable(ns, epoch, mode).await {
                Ok(replica) => replica.group.read(|t| Response::Value {
                    found: t.get(&key).map(|v| (v.to_bytes(), v.version())),
                    revision: t.revision(),
                }),
                Err(response) => response,
            },
            Request::Scan {
                ns,
                epoch,
                prefix,
                after,
                limit,
                mode,
            } => match self.readable(ns, epoch, mode).await {
                Ok(replica) => replica.group.read(|t| {
                    let (page, more) = t.scan(&prefix, after.as_deref(), limit as usize);
                    page_response(page, more, t.revision())
                }),
                Err(response) => response,
            },
            Request::Survivor { ns, epoch } => self.survivor(ns, epoch),
            Request::Range {
                ns,
                epoch,
                start,
                end,
                after,
                limit,
                mode,
            } => match self.readable(ns, epoch, mode).await {
                Ok(replica) => replica.group.read(|t| {
                    let (page, more) =
                        t.range(&start, end.as_deref(), after.as_deref(), limit as usize);
                    page_response(page, more, t.revision())
                }),
                Err(response) => response,
            },
            Request::Read {
                ns,
                epoch,
                key,
                offset,
                len,
                mode,
            } => match self.readable(ns, epoch, mode).await {
                Ok(replica) => replica.group.read(|t| Response::Piece {
                    found: t.get(&key).map(|v| Piece {
                        data: v.slice(offset, len.min(READ_PIECE)),
                        version: v.version(),
                        len: v.len(),
                    }),
                    revision: t.revision(),
                }),
                Err(response) => response,
            },
            Request::List {
                ns,
                epoch,
                prefix,
                after,
                limit,
                mode,
            } => match self.readable(ns, epoch, mode).await {
                Ok(replica) => replica.group.read(|t| {
                    let (page, more) = t.scan(&prefix, after.as_deref(), limit as usize);
                    Response::Keys {
                        keys: page
                            .into_iter()
                            .map(|(key, v)| KeyInfo {
                                key,
                                version: v.version(),
                                len: v.len(),
                            })
                            .collect(),
                        more,
                        revision: t.revision(),
                    }
                }),
                Err(response) => response,
            },
            Request::Watch {
                ns,
                epoch,
                prefix,
                after,
                wait_ms,
            } => {
                let wait = Duration::from_millis(wait_ms).min(WATCH_WAIT);
                self.serve_watch(ns, epoch, &prefix, after, wait).await
            }
        }
    }

    /// Answer a watch from this node's replica: the changes after `after`, once there are
    /// any or `wait` has passed.
    async fn serve_watch(
        &self,
        ns: u64,
        epoch: u64,
        prefix: &[u8],
        after: Option<u64>,
        wait: Duration,
    ) -> Response {
        let Some(replica) = self.replica(ns, Some(epoch)) else {
            return Response::NotHosted;
        };
        let Some(after) = after else {
            return Response::Events {
                epoch,
                events: Vec::new(),
                through: replica.group.read(|t| t.revision()),
                resync: false,
            };
        };
        let deadline = Instant::now() + wait;
        let mut applied = replica.group.read(|t| t.applied());
        loop {
            let (revision, replay) = replica.group.read(|t| {
                let replay =
                    (t.revision() > after).then(|| t.changes(prefix, after, WATCH_REPLY_BYTES));
                (t.revision(), replay)
            });
            let waited = Instant::now() >= deadline || self.stopped.load(Ordering::Acquire);
            match replay {
                Some(Replay::Resync { revision }) => {
                    return Response::Events {
                        epoch,
                        events: Vec::new(),
                        through: revision,
                        resync: true,
                    };
                }
                Some(Replay::Events { events, through }) if !events.is_empty() || waited => {
                    return Response::Events {
                        epoch,
                        events,
                        through,
                        resync: false,
                    };
                }
                // Behind the caller: it read from a replica further on.
                None if waited => {
                    return Response::Events {
                        epoch,
                        events: Vec::new(),
                        through: revision.max(after),
                        resync: false,
                    };
                }
                _ => {}
            }
            // Wait for the next apply, or until the wait is over. A stopped replica ends
            // the wait too.
            if !matches!(
                tokio::time::timeout_at(deadline, applied.changed()).await,
                Ok(Ok(()))
            ) {
                tokio::time::sleep_until(deadline).await;
            }
        }
    }

    /// How far this node's replica of namespace `ns` at `epoch` got.
    fn survivor(&self, ns: u64, epoch: u64) -> Response {
        match self.replica(ns, Some(epoch)) {
            Some(replica) => Response::Survivor {
                last_log: replica.group.status().last_log,
                applied: replica.group.applied_index(),
            },
            None => Response::NotHosted,
        }
    }

    /// The answer for a request this node can't serve as `replica`'s leader.
    fn not_leader(replica: &Replica) -> Response {
        let status = replica.group.status();
        Response::NotLeader {
            leader: status
                .leader
                .filter(|l| *l != status.id)
                .and_then(|l| status.addrs.get(&l).copied()),
        }
    }

    async fn serve_write(&self, ns: u64, epoch: u64, command: Bytes) -> Response {
        let Some(replica) = self.replica(ns, Some(epoch)) else {
            return Response::NotHosted;
        };
        if !replica.group.status().is_leader {
            return Self::not_leader(&replica);
        }
        if !self.control.node_lease_valid() {
            return Response::Unavailable("this node holds no node lease".into());
        }
        match replica.group.write(command.to_vec()).await {
            Ok((_, reply)) => match StoreReply::decode(&reply) {
                Some(reply) => Response::Written(reply),
                None => Response::Unavailable("undecodable reply".into()),
            },
            Err(GroupError::NotLeader { addr, .. }) => Response::NotLeader { leader: addr },
            Err(e) => Response::Unavailable(e.to_string()),
        }
    }

    /// The replica to read from with `mode`, once it may serve the read.
    async fn readable(
        &self,
        ns: u64,
        epoch: u64,
        mode: ReadMode,
    ) -> Result<Arc<Replica>, Response> {
        let replica = self.replica(ns, Some(epoch)).ok_or(Response::NotHosted)?;
        if mode == ReadMode::Local {
            return Ok(replica);
        }
        if !replica.group.status().is_leader {
            return Err(Self::not_leader(&replica));
        }
        if !self.control.node_lease_valid() {
            return Err(Response::Unavailable(
                "this node holds no node lease".into(),
            ));
        }
        let confirmed = if mode == ReadMode::Lease {
            replica.group.ensure_leader_lease().await
        } else {
            replica.group.ensure_leader().await
        };
        match confirmed {
            Ok(()) => Ok(replica),
            Err(GroupError::NotLeader { addr, .. }) => Err(Response::NotLeader { leader: addr }),
            Err(e) => Err(Response::Unavailable(e.to_string())),
        }
    }

    // ---- Requests to the control leader ----

    /// Whether this node leads the control group and still holds its node lease. A leader
    /// cut off from the rest (or evicted) may go on believing it leads; its table is stale.
    fn leads_control(&self) -> bool {
        self.control.status().is_leader && self.control.node_lease_valid()
    }

    fn table_since(&self, have: u64) -> Response {
        if !self.leads_control() {
            return self.control_not_leader();
        }
        let table = self.local_table();
        if table.generation == have {
            Response::Table(None)
        } else {
            Response::Table(Some(Box::new(table)))
        }
    }

    fn control_not_leader(&self) -> Response {
        let status = self.control.status();
        Response::NotLeader {
            leader: status.leader.and_then(|l| status.addrs.get(&l).copied()),
        }
    }

    /// Send `request` to the control leader: the last known one, then any control member,
    /// following their hints. `None` if none answers as leader.
    async fn to_leader(&self, request: &Request, timeout: Duration) -> Option<Response> {
        let status = self.control.status();
        if self.leads_control() {
            return Some(self.handle(request.clone()).await);
        }
        let mut queue: VecDeque<SocketAddr> = VecDeque::new();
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
            match self.send(addr, request, timeout).await {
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

    /// Send `request` to the control leader, retrying until `rpc_timeout × 5` passes, or
    /// for a create, which may wait for placement, the request timeout.
    async fn leader_request(&self, request: LeaderRequest) -> Option<LeaderReply> {
        let (total, each) = match request {
            LeaderRequest::Create { .. } | LeaderRequest::Restore { .. } => (
                self.settings.request_timeout,
                PLACEMENT_WAIT + self.settings.rpc_timeout * 2,
            ),
            // Waits out the lost replicas' node leases.
            LeaderRequest::Recover { .. } => {
                let each = self.control.node_lease_ttl() * 2 + self.settings.rpc_timeout * 5;
                (self.settings.request_timeout.max(each * 2), each)
            }
            _ => (self.settings.rpc_timeout * 5, self.settings.rpc_timeout),
        };
        let deadline = Instant::now() + total;
        let wrapped = Request::Leader(request);
        loop {
            if let Some(Response::Leader(reply)) = self.to_leader(&wrapped, each).await {
                return Some(*reply);
            }
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    async fn on_leader_request(&self, request: LeaderRequest) -> Response {
        if !self.leads_control() {
            return self.control_not_leader();
        }
        let reply = match request {
            LeaderRequest::Register { process, bytes } => {
                // Not a process the control group knows (yet, or any more: it exited or
                // was evicted).
                if self.control.read(|s| s.core().ids.contains_key(&process)) {
                    self.control_write(&StoreEntry::Budget { process, bytes })
                        .await
                        .map(LeaderReply::Entry)
                } else {
                    Some(LeaderReply::Entry(StoreEntryReply::Refused(
                        StoreRefusal::NotFound,
                    )))
                }
            }
            LeaderRequest::Create { name, kind, spec } => self.create(name, kind, spec).await,
            LeaderRequest::Delete { name } => {
                let reply = self
                    .control_write(&StoreEntry::DeleteNamespace { name: name.clone() })
                    .await;
                // A full restart must not bring it back.
                if matches!(reply, Some(StoreEntryReply::Done))
                    && let Some(sink) = self.settings.sink.clone()
                {
                    let removed = tokio::task::spawn_blocking(move || sink.remove(&name)).await;
                    if let Ok(Err(e)) = removed {
                        tracing::warn!(error = %e, "removing a deleted namespace's snapshot");
                    }
                }
                reply.map(LeaderReply::Entry)
            }
            LeaderRequest::Finish {
                name,
                version,
                voters,
            } => self
                .control_write(&StoreEntry::FinishChange {
                    name,
                    version,
                    voters,
                })
                .await
                .map(LeaderReply::Entry),
            LeaderRequest::Drain {
                process,
                shrink,
                draining,
            } => self
                .control_write(&StoreEntry::Drain {
                    process,
                    shrink,
                    draining,
                })
                .await
                .map(LeaderReply::Entry),
            LeaderRequest::Recover { name } => self.recover(name).await,
            LeaderRequest::Adopt { name, record } => {
                if self.control.active_proto() < PROTO_RESTORE {
                    Some(LeaderReply::Entry(StoreEntryReply::Refused(
                        StoreRefusal::Stale,
                    )))
                } else {
                    self.control_write(&StoreEntry::Adopt { name, record })
                        .await
                        .map(LeaderReply::Entry)
                }
            }
            LeaderRequest::Restore { name } => self.restore(name).await,
        };
        match reply {
            Some(reply) => Response::Leader(Box::new(reply)),
            None => self.control_not_leader(),
        }
    }

    /// Plan a placement and commit it, planning again if it stopped fitting meanwhile. One
    /// at a time, so concurrent creates spread out instead of all taking the same
    /// least-loaded nodes.
    async fn create(
        &self,
        name: String,
        kind: NamespaceKind,
        spec: NamespaceSpec,
    ) -> Option<LeaderReply> {
        let _placing = self.placing.lock().await;
        let wait_until = Instant::now() + PLACEMENT_WAIT;
        let mut tries = 0;
        while tries < PLACEMENT_TRIES {
            let table = self.local_table();
            if let Some(existing) = table.namespaces.get(&name) {
                return Some(LeaderReply::Entry(
                    if existing.kind == kind && existing.spec == spec {
                        StoreEntryReply::Opened(existing.clone())
                    } else {
                        StoreEntryReply::Refused(StoreRefusal::ConfigMismatch)
                    },
                ));
            }
            let candidates = self.candidates(&table, &spec)?;
            let Some(placement) = placement::place(&table, &spec, &candidates) else {
                // Nodes that just joined may not be known well enough yet.
                if candidates.iter().any(|c| !c.accepts) && Instant::now() < wait_until {
                    tokio::time::sleep(RETRY * 2).await;
                    continue;
                }
                return Some(LeaderReply::NotEnoughReplicas);
            };
            let entry = StoreEntry::CreateNamespace {
                name: name.clone(),
                kind,
                spec: spec.clone(),
                placement,
            };
            match self.control_write(&entry).await? {
                StoreEntryReply::Refused(StoreRefusal::Placement) => {
                    tries += 1;
                    tokio::time::sleep(RETRY).await;
                }
                reply => {
                    if let StoreEntryReply::Created(record) = &reply {
                        tracing::info!(
                            namespace = %name,
                            id = record.id,
                            voters = ?record.voters,
                            "namespace created"
                        );
                    }
                    return Some(LeaderReply::Entry(reply));
                }
            }
        }
        Some(LeaderReply::NotEnoughReplicas)
    }

    /// The nodes that could take a replica of a namespace with `spec`. `None` if this node
    /// stopped leading.
    fn candidates(&self, table: &StoreTable, spec: &NamespaceSpec) -> Option<Vec<Candidate>> {
        let live: BTreeSet<ProcessId> = self
            .control
            .read(|s| s.core().ids.keys().copied().collect());
        let mut candidates = Vec::new();
        for process in table.budgets.keys() {
            let lease_ok = !self.control.node_lease_expired(process)?;
            // A node whose zone isn't known yet takes no replica: it could share one.
            let zone = spec
                .spread_by
                .as_deref()
                .map(|tag| self.tag_of(process, tag));
            candidates.push(Candidate {
                process: *process,
                zone: zone.clone().flatten().flatten(),
                accepts: live.contains(process)
                    && lease_ok
                    && !table.draining.contains_key(process)
                    && zone.is_none_or(|z| z.is_some()),
            });
        }
        Some(candidates)
    }

    /// Write `entry` through the control group, as its leader. `None` if it failed or
    /// didn't commit within the request timeout (a leader cut off from the rest).
    async fn control_write(&self, entry: &StoreEntry) -> Option<StoreEntryReply> {
        let write = self.control.write(entry.entry());
        let Ok(result) = tokio::time::timeout(self.settings.request_timeout, write).await else {
            tracing::debug!("a store entry didn't commit in time");
            return None;
        };
        match result {
            Ok(ControlReply::Ext(bytes)) => StoreEntryReply::decode(&bytes),
            Ok(other) => {
                tracing::warn!(?other, "unexpected reply to a store entry");
                None
            }
            Err(e) => {
                tracing::debug!(error = %e, "writing a store entry");
                None
            }
        }
    }

    // ---- Keeping the table and the replicas current ----

    fn local_table(&self) -> StoreTable {
        self.control.read(|s| {
            s.extension::<StoreState>(ExtId::STORE)
                .map(|c| c.table().clone())
                .unwrap_or_default()
        })
    }

    /// Fetch the table from the control leader once, and adopt it if newer. Whether the
    /// leader answered.
    async fn fetch_table(&self) -> bool {
        let have = self.view.borrow().generation;
        let fresh = if self.leads_control() {
            self.local_table()
        } else {
            match self
                .to_leader(&Request::Table { have }, self.settings.rpc_timeout)
                .await
            {
                Some(Response::Table(Some(table))) => *table,
                Some(Response::Table(None)) => return true,
                _ => return false,
            }
        };
        if fresh.generation > have {
            let old = self.view.send_replace(Arc::new(fresh));
            self.note_recovery(&old);
        }
        true
    }

    /// If the table just adopted comes from a control group that started again under a
    /// new cluster epoch (its generation's top bits grew), note the records `old` held
    /// that it lacks or holds older: they are reported to the control leader, and their
    /// replicas keep running until it answers.
    fn note_recovery(&self, old: &StoreTable) {
        let new = self.view();
        if old.generation == 0 || new.generation >> 48 <= old.generation >> 48 {
            return;
        }
        let mut adopting = self.adopting.lock().expect("adopting lock");
        for (name, record) in &old.namespaces {
            let newer = match new.namespaces.get(name) {
                None => true,
                Some(current) => current.id == record.id && current.version < record.version,
            };
            if newer {
                tracing::info!(namespace = %name, "reporting a namespace record after control recovery");
                adopting.insert(name.clone(), record.clone());
            }
        }
    }

    /// Report the records noted by [`note_recovery`](Self::note_recovery). Each one stays
    /// noted until the control leader has answered.
    async fn report_records(&self) {
        let pending: Vec<(String, NamespaceRecord)> = self
            .adopting
            .lock()
            .expect("adopting lock")
            .iter()
            .map(|(n, r)| (n.clone(), r.clone()))
            .collect();
        if pending.is_empty() {
            return;
        }
        for (name, record) in pending {
            let request = LeaderRequest::Adopt {
                name: name.clone(),
                record,
            };
            match self.leader_request(request).await {
                Some(LeaderReply::Entry(reply)) => {
                    if let StoreEntryReply::Updated(r) = &reply {
                        tracing::warn!(namespace = %name, id = r.id, "namespace record restored after control recovery");
                    }
                    self.adopting.lock().expect("adopting lock").remove(&name);
                }
                _ => return,
            }
        }
        self.fetch_table().await;
    }

    async fn refresh_loop(self: Arc<Self>) {
        loop {
            self.clock.until_running().await;
            self.fetch_table().await;
            self.report_records().await;
            self.register().await;
            self.reconcile().await;
            self.drive_all();
            tokio::select! {
                () = tokio::time::sleep(self.settings.refresh_every) => {}
                () = self.refresh.notified() => {}
            }
        }
    }

    /// Record this node's budget with the control leader, once.
    async fn register(&self) {
        if self.view().budgets.get(&self.process) == Some(&self.settings.budget) {
            return;
        }
        self.leader_request(LeaderRequest::Register {
            process: self.process,
            bytes: self.settings.budget,
        })
        .await;
    }

    fn group_settings(&self, name: &str, spec: &NamespaceSpec) -> GroupSettings {
        GroupSettings {
            heartbeat: self.settings.heartbeat,
            election_timeout: self.settings.election_timeout,
            log_cap_bytes: usize::try_from(spec.max_log_bytes).unwrap_or(usize::MAX),
            snapshot_every: None,
            // The command's envelope adds a little to its data.
            max_entry_bytes: spec.max_write_bytes + 4096,
            name: format!("ns-{name}"),
            metrics_label: "namespace",
        }
    }

    /// Start the replicas the table gives this node, initialize new groups, seed recovered
    /// ones, and stop the replicas it no longer holds.
    async fn reconcile(&self) {
        let _guard = self.reconciling.lock().await;
        let view = self.view();
        for (name, record) in &view.namespaces {
            let Some(id) = record.member_id(&self.process) else {
                continue;
            };
            let current = self.replica(record.id, None);
            let replica = match current {
                Some(replica) if replica.epoch == record.epoch && replica.id == id => replica,
                previous => {
                    if self.retired.lock().expect("retired lock").contains(&id) {
                        continue;
                    }
                    let Some(replica) = self
                        .start_replica(name, record, id, previous.as_deref())
                        .await
                    else {
                        continue;
                    };
                    if let Some(previous) = previous {
                        self.retire(&previous).await;
                    }
                    replica
                }
            };
            if record.fresh
                && initializer(record) == Some(id)
                && !replica.initialized.load(Ordering::Acquire)
            {
                self.initialize(&replica, record).await;
            }
        }
        let reporting: BTreeSet<u64> = self
            .adopting
            .lock()
            .expect("adopting lock")
            .values()
            .map(|r| r.id)
            .collect();
        let gone: Vec<Arc<Replica>> = {
            let mut replicas = self.replicas.lock().expect("replicas lock");
            let ids: Vec<u64> = replicas
                .iter()
                .filter(|(ns, _)| !reporting.contains(ns))
                .filter(|(ns, r)| {
                    view.namespace_by_id(**ns).is_none_or(|(_, rec)| {
                        rec.epoch != r.epoch || rec.member_id(&self.process) != Some(r.id)
                    })
                })
                .map(|(ns, _)| *ns)
                .collect();
            ids.into_iter()
                .filter_map(|ns| replicas.remove(&ns))
                .collect()
        };
        for replica in gone {
            self.retire(&replica).await;
        }
    }

    /// Stop `replica` for good.
    async fn retire(&self, replica: &Replica) {
        self.retired
            .lock()
            .expect("retired lock")
            .insert(replica.id);
        replica.group.shutdown().await;
    }

    /// Start this node's replica `id` of `record`, in place of `previous` (an earlier
    /// epoch's, or one under another id). A recovered namespace's seed starts from
    /// `previous`'s state.
    async fn start_replica(
        &self,
        name: &str,
        record: &NamespaceRecord,
        id: RaftNodeId,
        previous: Option<&Replica>,
    ) -> Option<Arc<Replica>> {
        let limits = TreeLimits {
            kind: record.kind,
            max_bytes: record.spec.max_bytes,
            max_write_bytes: record.spec.max_write_bytes,
        };
        let seed = if record.seed == Some(id) && record.epoch == 1 {
            // A restore: the first epoch's seed starts from the sink.
            match self.sink_seed(name, record).await {
                Ok(seed) => Some(seed),
                Err(e) => {
                    tracing::warn!(namespace = %name, error = %e, "restoring a namespace from the sink");
                    return None;
                }
            }
        } else if record.seed == Some(id) {
            let Some(previous) = previous.filter(|p| p.epoch < record.epoch) else {
                tracing::warn!(namespace = %name, "no replica here to recover the namespace from");
                return None;
            };
            // It stops applying first, so its state and log stay put.
            previous.group.shutdown().await;
            match seed_state(&previous.group, limits) {
                Ok(seed) => Some(seed),
                Err(e) => {
                    tracing::warn!(namespace = %name, error = %e, "recovering a namespace");
                    return None;
                }
            }
        } else {
            None
        };
        let group = Group::start(
            GroupId::Namespace {
                id: record.id,
                epoch: record.epoch,
            },
            id,
            // Watches replay up to half a log's worth of recent changes.
            NamespaceTree::with_history(limits, record.spec.max_log_bytes / 2),
            self.transport.clone(),
            &self.router,
            self.group_settings(name, &record.spec),
        )
        .await;
        let group = match group {
            Ok(group) => group,
            Err(e) => {
                tracing::warn!(namespace = %name, error = %e, "starting a replica");
                return None;
            }
        };
        let replica = Arc::new(Replica {
            epoch: record.epoch,
            id,
            initialized: AtomicBool::new(false),
            driving: AtomicBool::new(false),
            group,
        });
        if let Some((snapshot, index)) = seed {
            let addr = self.transport.local_addr();
            if let Err(e) = replica.group.seed(addr, index, snapshot).await {
                tracing::warn!(namespace = %name, error = %e, "seeding a namespace");
            } else {
                tracing::info!(namespace = %name, epoch = record.epoch, index, "namespace seeded");
            }
            replica.initialized.store(true, Ordering::Release);
        }
        self.replicas
            .lock()
            .expect("replicas lock")
            .insert(record.id, replica.clone());
        Some(replica)
    }

    /// Make the namespace's group with every voter, once their addresses are known.
    async fn initialize(&self, replica: &Replica, record: &NamespaceRecord) {
        if !replica.group.status().voters.is_empty() {
            replica.initialized.store(true, Ordering::Release);
            return;
        }
        // A voter being replaced may be gone from gossip. Its address doesn't matter, as
        // long as every initializer names the same voters.
        let removed = replacing(record);
        let members: Option<BTreeMap<RaftNodeId, SocketAddr>> = record
            .voters
            .iter()
            .map(|(id, p)| {
                self.addr_of(p)
                    .or_else(|| (Some(*id) == removed).then_some(p.addr))
                    .map(|addr| (*id, addr))
            })
            .collect();
        let Some(members) = members else {
            return;
        };
        match replica.group.initialize(members).await {
            // Membership: it already was.
            Ok(()) | Err(GroupError::Membership(_)) => {
                replica.initialized.store(true, Ordering::Release);
            }
            Err(e) => tracing::debug!(error = %e, "initializing a namespace group"),
        }
    }

    // ---- Membership changes, on each namespace's leader ----

    /// Start a membership change on every namespace this node leads whose record asks
    /// for one, unless one runs already.
    fn drive_all(self: &Arc<Self>) {
        if !self.control.node_lease_valid() {
            return;
        }
        let view = self.view();
        for (name, record) in &view.namespaces {
            let Some(replica) = self.replica(record.id, Some(record.epoch)) else {
                continue;
            };
            if !replica.group.status().is_leader || replica.driving.swap(true, Ordering::AcqRel) {
                continue;
            }
            let (inner, name, record) = (self.clone(), name.clone(), record.clone());
            tokio::spawn(async move {
                let limit = CATCH_UP_TIMEOUT + inner.settings.request_timeout;
                let _ = tokio::time::timeout(limit, inner.drive(&replica, &name, &record)).await;
                replica.driving.store(false, Ordering::Release);
            });
        }
    }

    /// Bring the group's membership one step towards `record`'s, as its leader, and report
    /// the voters back to the control leader. Raft's membership is the truth: the record
    /// follows it.
    async fn drive(&self, replica: &Replica, name: &str, record: &NamespaceRecord) {
        let status = replica.group.status();
        if !status.is_leader || !status.settled {
            return;
        }
        // Learners that aren't joining: a change abandoned, or made under an older record.
        let joining = record.joining().map(|(id, _)| id);
        let stray: BTreeSet<RaftNodeId> = status
            .learners
            .iter()
            .copied()
            .filter(|l| Some(*l) != joining)
            .collect();
        if !stray.is_empty() {
            if let Err(e) = replica.group.remove_learners(stray).await {
                tracing::debug!(namespace = %name, error = %e, "removing learners");
            }
            return;
        }
        let recorded: BTreeSet<RaftNodeId> = record.voters.keys().copied().collect();
        let target = record.target_voters();
        if status.voters == target {
            if status.voters != recorded || record.change.is_some() {
                self.finish(name, record, target).await;
            }
            return;
        }
        if record.change.as_ref().is_none_or(|c| c.abandoned) {
            // The group's voters differ from the record's with no change to make: a
            // change completed that the record missed.
            self.finish(name, record, status.voters).await;
            return;
        }
        if let Some((id, process)) = record.joining()
            && !status.voters.contains(&id)
        {
            let Some(addr) = self.addr_of(&process) else {
                return;
            };
            match tokio::time::timeout(CATCH_UP_TIMEOUT, replica.group.add_learner(id, addr)).await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::debug!(namespace = %name, error = %e, "adding a replica");
                    return;
                }
                Err(_) => return,
            }
        }
        match replica.group.change_voters(target.clone()).await {
            Ok(()) => self.finish(name, record, target).await,
            Err(e) => tracing::debug!(namespace = %name, error = %e, "changing voters"),
        }
    }

    /// Report a namespace group's voters to the control leader.
    async fn finish(&self, name: &str, record: &NamespaceRecord, voters: BTreeSet<RaftNodeId>) {
        let request = LeaderRequest::Finish {
            name: name.to_owned(),
            version: record.version,
            voters,
        };
        if let Some(LeaderReply::Entry(StoreEntryReply::Updated(r))) =
            self.leader_request(request).await
        {
            tracing::info!(namespace = %name, voters = ?r.voters, "namespace voters changed");
        }
        self.refresh.notify_one();
    }

    // ---- Repair and recovery, on the control leader ----

    async fn leader_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(LEAD_EVERY).await;
            self.clock.until_running().await;
            if !self.leads_control() {
                // A new leader restarts its grace timers from scratch.
                self.expired_since.lock().expect("expired lock").clear();
                continue;
            }
            self.lead_round().await;
        }
    }

    async fn lead_round(&self) {
        let table = self.local_table();
        let live: BTreeSet<ProcessId> = self
            .control
            .read(|s| s.core().ids.keys().copied().collect());
        // Forget the budgets of processes that exited holding no replica.
        for process in table.budgets.keys() {
            if !live.contains(process) && table.hosted_by(process).next().is_none() {
                self.control_write(&StoreEntry::Forget { process: *process })
                    .await;
            }
        }
        // How long each process's node lease has been expired.
        let now = Instant::now();
        let mut expired_for: HashMap<ProcessId, Duration> = HashMap::new();
        {
            let mut since = self.expired_since.lock().expect("expired lock");
            let processes: BTreeSet<ProcessId> = table
                .namespaces
                .values()
                .flat_map(|r| {
                    r.voters
                        .values()
                        .copied()
                        .chain(r.change.iter().flat_map(|c| c.add.map(|(_, p)| p)))
                })
                .collect();
            for process in processes.iter().filter(|p| live.contains(p)) {
                match self.control.node_lease_expired(process) {
                    Some(false) => {
                        since.remove(process);
                    }
                    Some(true) => {
                        let at = *since.entry(*process).or_insert(now);
                        expired_for.insert(*process, now.duration_since(at));
                    }
                    None => return,
                }
            }
        }
        // Gone: exited (a restart is replaced at once), or without a node lease for `grace`.
        let gone = |p: &ProcessId, grace: Duration| {
            !live.contains(p) || expired_for.get(p).is_some_and(|d| *d >= grace)
        };
        let _placing = self.placing.lock().await;
        let names: Vec<String> = table.namespaces.keys().cloned().collect();
        let mut table = table;
        for name in names {
            let Some(record) = table.namespaces.get(&name) else {
                continue;
            };
            let grace = record.spec.replace_after;
            let entry = if let Some(change) = &record.change {
                match change.add {
                    Some((_, p))
                        if !change.abandoned
                            && (gone(&p, grace) || table.draining.contains_key(&p)) =>
                    {
                        StoreEntry::AbandonChange {
                            name: name.clone(),
                            version: record.version,
                        }
                    }
                    _ => continue,
                }
            } else {
                let dead = record
                    .voters
                    .iter()
                    .find(|(_, p)| gone(p, grace))
                    .map(|(id, _)| (*id, false));
                let leaving = record
                    .voters
                    .iter()
                    .find_map(|(id, p)| table.draining.get(p).map(|shrink| (*id, *shrink)));
                let victim = dead.or(leaving);
                let short = record.voters.len() < usize::from(record.spec.replicas);
                if !short && victim.is_none() {
                    continue;
                }
                let Some(candidates) = self.candidates(&table, &record.spec) else {
                    return;
                };
                // Short of replicas: add one. Otherwise replace the dead or leaving voter.
                let remove = if short {
                    None
                } else {
                    victim.map(|(id, _)| id)
                };
                let (add, remove) = match placement::replacement(
                    &table,
                    record,
                    remove,
                    &candidates,
                ) {
                    Some(add) => (Some(add), remove),
                    // No node can take one: a leaving voter that may shrink goes anyway.
                    None => match victim {
                        Some((id, true)) if record.voters.len() > 1 => (None, Some(id)),
                        _ => {
                            tracing::debug!(namespace = %name, "under-replicated: no node can take a replica");
                            continue;
                        }
                    },
                };
                StoreEntry::BeginChange {
                    name: name.clone(),
                    version: record.version,
                    add,
                    remove,
                }
            };
            if let Some(StoreEntryReply::Updated(r)) = self.control_write(&entry).await {
                tracing::info!(namespace = %name, change = ?r.change, "namespace voters changing");
                table = self.local_table();
            }
        }
    }

    /// Recover namespace `name` from its most up-to-date surviving replica. `None` if this
    /// node stopped leading.
    async fn recover(&self, name: String) -> Option<LeaderReply> {
        let refuse = |why: String| Some(LeaderReply::RecoveryRefused(why));
        let _placing = self.placing.lock().await;
        let table = self.local_table();
        let Some(record) = table.namespaces.get(&name).cloned() else {
            return Some(LeaderReply::Entry(StoreEntryReply::Refused(
                StoreRefusal::NotFound,
            )));
        };
        let live: BTreeSet<ProcessId> = self
            .control
            .read(|s| s.core().ids.keys().copied().collect());
        let (mut alive, mut lost) = (Vec::new(), Vec::new());
        for process in record.voters.values() {
            if live.contains(process) && !self.control.node_lease_expired(process)? {
                alive.push(*process);
            } else {
                lost.push(*process);
            }
        }
        if alive.len() * 2 > record.voters.len() {
            return refuse(format!(
                "{} of its {} replicas hold node leases: it isn't stalled",
                alive.len(),
                record.voters.len()
            ));
        }
        if alive.is_empty() {
            return refuse("none of its replicas holds a node lease".into());
        }
        // The lost replicas' processes never renew their node leases again.
        for process in lost.iter().filter(|p| live.contains(p)) {
            let evict = self
                .control
                .write(ControlEntry::Evict { process: *process });
            match tokio::time::timeout(self.settings.request_timeout, evict).await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    tracing::debug!(error = %e, "evicting a lost replica's process");
                    return None;
                }
                Err(_) => return None,
            }
            tracing::warn!(namespace = %name, %process, "evicted for recovery");
        }
        // By then, any lost replica still running has stopped serving.
        tokio::time::sleep(self.control.node_lease_ttl().mul_f64(LEASE_DRIFT)).await;
        if !self.leads_control() {
            return None;
        }
        let mut best: Option<(Option<u64>, Option<u64>, ProcessId)> = None;
        for process in &alive {
            let request = Request::Survivor {
                ns: record.id,
                epoch: record.epoch,
            };
            let response = if *process == self.process {
                self.survivor(record.id, record.epoch)
            } else {
                let Some(addr) = self.addr_of(process) else {
                    continue;
                };
                match self.send(addr, &request, self.settings.rpc_timeout).await {
                    Ok(response) => response,
                    Err(_) => continue,
                }
            };
            if let Response::Survivor { last_log, applied } = response
                && best.is_none_or(|(l, _, _)| last_log > l)
            {
                best = Some((last_log, applied, *process));
            }
        }
        let Some((last_log, applied, survivor)) = best else {
            return refuse("no surviving replica answered".into());
        };
        let entry = StoreEntry::Recover {
            name: name.clone(),
            version: record.version,
            survivor,
        };
        match self.control_write(&entry).await? {
            StoreEntryReply::Updated(r) => {
                tracing::warn!(namespace = %name, %survivor, epoch = r.epoch, "namespace recovering");
                Some(LeaderReply::Recovered(Recovery {
                    epoch: r.epoch,
                    revision: last_log.unwrap_or(0),
                    committed: applied.unwrap_or(0),
                }))
            }
            StoreEntryReply::Refused(refusal) => {
                Some(LeaderReply::Entry(StoreEntryReply::Refused(refusal)))
            }
            _ => None,
        }
    }

    // ---- The snapshot sink ----

    fn sink(&self) -> Result<Arc<dyn SnapshotSink>, StoreError> {
        self.settings
            .sink
            .clone()
            .ok_or_else(|| StoreError::Config("no snapshot sink is configured".into()))
    }

    /// Namespace `name`'s snapshot in the sink, if any.
    async fn sink_snapshot(&self, name: &str) -> Result<Option<SinkSnapshot>, StoreError> {
        let sink = self.sink()?;
        let owned = name.to_owned();
        let blob = tokio::task::spawn_blocking(move || sink.get(&owned))
            .await
            .map_err(|e| StoreError::Config(e.to_string()))?
            .map_err(|e| StoreError::Config(format!("reading the snapshot sink: {e}")))?;
        let Some(blob) = blob else {
            return Ok(None);
        };
        tokio::task::spawn_blocking(move || SinkSnapshot::decode(&blob))
            .await
            .map_err(|e| StoreError::Config(e.to_string()))?
            .map(Some)
            .map_err(|e| StoreError::Config(e.0))
    }

    /// A restored namespace's starting point: its snapshot in the sink.
    async fn sink_seed(
        &self,
        name: &str,
        record: &NamespaceRecord,
    ) -> Result<(TreeSnapshot, u64), StoreError> {
        let snapshot = self
            .sink_snapshot(name)
            .await?
            .ok_or(StoreError::NotFound)?;
        if snapshot.kind != record.kind || snapshot.spec != record.spec {
            return Err(StoreError::ConfigMismatch);
        }
        // A namespace never written to stands at revision 0; the seeded state still needs
        // a log index of its own.
        Ok((snapshot.state, snapshot.index.max(1)))
    }

    async fn sink_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.settings.sink_every).await;
            self.clock.until_running().await;
            self.upload_all().await;
        }
    }

    /// Copy the snapshot of every namespace this node leads, while it holds its node
    /// lease, to the sink, if it changed since the last copy.
    async fn upload_all(&self) {
        let Some(sink) = self.settings.sink.clone() else {
            return;
        };
        let view = self.view();
        for (name, record) in &view.namespaces {
            let Some(replica) = self.replica(record.id, Some(record.epoch)) else {
                continue;
            };
            if !replica.group.status().is_leader || !self.control.node_lease_valid() {
                continue;
            }
            let (state, index) = replica.group.read(|t| (t.snapshot(), t.revision()));
            let key = (record.id, record.epoch);
            if self.uploaded.lock().expect("uploaded lock").get(&key) == Some(&index) {
                continue;
            }
            let snapshot = SinkSnapshot {
                name: name.clone(),
                kind: record.kind,
                spec: record.spec.clone(),
                namespace: record.id,
                index,
                state,
            };
            let sink = sink.clone();
            let put = tokio::task::spawn_blocking(move || {
                let blob = snapshot.encode();
                sink.put(&snapshot.name, &blob)
            })
            .await;
            match put {
                Ok(Ok(())) => {
                    tracing::debug!(namespace = %name, index, "snapshot copied to the sink");
                    self.uploaded
                        .lock()
                        .expect("uploaded lock")
                        .insert(key, index);
                }
                Ok(Err(e)) => {
                    tracing::warn!(namespace = %name, error = %e, "copying a snapshot to the sink");
                }
                Err(e) => tracing::warn!(namespace = %name, error = %e, "copying a snapshot"),
            }
        }
    }

    /// On the control leader: create namespace `name` from its snapshot in the sink, on
    /// one node with room. `None` if this node stopped leading.
    async fn restore(&self, name: String) -> Option<LeaderReply> {
        let refuse = |why: String| Some(LeaderReply::RecoveryRefused(why));
        if self.control.active_proto() < PROTO_RESTORE {
            return refuse(format!(
                "restoring needs every node to speak protocol {PROTO_RESTORE}"
            ));
        }
        let snapshot = match self.sink_snapshot(&name).await {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => {
                return Some(LeaderReply::Entry(StoreEntryReply::Refused(
                    StoreRefusal::NotFound,
                )));
            }
            Err(StoreError::Config(why)) => return refuse(why),
            Err(e) => return refuse(e.to_string()),
        };
        let _placing = self.placing.lock().await;
        let wait_until = Instant::now() + PLACEMENT_WAIT;
        let mut tries = 0;
        // Placed as a namespace of one replica: the snapshot seeds one, repair adds the
        // rest.
        let one = NamespaceSpec {
            replicas: 1,
            ..snapshot.spec.clone()
        };
        while tries < PLACEMENT_TRIES {
            let table = self.local_table();
            if table.namespaces.contains_key(&name) {
                return Some(LeaderReply::Entry(StoreEntryReply::Refused(
                    StoreRefusal::Exists,
                )));
            }
            let candidates = self.candidates(&table, &snapshot.spec)?;
            let Some(placement) = placement::place(&table, &one, &candidates) else {
                if candidates.iter().any(|c| !c.accepts) && Instant::now() < wait_until {
                    tokio::time::sleep(RETRY * 2).await;
                    continue;
                }
                return Some(LeaderReply::NotEnoughReplicas);
            };
            let entry = StoreEntry::Restore {
                name: name.clone(),
                kind: snapshot.kind,
                spec: snapshot.spec.clone(),
                process: placement[0],
            };
            match self.control_write(&entry).await? {
                StoreEntryReply::Refused(StoreRefusal::Placement) => {
                    tries += 1;
                    tokio::time::sleep(RETRY).await;
                }
                reply => {
                    if let StoreEntryReply::Created(record) = &reply {
                        tracing::info!(
                            namespace = %name,
                            id = record.id,
                            index = snapshot.index,
                            "namespace restoring from the sink"
                        );
                    }
                    return Some(LeaderReply::Entry(reply));
                }
            }
        }
        Some(LeaderReply::NotEnoughReplicas)
    }
}

/// A recovered group's starting point from the replica `group` held: its state with every
/// command in its log applied, committed or not, and the index that state stands at.
fn seed_state(
    group: &Group<NamespaceTree>,
    limits: TreeLimits,
) -> Result<(TreeSnapshot, u64), quorumfs_raft::ApplyError> {
    let snapshot = group.read(StateMachine::snapshot);
    let mut index = group.applied_index().unwrap_or(0);
    let mut tree = NamespaceTree::new(limits);
    tree.restore(&snapshot)?;
    for (i, command) in group.unapplied() {
        tree.apply(i, &command)?;
        index = index.max(i);
    }
    index = index.max(group.status().last_log.unwrap_or(0));
    Ok((tree.snapshot(), index))
}
