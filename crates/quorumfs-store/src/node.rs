//! A node's store service: the namespace replicas it hosts, the table kept fresh from the
//! control leader, commands and reads routed to whichever node can serve them, and the
//! control leader's placement duties.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_control::{Control, ControlReply, ExtId};
use quorumfs_membership::{Membership, ProcessId};
use quorumfs_raft::{Group, GroupError, GroupId, GroupRouter, GroupSettings, RaftNodeId};
use quorumfs_transport::{Clock, Transport};
use tokio::sync::{Notify, watch};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use crate::config::{NamespaceKind, NamespaceSpec, ReadMode, StoreError, Version};
use crate::placement::{self, Candidate};
use crate::state::{
    NamespaceRecord, StoreEntry, StoreEntryReply, StoreRefusal, StoreState, StoreTable,
};
use crate::tree::{
    ClientId, Command, NamespaceTree, Outcome, Refusal, StoreOp, StoreReply, TreeLimits, valid_key,
};
use crate::wire::{LeaderReply, LeaderRequest, Request, Response, STORE_SERVICE, ScanEntry};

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
        }
    }
}

/// One replica this node hosts.
struct Replica {
    epoch: u64,
    /// The voter that initializes the group: the one with the lowest id.
    first: bool,
    initialized: AtomicBool,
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
        });
        let tasks = vec![
            tokio::spawn(inner.clone().serve(incoming)).abort_handle(),
            tokio::spawn(inner.clone().refresh_loop()).abort_handle(),
            tokio::spawn(inner.clone().leader_loop()).abort_handle(),
        ];
        Ok(Self { inner, tasks })
    }

    /// The table as this node last saw it.
    pub fn table(&self) -> Arc<StoreTable> {
        self.inner.view()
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
            Some(LeaderReply::Entry(StoreEntryReply::Done)) | None => {
                return Err(StoreError::Timeout);
            }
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

    /// Check a key against the namespace's rules before sending it anywhere.
    pub fn check_key(&self, key: &[u8]) -> Result<(), StoreError> {
        if valid_key(self.record.kind, key) {
            Ok(())
        } else {
            Err(StoreError::InvalidKey)
        }
    }

    /// Apply `op` once, through the namespace's leader. Retried until the namespace's
    /// request timeout passes; a retry is applied once at most.
    pub async fn execute(&self, op: StoreOp) -> Result<StoreReply, StoreError> {
        self.inner.check_running()?;
        let command = {
            let (seq, acked) = self.inner.sessions.lock().expect("sessions lock").begin();
            Command {
                client: self.inner.client,
                seq,
                acked,
                fence: None,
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
        match &command.op {
            StoreOp::Put { key, .. } | StoreOp::Append { key, .. } | StoreOp::Delete { key } => {
                self.check_key(key)?;
            }
            StoreOp::Move { from, to } => {
                self.check_key(from)?;
                self.check_key(to)?;
            }
        }
        if command.data_bytes() > self.record.spec.max_write_bytes {
            return Err(StoreError::TooLarge);
        }
        let request = Request::Write {
            ns: self.record.id,
            epoch: self.record.epoch,
            command: Bytes::from(command.encode()),
        };
        match self.inner.route(&self.record, &request, true).await? {
            Response::Written(reply) => match reply.outcome {
                Outcome::Refused(refusal) => Err(match refusal {
                    Refusal::InvalidKey => StoreError::InvalidKey,
                    Refusal::TooLarge => StoreError::TooLarge,
                    Refusal::QuotaExceeded => StoreError::QuotaExceeded,
                    Refusal::NotFound => StoreError::NotFound,
                    Refusal::Fenced => StoreError::Fenced,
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
        self.inner.check_running()?;
        self.check_key(key)?;
        let request = Request::Get {
            ns: self.record.id,
            epoch: self.record.epoch,
            key: Bytes::copy_from_slice(key),
            mode,
        };
        match self
            .inner
            .route(&self.record, &request, mode != ReadMode::Local)
            .await?
        {
            Response::Value { found, revision } => Ok((found, revision)),
            other => Err(unexpected(other)),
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
            .route(&self.record, &request, mode != ReadMode::Local)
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
}

fn unexpected(response: Response) -> StoreError {
    match response {
        Response::Failed(e) => e,
        other => StoreError::Config(format!("unexpected response: {other:?}")),
    }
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

    /// Send `request` to a node that serves it: the namespace's leader if `leader`, else
    /// any replica. Retries until the request timeout.
    async fn route(
        &self,
        record: &NamespaceRecord,
        request: &Request,
        leader: bool,
    ) -> Result<Response, StoreError> {
        let deadline = Instant::now() + self.settings.request_timeout;
        let own = self.transport.local_addr();
        loop {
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
                    self.send(addr, request, self.settings.rpc_timeout.min(left))
                        .await
                };
                match response {
                    Ok(Response::NotLeader { leader: Some(hint) }) => {
                        self.hints
                            .lock()
                            .expect("hints lock")
                            .insert(record.id, hint);
                        queue.push_front(hint);
                    }
                    Ok(
                        Response::NotLeader { leader: None }
                        | Response::NotHosted
                        | Response::Unavailable(_),
                    )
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
            // The namespace may be gone.
            if self.view().namespace_by_id(record.id).is_none() {
                self.fetch_table().await;
                if self.view().namespace_by_id(record.id).is_none() {
                    return Err(StoreError::NotFound);
                }
            }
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
                    Response::Page {
                        entries: page
                            .into_iter()
                            .map(|(key, v)| ScanEntry {
                                key,
                                value: v.to_bytes(),
                                version: v.version(),
                            })
                            .collect(),
                        more,
                        revision: t.revision(),
                    }
                }),
                Err(response) => response,
            },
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
        match replica.group.ensure_leader().await {
            Ok(()) => Ok(replica),
            Err(GroupError::NotLeader { addr, .. }) => Err(Response::NotLeader { leader: addr }),
            Err(e) => Err(Response::Unavailable(e.to_string())),
        }
    }

    // ---- Requests to the control leader ----

    fn table_since(&self, have: u64) -> Response {
        if !self.control.status().is_leader {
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
        if status.is_leader {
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
            LeaderRequest::Create { .. } => (
                self.settings.request_timeout,
                PLACEMENT_WAIT + self.settings.rpc_timeout * 2,
            ),
            _ => (self.settings.rpc_timeout * 5, self.settings.rpc_timeout),
        };
        let deadline = Instant::now() + total;
        let wrapped = Request::Leader(request);
        loop {
            if let Some(Response::Leader(reply)) = self.to_leader(&wrapped, each).await {
                return Some(reply);
            }
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    async fn on_leader_request(&self, request: LeaderRequest) -> Response {
        if !self.control.status().is_leader {
            return self.control_not_leader();
        }
        let reply = match request {
            LeaderRequest::Register { process, bytes } => self
                .control_write(&StoreEntry::Budget { process, bytes })
                .await
                .map(LeaderReply::Entry),
            LeaderRequest::Create { name, kind, spec } => self.create(name, kind, spec).await,
            LeaderRequest::Delete { name } => self
                .control_write(&StoreEntry::DeleteNamespace { name })
                .await
                .map(LeaderReply::Entry),
        };
        match reply {
            Some(reply) => Response::Leader(reply),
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
                accepts: live.contains(process) && lease_ok && zone.is_none_or(|z| z.is_some()),
            });
        }
        Some(candidates)
    }

    async fn control_write(&self, entry: &StoreEntry) -> Option<StoreEntryReply> {
        match self.control.write(entry.entry()).await {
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
        let fresh = if self.control.status().is_leader {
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
            self.view.send_replace(Arc::new(fresh));
        }
        true
    }

    async fn refresh_loop(self: Arc<Self>) {
        loop {
            self.clock.until_running().await;
            self.fetch_table().await;
            self.register().await;
            self.reconcile().await;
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
        }
    }

    /// Start the replicas the table gives this node, initialize new groups, and stop the
    /// replicas it no longer holds.
    async fn reconcile(&self) {
        let _guard = self.reconciling.lock().await;
        let view = self.view();
        for (name, record) in &view.namespaces {
            let Some(id) = record.replica_of(&self.process) else {
                continue;
            };
            let replica = match self.replica(record.id, Some(record.epoch)) {
                Some(replica) => replica,
                None => {
                    let limits = TreeLimits {
                        kind: record.kind,
                        max_bytes: record.spec.max_bytes,
                        max_write_bytes: record.spec.max_write_bytes,
                    };
                    let group = Group::start(
                        GroupId::Namespace {
                            id: record.id,
                            epoch: record.epoch,
                        },
                        id,
                        NamespaceTree::new(limits),
                        self.transport.clone(),
                        &self.router,
                        self.group_settings(name, &record.spec),
                    )
                    .await;
                    let group = match group {
                        Ok(group) => group,
                        Err(e) => {
                            tracing::warn!(namespace = %name, error = %e, "starting a replica");
                            continue;
                        }
                    };
                    let replica = Arc::new(Replica {
                        epoch: record.epoch,
                        first: record.voters.keys().next() == Some(&id),
                        initialized: AtomicBool::new(false),
                        group,
                    });
                    self.replicas
                        .lock()
                        .expect("replicas lock")
                        .insert(record.id, replica.clone());
                    replica
                }
            };
            if replica.first && !replica.initialized.load(Ordering::Acquire) {
                self.initialize(&replica, record).await;
            }
        }
        let gone: Vec<Arc<Replica>> = {
            let mut replicas = self.replicas.lock().expect("replicas lock");
            let ids: Vec<u64> = replicas
                .iter()
                .filter(|(id, r)| {
                    view.namespace_by_id(**id)
                        .is_none_or(|(_, rec)| rec.epoch != r.epoch || !rec.is_voter(&self.process))
                })
                .map(|(id, _)| *id)
                .collect();
            ids.into_iter()
                .filter_map(|id| replicas.remove(&id))
                .collect()
        };
        for replica in gone {
            replica.group.shutdown().await;
        }
    }

    /// Make the namespace's group with every voter, once their addresses are known.
    async fn initialize(&self, replica: &Replica, record: &NamespaceRecord) {
        if !replica.group.status().voters.is_empty() {
            replica.initialized.store(true, Ordering::Release);
            return;
        }
        let members: Option<BTreeMap<RaftNodeId, SocketAddr>> = record
            .voters
            .iter()
            .map(|(id, p)| self.addr_of(p).map(|addr| (*id, addr)))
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

    async fn leader_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(LEAD_EVERY).await;
            self.clock.until_running().await;
            if !self.control.status().is_leader {
                continue;
            }
            // Forget the budgets of processes that exited holding no replica.
            let table = self.local_table();
            let live: BTreeSet<ProcessId> = self
                .control
                .read(|s| s.core().ids.keys().copied().collect());
            for process in table.budgets.keys() {
                if !live.contains(process) && table.hosted_by(process).next().is_none() {
                    self.control_write(&StoreEntry::Forget { process: *process })
                        .await;
                }
            }
        }
    }
}
