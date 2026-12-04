use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_membership::{Membership, MembershipError, ProcessId, Profile};
use quorumfs_raft::{
    ApplyError, Group, GroupError, GroupId, GroupRouter, GroupSettings, GroupStatus, RaftNodeId,
};
use quorumfs_transport::{Incoming, Transport, TransportError};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use crate::extension::ControlExtension;
use crate::rpc::{CONTROL_SERVICE, Request, Response};
use crate::state::bootstrap_id;
use crate::{ControlEntry, ControlReply, ControlState, Rejection};

/// How long to wait before asking the control group again after a failed request.
const RETRY: Duration = Duration::from_millis(200);
/// The longest wait for a learner to catch up before giving up on it this round.
const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(10);
/// The longest one round of voter repair may take.
const RECONCILE_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a node that failed to catch up as a learner is passed over.
const CANDIDATE_BACKOFF: Duration = Duration::from_secs(30);
/// The cluster epoch of a newly bootstrapped cluster.
const FIRST_EPOCH: u64 = 1;

/// How a node takes part in the control group.
#[derive(Clone, Debug)]
pub struct ControlSettings {
    /// The cluster id, recorded at bootstrap.
    pub cluster_id: String,
    /// Start a new cluster if gossip shows none. Set it on exactly one node.
    pub bootstrap: bool,
    /// How many voters the control group keeps.
    pub voters: usize,
    /// How long a voter may be unreachable before it is replaced. A voter whose process
    /// restarted is replaced at once.
    pub replace_after: Duration,
    /// Node lease length; renewed every third of it.
    pub node_lease_ttl: Duration,
    /// A node treats its lease as lost this long before the leader would.
    pub lease_margin: Duration,
    /// How long a bootstrap node listens to gossip for an existing cluster.
    pub discovery_wait: Duration,
    /// Timeout of one control RPC.
    pub rpc_timeout: Duration,
    /// How often the leader checks the voter set.
    pub reconcile_every: Duration,
    /// Raft timing for the control group.
    pub group: GroupSettings,
}

impl ControlSettings {
    /// Defaults for a cluster named `cluster_id`.
    pub fn new(cluster_id: impl Into<String>) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            bootstrap: false,
            voters: 3,
            replace_after: Duration::from_secs(30),
            node_lease_ttl: Duration::from_secs(10),
            lease_margin: Duration::from_secs(2),
            discovery_wait: Duration::from_secs(3),
            rpc_timeout: Duration::from_secs(1),
            reconcile_every: Duration::from_millis(500),
            group: GroupSettings {
                name: "control".into(),
                ..GroupSettings::default()
            },
        }
    }
}

/// Why a control call failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ControlError {
    /// The cluster runs another profile.
    #[error("the cluster runs profile {}, this node runs {ours}", theirs.map_or("unknown".to_owned(), |p| p.to_string()))]
    ProfileMismatch {
        /// This node's profile.
        ours: Profile,
        /// The cluster's, if this version knows all its extensions.
        theirs: Option<Profile>,
    },
    /// The control group refused, for good.
    #[error("refused: {0}")]
    Rejected(String),
    /// No control leader answered.
    #[error("control group unavailable: {0}")]
    Unavailable(String),
    /// `leave()` found no node to take over this node's duties in time.
    #[error("no replacement target")]
    NoReplacementTarget,
    /// The settings or extensions are invalid.
    #[error("invalid control settings: {0}")]
    Config(String),
    /// This node's control duties have stopped, after `leave()` or `shutdown()`.
    #[error("control has shut down")]
    Shutdown,
    /// Membership failed.
    #[error(transparent)]
    Membership(MembershipError),
    /// The control group's Raft failed.
    #[error(transparent)]
    Group(#[from] GroupError),
    /// The transport failed.
    #[error(transparent)]
    Transport(#[from] TransportError),
}

impl From<MembershipError> for ControlError {
    fn from(e: MembershipError) -> Self {
        match e {
            MembershipError::ProfileMismatch { ours, theirs } => {
                ControlError::ProfileMismatch { ours, theirs }
            }
            e => ControlError::Membership(e),
        }
    }
}

/// The leader's volatile state: rebuilt from scratch whenever this node becomes leader.
#[derive(Default)]
struct LeaderState {
    /// When this node became leader; `None` while it isn't.
    since: Option<Instant>,
    /// When each process's node lease was last renewed through this leader.
    renewed: HashMap<ProcessId, Instant>,
    /// Processes that released their node lease.
    released: HashSet<ProcessId>,
    /// When each voter was first seen unreachable.
    down_since: HashMap<RaftNodeId, Instant>,
    /// Members asked to leave, and whether they allow the group to shrink.
    leaving: BTreeMap<RaftNodeId, bool>,
    /// Nodes that last failed to catch up as learners, and when.
    failed: HashMap<RaftNodeId, Instant>,
}

type Renewal = (ProcessId, oneshot::Sender<Response>);

struct Inner<T> {
    settings: ControlSettings,
    membership: Arc<Membership>,
    transport: T,
    process: ProcessId,
    data_addr: SocketAddr,
    group: Group<ControlState>,
    leader_hint: Mutex<Option<SocketAddr>>,
    leader: Mutex<LeaderState>,
    /// Until when this node's own node lease is valid.
    lease: watch::Sender<Option<Instant>>,
    renewals: mpsc::Sender<Renewal>,
}

/// This node's part in the control group: its replica, the RPCs it answers when leader,
/// the voter repair it runs when leader, and its own node lease.
///
/// Every node runs a replica under its own Raft id; only the voters and, briefly, a
/// learner being promoted are members of the group.
pub struct Control<T: Transport> {
    inner: Arc<Inner<T>>,
    tasks: Mutex<Vec<AbortHandle>>,
    stopped: AtomicBool,
}

impl<T: Transport> std::fmt::Debug for Control<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Control")
            .field("id", &self.inner.group.id())
            .field("process", &self.inner.process)
            .finish_non_exhaustive()
    }
}

/// Peers that have a Raft id: `(raft id, data address)`, by id.
fn control_peers(membership: &Membership) -> Vec<(RaftNodeId, SocketAddr)> {
    let mut peers: Vec<_> = membership
        .members()
        .into_iter()
        .filter_map(|m| {
            let meta = m.meta?;
            Some((meta.raft_id?, meta.data_addr))
        })
        .collect();
    peers.sort();
    peers
}

/// Wait for gossip, up to `settings.discovery_wait`, and report whether a cluster with a
/// control group is visible.
async fn cluster_exists(
    membership: &Membership,
    settings: &ControlSettings,
) -> Result<bool, ControlError> {
    let deadline = Instant::now() + settings.discovery_wait;
    if let Ok(joined) = tokio::time::timeout_at(deadline, membership.joined()).await {
        joined?;
    }
    loop {
        if !control_peers(membership).is_empty() {
            return Ok(true);
        }
        if Instant::now() >= deadline {
            return Ok(false);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Send `request` to the control leader: the last known one, then any control member.
async fn call<T: Transport>(
    transport: &T,
    membership: &Membership,
    hint: &Mutex<Option<SocketAddr>>,
    local: Option<&GroupStatus>,
    request: &Request,
    timeout: Duration,
) -> Result<Response, ControlError> {
    let own = membership.local_meta().data_addr;
    let mut candidates: Vec<SocketAddr> = Vec::new();
    candidates.extend(*hint.lock().expect("hint lock"));
    if let Some(status) = local {
        candidates.extend(status.leader.and_then(|l| status.addrs.get(&l).copied()));
        candidates.extend(
            status
                .voters
                .iter()
                .filter_map(|v| status.addrs.get(v).copied()),
        );
    }
    candidates.extend(control_peers(membership).into_iter().map(|(_, addr)| addr));
    let mut tried = HashSet::from([own]);
    let body = Bytes::from(request.encode());
    let mut last_error = "no control member known".to_owned();
    let mut queue: std::collections::VecDeque<SocketAddr> = candidates.into();
    while let Some(to) = queue.pop_front() {
        if !tried.insert(to) {
            continue;
        }
        let reply = match transport
            .request(to, CONTROL_SERVICE, body.clone(), timeout)
            .await
        {
            Ok(reply) => reply,
            Err(e) => {
                last_error = format!("{to}: {e}");
                continue;
            }
        };
        let Ok(response) = postcard::from_bytes::<Response>(&reply) else {
            last_error = format!("{to}: undecodable response");
            continue;
        };
        match response {
            Response::NotLeader { leader } => {
                last_error = format!("{to} is not the leader");
                if let Some(leader) = leader {
                    queue.push_front(leader);
                }
            }
            response => {
                *hint.lock().expect("hint lock") = Some(to);
                return Ok(response);
            }
        }
    }
    *hint.lock().expect("hint lock") = None;
    Err(ControlError::Unavailable(last_error))
}

impl<T: Transport> Control<T> {
    /// Join the control group, or bootstrap it, and start this node's control duties.
    ///
    /// A bootstrap node first listens to gossip for `discovery_wait`: if it sees a control
    /// group, it joins that instead. Any other node waits until a control leader allocates
    /// it a Raft id. `router` must be serving `transport`.
    pub async fn start(
        membership: Arc<Membership>,
        transport: T,
        router: &GroupRouter,
        settings: ControlSettings,
        extensions: Vec<Box<dyn ControlExtension>>,
    ) -> Result<Self, ControlError> {
        let meta = membership.local_meta();
        let profile = meta.profile;
        let process = membership.local_id().process();
        let state = ControlState::new(profile, extensions)
            .map_err(|ApplyError(e)| ControlError::Config(e))?;
        let hint = Mutex::new(None);

        let bootstrap = settings.bootstrap && !cluster_exists(&membership, &settings).await?;
        let id = if bootstrap {
            bootstrap_id(FIRST_EPOCH)
        } else {
            membership.joined().await?;
            loop {
                let request = Request::AllocateId { process };
                match call(
                    &transport,
                    &membership,
                    &hint,
                    None,
                    &request,
                    settings.rpc_timeout,
                )
                .await
                {
                    Ok(Response::Id(id)) => break id,
                    Ok(Response::Rejected(reason)) => return Err(ControlError::Rejected(reason)),
                    Ok(other) => tracing::debug!(?other, "allocating a Raft id"),
                    Err(e) => tracing::debug!(error = %e, "allocating a Raft id"),
                }
                tokio::time::sleep(RETRY).await;
            }
        };
        let group = Group::start(
            GroupId::Control,
            id,
            state,
            transport.clone(),
            router,
            settings.group.clone(),
        )
        .await?;
        if bootstrap {
            tracing::info!(id, cluster = %settings.cluster_id, %profile, "bootstrapping the control group");
            if let Err(e) =
                Self::bootstrap(&group, &settings, profile, process, meta.data_addr).await
            {
                group.shutdown().await;
                return Err(e);
            }
        }
        if let Err(e) = membership
            .update_meta_with(move |m| m.raft_id = Some(id))
            .await
        {
            group.shutdown().await;
            return Err(e.into());
        }

        let (renew_tx, renew_rx) = mpsc::channel(1024);
        let inner = Arc::new(Inner {
            data_addr: meta.data_addr,
            settings,
            membership,
            transport,
            process,
            group,
            leader_hint: hint,
            leader: Mutex::new(LeaderState::default()),
            lease: watch::channel(None).0,
            renewals: renew_tx,
        });
        let incoming = match inner.transport.serve(CONTROL_SERVICE) {
            Ok(incoming) => incoming,
            Err(e) => {
                inner.group.shutdown().await;
                return Err(e.into());
            }
        };
        let tasks = vec![
            tokio::spawn(inner.clone().serve(incoming)).abort_handle(),
            tokio::spawn(inner.clone().confirm_renewals(renew_rx)).abort_handle(),
            tokio::spawn(inner.clone().track_leadership()).abort_handle(),
            tokio::spawn(inner.clone().reconcile_loop()).abort_handle(),
            tokio::spawn(inner.clone().renew_loop()).abort_handle(),
        ];
        tracing::info!(id, %process, "control started");
        Ok(Self {
            inner,
            tasks: Mutex::new(tasks),
            stopped: AtomicBool::new(false),
        })
    }

    async fn bootstrap(
        group: &Group<ControlState>,
        settings: &ControlSettings,
        profile: Profile,
        process: ProcessId,
        data_addr: SocketAddr,
    ) -> Result<(), ControlError> {
        group
            .initialize(BTreeMap::from([(group.id(), data_addr)]))
            .await?;
        let init = ControlEntry::Init {
            cluster_id: settings.cluster_id.clone(),
            profile: profile.bits(),
            cluster_epoch: FIRST_EPOCH,
            bootstrap: process,
        };
        loop {
            match group.write(init.encode()).await {
                Ok(_) => return Ok(()),
                // The election of the single voter is still under way.
                Err(GroupError::NotLeader { .. }) => {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// This node's Raft id in the control group.
    pub fn id(&self) -> RaftNodeId {
        self.inner.group.id()
    }

    /// This node's process id.
    pub fn process(&self) -> ProcessId {
        self.inner.process
    }

    /// The control group's membership and leadership, as this node last saw them.
    pub fn status(&self) -> GroupStatus {
        self.inner.group.status()
    }

    /// Read this replica's state. Only voters' replicas are kept up to date.
    pub fn read<R>(&self, f: impl FnOnce(&ControlState) -> R) -> R {
        self.inner.group.read(f)
    }

    /// Whether this node's node lease is valid now.
    pub fn node_lease_valid(&self) -> bool {
        self.inner
            .lease
            .borrow()
            .is_some_and(|until| Instant::now() < until)
    }

    /// Watch until when this node's node lease is valid.
    pub fn node_lease(&self) -> watch::Receiver<Option<Instant>> {
        self.inner.lease.subscribe()
    }

    /// On the leader, whether `process`'s node lease has expired; `None` elsewhere.
    pub fn node_lease_expired(&self, process: &ProcessId) -> Option<bool> {
        self.inner.lease_expired(process)
    }

    /// Write `entry` through this node, if it leads.
    pub async fn write(&self, entry: ControlEntry) -> Result<ControlReply, ControlError> {
        self.check_running()?;
        self.inner.write(&entry).await
    }

    fn check_running(&self) -> Result<(), ControlError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(ControlError::Shutdown);
        }
        Ok(())
    }

    /// Take this node out of the control group and end its node lease.
    ///
    /// A voter is replaced first: a leader hands its leadership to another voter, then the
    /// leader adds a replacement and removes this node. Without a replacement within
    /// `timeout`, this fails with [`ControlError::NoReplacementTarget`], unless `shrink`
    /// lets the group go on one voter short.
    pub async fn leave(&self, shrink: bool, timeout: Duration) -> Result<(), ControlError> {
        self.check_running()?;
        let inner = &self.inner;
        let deadline = Instant::now() + timeout;
        let request = Request::Leave {
            process: inner.process,
            shrink,
        };
        loop {
            let status = inner.group.status();
            let member = status.voters.contains(&inner.group.id())
                || status.learners.contains(&inner.group.id());
            if !member && status.leader.is_some() {
                break;
            }
            match inner.request(&request).await {
                Ok(Response::Left) => break,
                Ok(Response::Rejected(reason)) => return Err(ControlError::Rejected(reason)),
                Ok(_) | Err(_) if Instant::now() >= deadline => {
                    return Err(ControlError::NoReplacementTarget);
                }
                _ => tokio::time::sleep(RETRY).await,
            }
        }
        // Stop offering this node as a control member before its replica stops.
        if let Err(e) = inner
            .membership
            .update_meta_with(|m| m.raft_id = None)
            .await
        {
            tracing::debug!(error = %e, "withdrawing the Raft id from gossip");
        }
        let release = Request::ReleaseLease {
            process: inner.process,
        };
        if let Err(e) = inner.request(&release).await {
            tracing::debug!(error = %e, "releasing the node lease");
        }
        inner.lease.send_replace(None);
        self.shutdown().await;
        Ok(())
    }

    /// Stop this node's control duties and its replica.
    pub async fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        for task in self.tasks.lock().expect("tasks lock").drain(..) {
            task.abort();
        }
        self.inner.group.shutdown().await;
    }

    /// Stop at once, as a crash would: no hand-off, no goodbye.
    pub fn abort(&self) {
        self.stopped.store(true, Ordering::Release);
        for task in self.tasks.lock().expect("tasks lock").drain(..) {
            task.abort();
        }
        let inner = self.inner.clone();
        tokio::spawn(async move { inner.group.shutdown().await });
    }
}

impl<T: Transport> Inner<T> {
    fn leader_state(&self) -> MutexGuard<'_, LeaderState> {
        self.leader.lock().expect("leader state lock")
    }

    fn leader_addr(status: &GroupStatus) -> Option<SocketAddr> {
        status.leader.and_then(|l| status.addrs.get(&l).copied())
    }

    async fn write(&self, entry: &ControlEntry) -> Result<ControlReply, ControlError> {
        let (_, reply) = self.group.write(entry.encode()).await?;
        ControlReply::decode(&reply).map_err(|ApplyError(e)| ControlError::Config(e))
    }

    /// Ask the leader: this node itself if it leads, else over the transport.
    async fn request(&self, request: &Request) -> Result<Response, ControlError> {
        let status = self.group.status();
        if status.is_leader {
            return Ok(self.handle(request.clone()).await);
        }
        call(
            &self.transport,
            &self.membership,
            &self.leader_hint,
            Some(&status),
            request,
            self.settings.rpc_timeout,
        )
        .await
    }

    fn lease_expired(&self, process: &ProcessId) -> Option<bool> {
        let state = self.leader_state();
        let since = state.since?;
        if state.released.contains(process) {
            return Some(true);
        }
        let last = state
            .renewed
            .get(process)
            .copied()
            .unwrap_or(since)
            .max(since);
        Some(Instant::now().duration_since(last) > self.settings.node_lease_ttl)
    }

    /// Answer control RPCs.
    async fn serve(self: Arc<Self>, mut incoming: mpsc::Receiver<Incoming>) {
        while let Some(request) = incoming.recv().await {
            let inner = self.clone();
            tokio::spawn(async move {
                let response = match postcard::from_bytes::<Request>(&request.body) {
                    Ok(req) => inner.handle(req).await,
                    Err(_) => Response::Rejected("undecodable control request".into()),
                };
                request.respond(Bytes::from(response.encode()));
            });
        }
    }

    async fn handle(&self, request: Request) -> Response {
        let status = self.group.status();
        if !status.is_leader {
            return Response::NotLeader {
                leader: Self::leader_addr(&status),
            };
        }
        match request {
            Request::AllocateId { process } => {
                match self.write(&ControlEntry::AllocateId { process }).await {
                    Ok(ControlReply::Id(id)) => Response::Id(id),
                    Ok(ControlReply::Rejected(Rejection::NotInitialized)) => {
                        Response::Retry("not initialized yet".into())
                    }
                    Ok(ControlReply::Rejected(r)) => Response::Rejected(r.to_string()),
                    Ok(other) => Response::Rejected(format!("unexpected reply {other:?}")),
                    Err(ControlError::Group(GroupError::NotLeader { addr, .. })) => {
                        Response::NotLeader { leader: addr }
                    }
                    Err(e) => Response::Retry(e.to_string()),
                }
            }
            Request::RenewLease { process } => {
                let known = self.group.read(|s| s.raft_id(&process).is_some());
                if !known {
                    return Response::Rejected(format!("{process} has no Raft id"));
                }
                let (tx, rx) = oneshot::channel();
                if self.renewals.send((process, tx)).await.is_err() {
                    return Response::Retry("shutting down".into());
                }
                rx.await.unwrap_or(Response::Retry("shutting down".into()))
            }
            Request::Leave { process, shrink } => {
                let Some(id) = self.group.read(|s| s.raft_id(&process)) else {
                    return Response::Left;
                };
                let mut state = self.leader_state();
                if !status.voters.contains(&id) && !status.learners.contains(&id) {
                    state.leaving.remove(&id);
                    return Response::Left;
                }
                state.leaving.insert(id, shrink);
                Response::Retry("replacing this node".into())
            }
            Request::ReleaseLease { process } => {
                let mut state = self.leader_state();
                state.renewed.remove(&process);
                state.released.insert(process);
                Response::Released
            }
        }
    }

    /// Confirm leadership once per batch of renewals, then acknowledge them.
    async fn confirm_renewals(self: Arc<Self>, mut renewals: mpsc::Receiver<Renewal>) {
        while let Some(first) = renewals.recv().await {
            let mut batch = vec![first];
            while let Ok(next) = renewals.try_recv() {
                batch.push(next);
            }
            let confirmed = self.group.ensure_leader().await;
            let now = Instant::now();
            let mut state = self.leader_state();
            for (process, reply) in batch {
                let response = match &confirmed {
                    Ok(()) => {
                        state.renewed.insert(process, now);
                        state.released.remove(&process);
                        Response::Renewed
                    }
                    Err(GroupError::NotLeader { addr, .. }) => {
                        Response::NotLeader { leader: *addr }
                    }
                    Err(e) => Response::Retry(e.to_string()),
                };
                let _ = reply.send(response);
            }
        }
    }

    /// Reset the leader's volatile state whenever this node becomes leader.
    async fn track_leadership(self: Arc<Self>) {
        let mut status = self.group.watch();
        let mut was_leader = false;
        loop {
            let is_leader = status.borrow_and_update().is_leader;
            if is_leader != was_leader {
                let mut state = self.leader_state();
                *state = LeaderState::default();
                if is_leader {
                    // Every lease counts as renewed now: never judge one expired before its
                    // holder would.
                    state.since = Some(Instant::now());
                    tracing::info!(id = self.group.id(), "became control leader");
                }
                was_leader = is_leader;
            }
            if status.changed().await.is_err() {
                return;
            }
        }
    }

    /// Keep this node's node lease renewed.
    async fn renew_loop(self: Arc<Self>) {
        let ttl = self.settings.node_lease_ttl;
        let request = Request::RenewLease {
            process: self.process,
        };
        loop {
            let sent = Instant::now();
            match self.request(&request).await {
                Ok(Response::Renewed) => {
                    self.lease
                        .send_replace(Some(sent + ttl.saturating_sub(self.settings.lease_margin)));
                    tokio::time::sleep_until(sent + ttl / 3).await;
                }
                other => {
                    tracing::debug!(?other, "node lease renewal failed");
                    tokio::time::sleep(RETRY).await;
                }
            }
        }
    }

    async fn reconcile_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.settings.reconcile_every).await;
            // A membership change that never completes must not stop repair for good.
            match tokio::time::timeout(RECONCILE_TIMEOUT, self.reconcile()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => tracing::debug!(error = %e, "control voter repair"),
                Err(_) => tracing::warn!("a control voter repair round timed out"),
            }
        }
    }

    /// On the leader: make one change towards the target voter set.
    ///
    /// In order: drop leftover learners; replace a voter that is leaving, whose process
    /// has exited, or that has been unreachable for `replace_after`; grow to `voters`;
    /// move a voter out of a zone that holds two when a free zone has a live node.
    async fn reconcile(&self) -> Result<(), ControlError> {
        let status = self.group.status();
        if !status.is_leader {
            return Ok(());
        }
        let me = self.group.id();
        let processes: BTreeMap<RaftNodeId, ProcessId> = self
            .group
            .read(|s| s.core().ids.iter().map(|(p, id)| (*id, *p)).collect());

        // Live nodes with a current Raft id: (data address, zone).
        let mut live: BTreeMap<RaftNodeId, (SocketAddr, Option<String>)> = BTreeMap::new();
        let own_zone = self.membership.local_meta().zone().map(str::to_owned);
        live.insert(me, (self.data_addr, own_zone));
        for member in self.membership.members() {
            let Some(meta) = member.meta else { continue };
            let Some(id) = meta.raft_id else { continue };
            if processes.get(&id) == Some(&member.id.process()) {
                live.insert(id, (meta.data_addr, meta.zone().map(str::to_owned)));
            }
        }

        let now = Instant::now();
        let (leaving, down_since, failed) = {
            let mut state = self.leader_state();
            state
                .failed
                .retain(|_, at| now.duration_since(*at) < CANDIDATE_BACKOFF);
            let members: BTreeSet<RaftNodeId> =
                status.voters.union(&status.learners).copied().collect();
            state.leaving.retain(|id, _| members.contains(id));
            state.down_since.retain(|id, _| status.voters.contains(id));
            for voter in &status.voters {
                if live.contains_key(voter) {
                    state.down_since.remove(voter);
                } else {
                    state.down_since.entry(*voter).or_insert(now);
                }
            }
            (
                state.leaving.clone(),
                state.down_since.clone(),
                state.failed.clone(),
            )
        };

        // A learner at the start of a round is left over from an interrupted change.
        if !status.learners.is_empty() {
            self.group.remove_learners(status.learners.clone()).await?;
            return Ok(());
        }

        let zone = |id: &RaftNodeId| live.get(id).and_then(|(_, z)| z.clone());
        let candidates: Vec<RaftNodeId> = live
            .keys()
            .filter(|id| {
                !status.voters.contains(id) && !leaving.contains_key(id) && !failed.contains_key(id)
            })
            .copied()
            .collect();
        // Prefer a candidate in a zone none of `staying` is in.
        let pick = |staying: &BTreeSet<RaftNodeId>| {
            let used: BTreeSet<Option<String>> = staying.iter().map(zone).collect();
            candidates
                .iter()
                .find(|c| !used.contains(&zone(c)))
                .or(candidates.first())
                .copied()
        };

        // Voters to replace, and whether the group may shrink instead.
        let mut replace: Vec<(RaftNodeId, bool)> = status
            .voters
            .iter()
            .filter_map(|v| {
                if let Some(shrink) = leaving.get(v) {
                    Some((*v, *shrink))
                } else if !processes.contains_key(v) {
                    // Its process exited (a restart got a new id) or was evicted.
                    Some((*v, true))
                } else {
                    let down = down_since.get(v)?;
                    (now.duration_since(*down) >= self.settings.replace_after)
                        .then_some((*v, false))
                }
            })
            .collect();
        // Deal with the others before this node.
        replace.sort_by_key(|(v, _)| *v == me);

        if let Some(&(out, may_shrink)) = replace.first() {
            let staying: BTreeSet<RaftNodeId> = status
                .voters
                .iter()
                .filter(|v| **v != out)
                .copied()
                .collect();
            if out == me
                && let Some(&to) = staying
                    .iter()
                    .find(|v| live.contains_key(v) && !replace.iter().any(|(r, _)| r == *v))
            {
                tracing::info!(to, "control leader leaving: transferring leadership");
                self.group.transfer_leader(to).await?;
                return Ok(());
            }
            if let Some(new) = pick(&staying) {
                tracing::info!(out, new, "replacing a control voter");
                self.promote(new, &live, staying).await?;
            } else if may_shrink && !staying.is_empty() {
                tracing::info!(out, "removing a control voter with no replacement");
                self.group.change_voters(staying).await?;
            }
            return Ok(());
        }

        if status.voters.len() < self.settings.voters {
            if let Some(new) = pick(&status.voters) {
                tracing::info!(new, "adding a control voter");
                self.promote(new, &live, status.voters.clone()).await?;
            }
            return Ok(());
        }

        // Spread across zones: swap out a voter that shares its zone, never this node.
        let shared = status
            .voters
            .iter()
            .find(|v| **v != me && status.voters.iter().any(|w| w != *v && zone(w) == zone(v)));
        if let Some(&out) = shared {
            let staying: BTreeSet<RaftNodeId> = status
                .voters
                .iter()
                .filter(|v| **v != out)
                .copied()
                .collect();
            let used: BTreeSet<Option<String>> = status.voters.iter().map(zone).collect();
            if let Some(&new) = candidates.iter().find(|c| !used.contains(&zone(c))) {
                tracing::info!(out, new, "moving a control voter to another zone");
                self.promote(new, &live, staying).await?;
            }
        }
        Ok(())
    }

    /// Add `new` as a learner, wait for it to catch up, then make the voters `staying`
    /// plus `new`.
    async fn promote(
        &self,
        new: RaftNodeId,
        live: &BTreeMap<RaftNodeId, (SocketAddr, Option<String>)>,
        mut staying: BTreeSet<RaftNodeId>,
    ) -> Result<(), ControlError> {
        let (addr, _) = live[&new];
        let added = tokio::time::timeout(CATCH_UP_TIMEOUT, self.group.add_learner(new, addr))
            .await
            .map_err(|_| ControlError::Unavailable(format!("learner {new} didn't catch up")))
            .and_then(|added| added.map_err(ControlError::from));
        if let Err(e) = added {
            // Try another node next round; the next round also drops this learner.
            self.leader_state().failed.insert(new, Instant::now());
            return Err(e);
        }
        staying.insert(new);
        self.group.change_voters(staying).await?;
        Ok(())
    }
}
