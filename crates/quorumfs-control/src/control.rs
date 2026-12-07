use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_membership::{Membership, MembershipError, ProcessId, Profile};
use quorumfs_raft::{
    ApplyError, Group, GroupError, GroupId, GroupRouter, GroupSettings, GroupStatus, RaftNodeId,
};
use quorumfs_transport::{Clock, Incoming, Transport, TransportError};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use crate::extension::ControlExtension;
use crate::lease::{Lease, LeaseShared};
use crate::rpc::{CONTROL_SERVICE, Request, Response};
use crate::state::{PROTO_RECOVERY, bootstrap_id, id_epoch};
use crate::{ControlEntry, ControlReply, ControlState, Rejection};
use quorumfs_membership::ProtoRange;

/// How long to wait before asking the control group again after a failed request.
pub(crate) const RETRY: Duration = Duration::from_millis(200);
/// The longest wait between attempts to take a lease someone else holds.
const LEAD_POLL: Duration = Duration::from_secs(1);
/// The shortest wait between those attempts.
const LEAD_POLL_MIN: Duration = Duration::from_millis(10);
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
    /// The wire protocol versions this node speaks. The control leader raises the
    /// cluster's active version to the highest every member speaks, and refuses a node
    /// that doesn't speak the active one. Only tests set anything but
    /// [`ProtoRange::CURRENT`], to stand in for older builds.
    pub proto: ProtoRange,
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
                metrics_label: "control",
                ..GroupSettings::default()
            },
            proto: ProtoRange::CURRENT,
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
    /// `force_recover` was refused: the control group may still have a majority, a voter
    /// asserted dead is alive, or this node can't recover it.
    #[error("control recovery refused: {0}")]
    RecoveryRefused(String),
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

/// This node's own node lease, in its local clock's time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct NodeLease {
    /// Held until then; `None` before the first renewal and after leaving.
    pub(crate) until: Option<Duration>,
    /// Counts lapses: a lease granted under one epoch ends when the epoch changes, even if
    /// the node lease is renewed again later.
    pub(crate) epoch: u64,
}

/// What a renewal batch renews.
enum Renew {
    Node(ProcessId),
    Lease { name: String, token: u64 },
}

/// The leader's volatile state: rebuilt from scratch for every term this node leads, the
/// first time it is read in that term (see [`Inner::leader_state`]). Times are the leader's
/// local clock.
#[derive(Default)]
struct LeaderState {
    /// The replica and term this state belongs to: `None` while this node doesn't lead.
    term: Option<(RaftNodeId, u64)>,
    /// When this state was built, no earlier than this node became leader; `None` while it
    /// doesn't lead. Every lease counts as renewed then, so none is judged expired before
    /// its holder would judge it.
    since: Option<Duration>,
    /// When each process's node lease was last renewed through this leader.
    renewed: HashMap<ProcessId, Duration>,
    /// When each lease was last renewed through this leader, under which token.
    lease_renewed: HashMap<String, (u64, Duration)>,
    /// When this leader last proposed a grant of each lease. A grant's holder counts from
    /// before the proposal, so the lease expires no earlier than `ttl` after it: this
    /// covers the gap between the grant applying and its renewal time being recorded.
    proposed: HashMap<String, Duration>,
    /// Lease tokens this leader judged expired: never renewed again.
    revoked: HashSet<(String, u64)>,
    /// Processes that released their node lease.
    released: HashSet<ProcessId>,
    /// When each voter was first seen unreachable.
    down_since: HashMap<RaftNodeId, Instant>,
    /// Members asked to leave, and whether they allow the group to shrink.
    leaving: BTreeMap<RaftNodeId, bool>,
    /// Nodes that last failed to catch up as learners, and when.
    failed: HashMap<RaftNodeId, Instant>,
}

type Renewal = (Renew, oneshot::Sender<Response>);

pub(crate) struct Inner<T> {
    pub(crate) settings: ControlSettings,
    membership: Arc<Membership>,
    transport: T,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) process: ProcessId,
    data_addr: SocketAddr,
    /// This node's replica. Replaced when the control group starts again under a new
    /// cluster epoch: the replica restarts under a new Raft id.
    group: watch::Sender<Arc<Group<ControlState>>>,
    router: GroupRouter,
    /// After a forced recovery, on the survivor: no lease is granted before then, by the
    /// local clock, so every holder the lost leader knew of has seen its lease end.
    grant_hold: Mutex<Option<Duration>>,
    leader_hint: Mutex<Option<SocketAddr>>,
    leader: Mutex<LeaderState>,
    /// This node's own node lease.
    pub(crate) lease: watch::Sender<NodeLease>,
    renewals: mpsc::Sender<Renewal>,
    /// Leases this process holds, to end them on leave or shutdown.
    held: Mutex<Vec<Weak<LeaseShared>>>,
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
            .field("id", &self.inner.group().id())
            .field("process", &self.inner.process)
            .finish_non_exhaustive()
    }
}

/// Time left from `now` until `deadline`; zero once past it.
fn left_until(deadline: Duration, now: Duration) -> Duration {
    deadline.saturating_sub(now)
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
        clock: Arc<dyn Clock>,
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
            clock,
            process,
            group: watch::channel(Arc::new(group)).0,
            router: router.clone(),
            grant_hold: Mutex::new(None),
            leader_hint: hint,
            leader: Mutex::new(LeaderState::default()),
            lease: watch::channel(NodeLease::default()).0,
            renewals: renew_tx,
            held: Mutex::new(Vec::new()),
        });
        let incoming = match inner.transport.serve(CONTROL_SERVICE) {
            Ok(incoming) => incoming,
            Err(e) => {
                inner.group().shutdown().await;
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
                Ok(_) => break,
                // The election of the single voter is still under way.
                Err(GroupError::NotLeader { .. }) => {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                Err(e) => return Err(e.into()),
            }
        }
        // A new cluster speaks the newest version its first node does; nodes that don't
        // speak it can't join. A cluster upgraded node by node raises it later.
        if settings.proto.max > crate::INITIAL_PROTO {
            let raise = ControlEntry::SetProto {
                version: settings.proto.max,
            };
            group.write(raise.encode()).await?;
        }
        Ok(())
    }

    /// This node's Raft id in the control group.
    pub fn id(&self) -> RaftNodeId {
        self.inner.group().id()
    }

    /// This node's process id.
    pub fn process(&self) -> ProcessId {
        self.inner.process
    }

    /// The control group's membership and leadership, as this node last saw them.
    pub fn status(&self) -> GroupStatus {
        self.inner.group().status()
    }

    /// Read this replica's state. Only voters' replicas are kept up to date.
    pub fn read<R>(&self, f: impl FnOnce(&ControlState) -> R) -> R {
        self.inner.group().read(f)
    }

    /// Whether this node's node lease is valid now.
    pub fn node_lease_valid(&self) -> bool {
        self.inner.node_lease_valid()
    }

    /// The node lease's epoch while the lease is valid, else `None`. The epoch changes
    /// whenever the lease lapses, even if it is renewed later, so work started under one
    /// epoch can stop for good at a lapse.
    pub fn node_lease_epoch(&self) -> Option<u64> {
        let lease = *self.inner.lease.borrow();
        lease
            .until
            .is_some_and(|until| self.inner.clock.now() < until)
            .then_some(lease.epoch)
    }

    /// Take lease `name` for this process, waiting as long as another process holds it.
    ///
    /// The control leader grants it once it is free, or once its holder hasn't renewed it
    /// for a full TTL by the leader's clock. Every grant has a new token. If this process
    /// already holds `name`, that handle is lost at once and a new grant replaces it.
    pub async fn lead(&self, name: &str, ttl: Duration) -> Result<Lease<T>, ControlError> {
        let inner = &self.inner;
        if ttl <= inner.settings.lease_margin {
            return Err(ControlError::Config(format!(
                "a lease TTL of {ttl:?} leaves nothing after the {:?} margin",
                inner.settings.lease_margin
            )));
        }
        let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
        let request = Request::Lead {
            process: inner.process,
            name: name.to_owned(),
            ttl_ms,
        };
        loop {
            self.check_running()?;
            inner.clock.until_running().await;
            // No handle may believe in a token this request is about to replace.
            inner.end_lease(name);
            // A lease never outlives the node lease, so take one only while holding that.
            let node = *inner.lease.borrow();
            if !inner.node_lease_valid() {
                tokio::time::sleep(RETRY).await;
                continue;
            }
            let sent = inner.clock.now();
            match inner.request(&request).await {
                Ok(Response::Granted(token)) => {
                    let until = sent + ttl.saturating_sub(inner.settings.lease_margin);
                    if inner.lease.borrow().epoch != node.epoch || inner.clock.now() >= until {
                        // Too late to count on it; ask again for a new grant.
                        continue;
                    }
                    let shared = Arc::new(LeaseShared {
                        name: name.to_owned(),
                        token,
                        ttl,
                        node_epoch: node.epoch,
                        until: watch::channel(Some(until)).0,
                    });
                    let renew =
                        tokio::spawn(crate::lease::renew(inner.clone(), shared.clone(), sent))
                            .abort_handle();
                    let mut held = inner.held.lock().expect("held lock");
                    held.retain(|l| l.strong_count() > 0);
                    held.push(Arc::downgrade(&shared));
                    drop(held);
                    if self.stopped.load(Ordering::Acquire) {
                        shared.lose();
                    }
                    tracing::info!(lease = name, token, "lease granted");
                    return Ok(Lease {
                        shared,
                        inner: inner.clone(),
                        renew,
                    });
                }
                Ok(Response::Taken { retry_after_ms }) => {
                    let wait =
                        Duration::from_millis(retry_after_ms).clamp(LEAD_POLL_MIN, LEAD_POLL);
                    tokio::time::sleep(inner.clock.to_runtime(wait)).await;
                }
                Ok(Response::Rejected(reason)) => return Err(ControlError::Rejected(reason)),
                other => {
                    tracing::debug!(lease = name, ?other, "asking for a lease");
                    tokio::time::sleep(RETRY).await;
                }
            }
        }
    }

    /// The leases this process holds, by name and token, as this replica last saw them.
    /// Only voters' replicas are kept up to date.
    pub fn lease_record(&self, name: &str) -> Option<crate::LeaseRecord> {
        self.inner.group().read(|s| s.lease(name).cloned())
    }

    /// How long a node lease lasts after a renewal.
    pub fn node_lease_ttl(&self) -> Duration {
        self.inner.settings.node_lease_ttl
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

    /// The cluster's active wire protocol version, as this replica last saw it: 0 before
    /// it knows the cluster.
    pub fn active_proto(&self) -> u16 {
        self.inner.group().read(ControlState::active_proto)
    }

    /// The cluster epoch this replica belongs to: the top bits of its Raft id.
    pub fn cluster_epoch(&self) -> u64 {
        id_epoch(self.inner.group().id())
    }

    /// Start the control group again from this node's replica, after a majority of its
    /// voters was lost for good. An explicit operator call, on a surviving voter: entries
    /// the lost voters committed that this replica lacks are gone.
    ///
    /// Refused unless this node is a voter, the cluster speaks protocol 2, and the voters
    /// that may be alive (this one, and any not named in `assert_dead`) are fewer than a
    /// majority; and refused if gossip shows any process named in `assert_dead`. A voter
    /// whose process already exited counts as lost. Otherwise:
    ///
    /// - this replica stops, and its state, with every entry in its log applied, becomes
    ///   the state of a new one-voter group under the next cluster epoch, which this node
    ///   leads under that epoch's bootstrap id. Ids, lease tokens and every other id the
    ///   control group hands out carry the epoch in their top bits, so none is reused;
    /// - the processes named are evicted;
    /// - this node grants no lease for a node-lease TTL, by which time every holder the
    ///   lost leader knew of has seen its lease end; leases it knows of count as renewed
    ///   when it took over;
    /// - every other node sees the new epoch in gossip, takes a new id and joins the new
    ///   group, and repair adds voters back;
    /// - extensions reconcile: their state is made safe to go on from, and nodes report
    ///   what they hold.
    pub async fn force_recover(
        &self,
        assert_dead: &[ProcessId],
    ) -> Result<crate::RecoveryRecord, ControlError> {
        use quorumfs_raft::StateMachine;
        self.check_running()?;
        let refuse = |why: String| Err(ControlError::RecoveryRefused(why));
        let inner = &self.inner;
        let old = inner.group();
        let status = old.status();
        let me = old.id();
        if !status.voters.contains(&me) {
            return refuse("this node isn't a control voter".into());
        }
        let (voters, active) = old.read(|s| {
            let voters: Vec<(RaftNodeId, Option<ProcessId>)> = status
                .voters
                .iter()
                .map(|v| (*v, s.process_of(*v)))
                .collect();
            (voters, s.active_proto())
        });
        if active < PROTO_RECOVERY {
            return refuse(format!(
                "the cluster speaks protocol {active}; recovery needs {PROTO_RECOVERY}"
            ));
        }
        let visible: HashSet<ProcessId> = inner
            .membership
            .members()
            .into_iter()
            .map(|m| m.id.process())
            .collect();
        let mut lost = Vec::new();
        let mut maybe_alive = 1;
        for (voter, process) in &voters {
            if *voter == me {
                continue;
            }
            match process {
                Some(p) if assert_dead.contains(p) => {
                    if visible.contains(p) {
                        return refuse(format!("{p} is alive: gossip shows it"));
                    }
                    lost.push(*p);
                }
                // Its process exited: a restart took a new id.
                None => {}
                Some(_) => maybe_alive += 1,
            }
        }
        if maybe_alive * 2 > voters.len() {
            return refuse(format!(
                "{maybe_alive} of the {} voters may be alive: the group may still have a majority",
                voters.len()
            ));
        }

        // It stops applying first, so its state and log stay put.
        old.shutdown().await;
        let config = |ApplyError(e)| ControlError::Config(e);
        let mut state = old.read(ControlState::fresh);
        state
            .restore(&old.read(StateMachine::snapshot))
            .map_err(config)?;
        let mut index = old.applied_index().unwrap_or(0);
        for (i, command) in old.unapplied() {
            state.apply(i, &command).map_err(config)?;
            index = index.max(i);
        }
        index = index.max(status.last_log.unwrap_or(0));
        let epoch = state.recover(inner.process, &lost, index).map_err(config)?;
        let record = state
            .core()
            .recoveries
            .last()
            .cloned()
            .expect("just recorded");
        let snapshot = state.snapshot();
        let group = inner.new_replica(bootstrap_id(epoch)).await?;
        group.seed(inner.data_addr, index, snapshot).await?;
        *inner.grant_hold.lock().expect("grant hold lock") =
            Some(inner.clock.now() + inner.settings.node_lease_ttl);
        inner.swap_group(group).await;
        tracing::warn!(epoch, index, ?lost, "control group recovered");
        Ok(record)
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
            let status = inner.group().status();
            let member = status.voters.contains(&inner.group().id())
                || status.learners.contains(&inner.group().id());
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
        // Leases end before the node lease does, as their holder would see it.
        let leases = inner.end_leases();
        for (name, token) in leases {
            let release = Request::Release {
                process: inner.process,
                name,
                token,
            };
            if let Err(e) = inner.request(&release).await {
                tracing::debug!(error = %e, "releasing a lease");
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
        inner.lease.send_modify(|l| {
            l.until = None;
            l.epoch += 1;
        });
        self.shutdown().await;
        Ok(())
    }

    /// Stop this node's control duties and its replica.
    pub async fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        self.inner.end_leases();
        for task in self.tasks.lock().expect("tasks lock").drain(..) {
            task.abort();
        }
        self.inner.group().shutdown().await;
    }

    /// Stop at once, as a crash would: no hand-off, no goodbye.
    pub fn abort(&self) {
        self.stopped.store(true, Ordering::Release);
        self.inner.end_leases();
        for task in self.tasks.lock().expect("tasks lock").drain(..) {
            task.abort();
        }
        let inner = self.inner.clone();
        tokio::spawn(async move { inner.group().shutdown().await });
    }
}

impl<T: Transport> Inner<T> {
    /// The leader's state for the term this node leads now; a default one, with no `since`,
    /// while it doesn't lead.
    ///
    /// The state is keyed by replica and term, and rebuilt on the first read in a new one,
    /// rather than by a task that watches for leadership. A watcher can run late: a request
    /// served on a new leader before it ran would read no `since`, and judge every lease
    /// expired. And a watch shows only the latest value: losing and regaining leadership
    /// between two looks would keep renewal times from the earlier term, missing renewals
    /// made through the leader in between.
    fn leader_state(&self) -> MutexGuard<'_, LeaderState> {
        let group = self.group();
        let term = group.leader_term().map(|term| (group.id(), term));
        let mut state = self.leader.lock().expect("leader state lock");
        if state.term != term {
            *state = LeaderState {
                term,
                since: term.map(|_| self.clock.now()),
                ..LeaderState::default()
            };
            if let Some((id, term)) = term {
                tracing::info!(id, term, "became control leader");
            }
        }
        state
    }

    /// This node's current control replica.
    pub(crate) fn group(&self) -> Arc<Group<ControlState>> {
        self.group.borrow().clone()
    }

    /// Replace this node's replica with `group`, which runs under a new Raft id, and
    /// publish the new id.
    async fn swap_group(&self, group: Group<ControlState>) {
        let id = group.id();
        let old = self.group.send_replace(Arc::new(group));
        old.shutdown().await;
        if let Err(e) = self
            .membership
            .update_meta_with(move |m| m.raft_id = Some(id))
            .await
        {
            tracing::warn!(error = %e, "publishing the new Raft id");
        }
    }

    /// A new, empty replica of the control group under `id`.
    async fn new_replica(&self, id: RaftNodeId) -> Result<Group<ControlState>, ControlError> {
        let state = self.group().read(ControlState::fresh);
        Ok(Group::start(
            GroupId::Control,
            id,
            state,
            self.transport.clone(),
            &self.router,
            self.settings.group.clone(),
        )
        .await?)
    }

    /// Follow a forced recovery: once gossip shows a control member under a newer cluster
    /// epoch than this node's id, ask that group's leader for a new id and start a new
    /// replica under it. The old replica's group is gone.
    async fn follow_recovery(&self) -> Result<(), ControlError> {
        let mine = id_epoch(self.group().id());
        let newer: Vec<SocketAddr> = control_peers(&self.membership)
            .into_iter()
            .filter(|(id, _)| id_epoch(*id) > mine)
            .map(|(_, addr)| addr)
            .collect();
        if newer.is_empty() {
            return Ok(());
        }
        let body = Bytes::from(
            Request::AllocateId {
                process: self.process,
            }
            .encode(),
        );
        let mut queue: std::collections::VecDeque<SocketAddr> = newer.into();
        let mut tried = HashSet::new();
        while let Some(to) = queue.pop_front() {
            if !tried.insert(to) {
                continue;
            }
            let Ok(reply) = self
                .transport
                .request(to, CONTROL_SERVICE, body.clone(), self.settings.rpc_timeout)
                .await
            else {
                continue;
            };
            match postcard::from_bytes::<Response>(&reply) {
                Ok(Response::Id(id)) if id_epoch(id) > mine => {
                    tracing::warn!(id, "the control group was recovered: rejoining it");
                    let group = self.new_replica(id).await?;
                    self.swap_group(group).await;
                    *self.leader_hint.lock().expect("hint lock") = Some(to);
                    return Ok(());
                }
                Ok(Response::NotLeader {
                    leader: Some(leader),
                }) => queue.push_front(leader),
                Ok(Response::Rejected(reason)) => {
                    return Err(ControlError::Rejected(reason));
                }
                _ => {}
            }
        }
        Err(ControlError::Unavailable(
            "no leader of the recovered control group answered".into(),
        ))
    }

    /// On the leader: raise the active protocol version to the highest every member of
    /// the cluster speaks, if that is above it.
    async fn raise_proto(&self) -> Result<(), ControlError> {
        let active = self.group().read(ControlState::active_proto);
        if active == 0 {
            return Ok(());
        }
        let mut common = self.settings.proto;
        for member in self.membership.members() {
            let Some(meta) = member.meta else {
                // Not known well enough yet: wait for its metadata.
                return Ok(());
            };
            common.min = common.min.max(meta.proto.min);
            common.max = common.max.min(meta.proto.max);
        }
        if common.max > active && common.min <= common.max {
            tracing::info!(
                from = active,
                to = common.max,
                "raising the active protocol version"
            );
            self.write(&ControlEntry::SetProto {
                version: common.max,
            })
            .await?;
        }
        Ok(())
    }

    fn node_lease_valid(&self) -> bool {
        self.lease
            .borrow()
            .until
            .is_some_and(|until| self.clock.now() < until)
    }

    /// Mark every lease this process holds as lost; return their names and tokens.
    fn end_leases(&self) -> Vec<(String, u64)> {
        let held = std::mem::take(&mut *self.held.lock().expect("held lock"));
        held.iter()
            .filter_map(Weak::upgrade)
            .filter(|l| l.until.borrow().is_some())
            .map(|l| {
                l.lose();
                (l.name.clone(), l.token)
            })
            .collect()
    }

    /// End this process's handles on lease `name`.
    fn end_lease(&self, name: &str) {
        let mut held = self.held.lock().expect("held lock");
        held.retain(|l| match l.upgrade() {
            Some(l) if l.name == name => {
                l.lose();
                false
            }
            Some(_) => true,
            None => false,
        });
    }

    fn leader_addr(status: &GroupStatus) -> Option<SocketAddr> {
        status.leader.and_then(|l| status.addrs.get(&l).copied())
    }

    async fn write(&self, entry: &ControlEntry) -> Result<ControlReply, ControlError> {
        let (_, reply) = self.group().write(entry.encode()).await?;
        ControlReply::decode(&reply).map_err(|ApplyError(e)| ControlError::Config(e))
    }

    /// Ask the leader: this node itself if it leads, else over the transport.
    pub(crate) async fn request(&self, request: &Request) -> Result<Response, ControlError> {
        let status = self.group().status();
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
        state.since?;
        Some(
            self.node_lease_left(&state, process, self.clock.now())
                .is_zero(),
        )
    }

    /// On the leader: how long until `process`'s node lease expires by this leader's
    /// clock; zero once it has.
    fn node_lease_left(&self, state: &LeaderState, process: &ProcessId, now: Duration) -> Duration {
        let Some(since) = state.since else {
            return Duration::ZERO;
        };
        if state.released.contains(process) {
            return Duration::ZERO;
        }
        let last = state
            .renewed
            .get(process)
            .copied()
            .unwrap_or(since)
            .max(since);
        left_until(last + self.settings.node_lease_ttl, now)
    }

    /// On the leader: how long until lease `name`, held under `record`, expires by this
    /// leader's clock; zero once it has. It expires with its holder's node lease, too.
    fn lease_left(
        &self,
        state: &LeaderState,
        name: &str,
        record: &crate::LeaseRecord,
        now: Duration,
    ) -> Duration {
        let Some(since) = state.since else {
            return Duration::ZERO;
        };
        let last = state
            .lease_renewed
            .get(name)
            .filter(|(token, _)| *token == record.token)
            .map_or(since, |(_, at)| *at)
            .max(since)
            .max(state.proposed.get(name).copied().unwrap_or_default());
        let own = left_until(last + Duration::from_millis(record.ttl_ms), now);
        own.min(self.node_lease_left(state, &record.holder, now))
    }

    /// Confirm leadership in the next renewal batch, then record `renew`.
    async fn confirm(&self, renew: Renew) -> Response {
        let (tx, rx) = oneshot::channel();
        if self.renewals.send((renew, tx)).await.is_err() {
            return Response::Retry("shutting down".into());
        }
        rx.await.unwrap_or(Response::Retry("shutting down".into()))
    }

    /// Answer control RPCs.
    async fn serve(self: Arc<Self>, mut incoming: mpsc::Receiver<Incoming>) {
        while let Some(request) = incoming.recv().await {
            let inner = self.clone();
            tokio::spawn(async move {
                inner.clock.until_running().await;
                let response = match postcard::from_bytes::<Request>(&request.body) {
                    Ok(req) => inner.handle(req).await,
                    Err(_) => Response::Rejected("undecodable control request".into()),
                };
                request.respond(Bytes::from(response.encode()));
            });
        }
    }

    async fn handle(&self, request: Request) -> Response {
        let status = self.group().status();
        if !status.is_leader {
            return Response::NotLeader {
                leader: Self::leader_addr(&status),
            };
        }
        match request {
            Request::AllocateId { process } => {
                let active = self.group().read(ControlState::active_proto);
                let range = self
                    .membership
                    .members()
                    .into_iter()
                    .find(|m| m.id.process() == process)
                    .and_then(|m| m.meta)
                    .map(|meta| meta.proto);
                match range {
                    None => return Response::Retry("not known by gossip yet".into()),
                    Some(range) if active > 0 && !range.contains(active) => {
                        return Response::Rejected(format!(
                            "the cluster speaks protocol {active}; {process} speaks {}..={}",
                            range.min, range.max
                        ));
                    }
                    Some(_) => {}
                }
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
                let known = self.group().read(|s| s.raft_id(&process).is_some());
                if !known {
                    return Response::Rejected(format!("{process} has no Raft id"));
                }
                self.confirm(Renew::Node(process)).await
            }
            Request::Lead {
                process,
                name,
                ttl_ms,
            } => self.handle_lead(process, name, ttl_ms).await,
            Request::RenewNamed {
                process,
                name,
                token,
            } => {
                let current = self.group().read(|s| s.lease(&name).cloned());
                match current {
                    Some(r) if r.token == token && r.holder == process => {
                        self.confirm(Renew::Lease { name, token }).await
                    }
                    _ => Response::Rejected(format!("lease {name} was lost")),
                }
            }
            Request::Release {
                process: _,
                name,
                token,
            } => {
                let entry = ControlEntry::ReleaseLease {
                    name: name.clone(),
                    token,
                };
                match self.write(&entry).await {
                    Ok(ControlReply::Done | ControlReply::Rejected(_)) => {
                        // Only this token's renewal: a late release of an older token, such
                        // as a retry whose first reply was lost, must not erase the renewal
                        // of the grant that replaced it, or the leader would judge that grant
                        // expired while its holder still counts on it.
                        let mut state = self.leader_state();
                        if state
                            .lease_renewed
                            .get(&name)
                            .is_some_and(|(renewed, _)| *renewed == token)
                        {
                            state.lease_renewed.remove(&name);
                        }
                        Response::Released
                    }
                    Ok(other) => Response::Rejected(format!("unexpected reply {other:?}")),
                    Err(ControlError::Group(GroupError::NotLeader { addr, .. })) => {
                        Response::NotLeader { leader: addr }
                    }
                    Err(e) => Response::Retry(e.to_string()),
                }
            }
            Request::Leave { process, shrink } => {
                let Some(id) = self.group().read(|s| s.raft_id(&process)) else {
                    return Response::Left;
                };
                let mut state = self.leader_state();
                if !status.voters.contains(&id) && !status.learners.contains(&id) {
                    state.leaving.remove(&id);
                    return Response::Left;
                }
                // The last voter, allowed to shrink: the control group ends with it.
                if shrink && status.learners.is_empty() && status.voters == BTreeSet::from([id]) {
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

    /// Grant lease `name` to `process`, with a new token, if it is free, expired, or held
    /// by `process` itself.
    async fn handle_lead(&self, process: ProcessId, name: String, ttl_ms: u64) -> Response {
        let (known, record) = self
            .group()
            .read(|s| (s.raft_id(&process).is_some(), s.lease(&name).cloned()));
        if !known {
            return Response::Rejected(format!("{process} has no Raft id"));
        }
        let hold = *self.grant_hold.lock().expect("grant hold lock");
        if let Some(hold) = hold {
            let left = left_until(hold, self.clock.now());
            if !left.is_zero() {
                let ms = u64::try_from(left.as_micros().div_ceil(1000)).unwrap_or(u64::MAX);
                return Response::Taken { retry_after_ms: ms };
            }
        }
        let expected = {
            let mut state = self.leader_state();
            let now = self.clock.now();
            let expected = match record {
                None => None,
                Some(r) => {
                    // The holder asking again (a retry, or a new `lead` after losing it) has
                    // ended its handles on the old token, so it may be replaced at once.
                    if r.holder != process {
                        // Not the leader (or not yet): there's nothing to judge expiry by.
                        if state.since.is_none() {
                            return Response::Retry("not the control leader".into());
                        }
                        let left = self.lease_left(&state, &name, &r, now);
                        if !left.is_zero() {
                            // Rounded up: zero would mean "now", and it isn't free yet.
                            let ms = left.as_micros().div_ceil(1000);
                            let retry_after_ms = u64::try_from(ms).unwrap_or(u64::MAX);
                            return Response::Taken { retry_after_ms };
                        }
                    }
                    // From here on, no renewal of the old token is accepted: its holder's own
                    // view of the lease has ended, and must not be extended while the new grant
                    // commits.
                    state.revoked.insert((name.clone(), r.token));
                    Some(r.token)
                }
            };
            state.proposed.insert(name.clone(), now);
            expected
        };
        let entry = ControlEntry::GrantLease {
            name: name.clone(),
            holder: process,
            ttl_ms,
            expected,
        };
        match self.write(&entry).await {
            Ok(ControlReply::Lease(token)) => {
                let now = self.clock.now();
                self.leader_state().lease_renewed.insert(name, (token, now));
                Response::Granted(token)
            }
            Ok(ControlReply::Rejected(Rejection::LeaseChanged)) => {
                Response::Retry("the lease changed hands".into())
            }
            Ok(ControlReply::Rejected(r)) => Response::Rejected(r.to_string()),
            Ok(other) => Response::Rejected(format!("unexpected reply {other:?}")),
            Err(ControlError::Group(GroupError::NotLeader { addr, .. })) => {
                Response::NotLeader { leader: addr }
            }
            Err(e) => Response::Retry(e.to_string()),
        }
    }

    /// Confirm leadership once per batch of renewals, then acknowledge them.
    async fn confirm_renewals(self: Arc<Self>, mut renewals: mpsc::Receiver<Renewal>) {
        while let Some(first) = renewals.recv().await {
            self.clock.until_running().await;
            let mut batch = vec![first];
            while let Ok(next) = renewals.try_recv() {
                batch.push(next);
            }
            // Also applies everything committed before: a lease grant committed under an
            // earlier leader is visible below.
            let confirmed = self.group().ensure_leader().await;
            let now = self.clock.now();
            let mut state = self.leader_state();
            for (renew, reply) in batch {
                let response = match &confirmed {
                    Ok(()) => match renew {
                        Renew::Node(process) => {
                            state.renewed.insert(process, now);
                            state.released.remove(&process);
                            Response::Renewed
                        }
                        Renew::Lease { name, token } => {
                            let current = self.group().read(|s| s.lease(&name).map(|l| l.token));
                            if current == Some(token)
                                && !state.revoked.contains(&(name.clone(), token))
                            {
                                state.lease_renewed.insert(name, (token, now));
                                Response::Renewed
                            } else {
                                Response::Rejected(format!("lease {name} was lost"))
                            }
                        }
                    },
                    Err(GroupError::NotLeader { addr, .. }) => {
                        Response::NotLeader { leader: *addr }
                    }
                    Err(e) => Response::Retry(e.to_string()),
                };
                let _ = reply.send(response);
            }
        }
    }

    /// Build the leader's state as soon as this node becomes leader, and drop it as soon as
    /// it stops: [`leader_state`](Self::leader_state) would on its next read anyway, but
    /// the leader's node-lease and repair timers start earlier this way.
    async fn track_leadership(self: Arc<Self>) {
        let mut groups = self.group.subscribe();
        let mut status = groups.borrow_and_update().watch();
        loop {
            status.borrow_and_update();
            drop(self.leader_state());
            tokio::select! {
                changed = status.changed() => {
                    if changed.is_err() {
                        // This replica stopped: wait for the next one, if any.
                        if groups.changed().await.is_err() {
                            return;
                        }
                        status = groups.borrow_and_update().watch();
                    }
                }
                changed = groups.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    status = groups.borrow_and_update().watch();
                }
            }
        }
    }

    /// Keep this node's node lease renewed.
    async fn renew_loop(self: Arc<Self>) {
        let ttl = self.settings.node_lease_ttl;
        let held_for = ttl.saturating_sub(self.settings.lease_margin);
        let request = Request::RenewLease {
            process: self.process,
        };
        let renewed = metrics::counter!(
            "quorumfs_lease_renewals_total", "lease" => "node", "result" => "ok"
        );
        let failed = metrics::counter!(
            "quorumfs_lease_renewals_total", "lease" => "node", "result" => "failed"
        );
        loop {
            self.clock.until_running().await;
            let sent = self.clock.now();
            match self.request(&request).await {
                Ok(Response::Renewed) => {
                    renewed.increment(1);
                    self.lease.send_modify(|lease| {
                        // A renewal sent after the lease ran out starts a new epoch: leases
                        // taken under the old one stay lost.
                        if lease.until.is_some_and(|until| sent >= until) {
                            lease.epoch += 1;
                        }
                        lease.until = Some(
                            lease
                                .until
                                .map_or(sent + held_for, |u| u.max(sent + held_for)),
                        );
                    });
                    let wait = (sent + ttl / 3).saturating_sub(self.clock.now());
                    tokio::time::sleep(self.clock.to_runtime(wait)).await;
                }
                other => {
                    failed.increment(1);
                    tracing::debug!(?other, "node lease renewal failed");
                    tokio::time::sleep(RETRY).await;
                }
            }
        }
    }

    async fn reconcile_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.settings.reconcile_every).await;
            if let Err(e) = self.follow_recovery().await {
                tracing::debug!(error = %e, "following a control recovery");
            }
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
        let status = self.group().status();
        if !status.is_leader {
            return Ok(());
        }
        let me = self.group().id();
        if let Err(e) = self.raise_proto().await {
            tracing::debug!(error = %e, "raising the protocol version");
        }
        // Ids from an earlier epoch belong to processes that haven't rejoined since a
        // forced recovery: their replicas can't join this group.
        let epoch = id_epoch(me);
        let processes: BTreeMap<RaftNodeId, ProcessId> = self.group().read(|s| {
            s.core()
                .ids
                .iter()
                .filter(|(_, id)| id_epoch(**id) == epoch)
                .map(|(p, id)| (*id, *p))
                .collect()
        });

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
            self.group()
                .remove_learners(status.learners.clone())
                .await?;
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
                self.group().transfer_leader(to).await?;
                return Ok(());
            }
            if let Some(new) = pick(&staying) {
                tracing::info!(out, new, "replacing a control voter");
                self.promote(new, &live, staying).await?;
            } else if may_shrink && !staying.is_empty() {
                tracing::info!(out, "removing a control voter with no replacement");
                self.group().change_voters(staying).await?;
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
        let added = tokio::time::timeout(CATCH_UP_TIMEOUT, self.group().add_learner(new, addr))
            .await
            .map_err(|_| ControlError::Unavailable(format!("learner {new} didn't catch up")))
            .and_then(|added| added.map_err(ControlError::from));
        if let Err(e) = added {
            // Try another node next round; the next round also drops this learner.
            self.leader_state().failed.insert(new, Instant::now());
            return Err(e);
        }
        staying.insert(new);
        self.group().change_voters(staying).await?;
        Ok(())
    }
}
