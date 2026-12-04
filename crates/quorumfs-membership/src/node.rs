use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::poll_fn;
use std::hash::BuildHasher;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use foca::{AccumulatingRuntime, Foca, OwnedNotification, PostcardCodec, Timer};
use quorumfs_transport::{Clock, DatagramSocket};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::AbortHandle;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::time::DelayQueue;

use crate::meta::{MetaBroadcast, MetaHandler, MetaTable};
use crate::wire::{Envelope, Kind, MIN_KEY_BYTES, Opener, Reject, Sealer, SeenQuery, SeenReply};
use crate::{Discovery, MAX_META_BYTES, Member, MembershipEvent, NodeId, NodeMeta, Profile};

/// At most one `ProfileReject` per peer address in this long.
const PROFILE_REJECT_EVERY: Duration = Duration::from_secs(1);

/// How many events a slow subscriber may fall behind before it misses some.
const EVENT_BUFFER: usize = 1024;
/// How many peers each metadata push reaches.
const META_PUSH_FANOUT: usize = 3;

/// Settings for one node's membership.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct MembershipConfig {
    /// Separates clusters that share a network. Gossip from another cluster is dropped.
    pub cluster_id: String,
    /// Shared HMAC key for gossip, at least 16 bytes.
    pub gossip_key: Vec<u8>,
    /// This node's gossip address as peers reach it: its identity's address.
    pub advertise: SocketAddr,
    /// Where to find seeds.
    pub discovery: Discovery,
    /// This node's metadata. Its profile is the node's profile.
    pub meta: NodeMeta,
    /// How often to announce to seeds until joined.
    pub join_retry: Duration,
    /// How often to announce to seeds once joined, to heal partitions.
    pub announce_interval: Duration,
    /// How long to wait for seeds to report the highest incarnation they have seen.
    pub seen_query_timeout: Duration,
    /// How often to ask live peers for metadata we don't have yet, and to push this node's
    /// metadata to a few peers in turn. Gossip broadcasts of metadata are best-effort; the
    /// push makes every live peer see the latest version within `⌈n / 3⌉` intervals.
    pub meta_pull_interval: Duration,
    /// Foca's settings for a given cluster size; re-applied as the cluster grows or shrinks.
    pub foca_config: fn(NonZeroU32) -> foca::Config,
    /// Seed for Foca's random choices and for nonces. Random by default; tests pin it.
    pub rng_seed: u64,
}

impl MembershipConfig {
    /// Settings with the default timings.
    pub fn new(
        cluster_id: impl Into<String>,
        gossip_key: impl Into<Vec<u8>>,
        advertise: SocketAddr,
        meta: NodeMeta,
    ) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            gossip_key: gossip_key.into(),
            advertise,
            discovery: Discovery::None,
            meta,
            join_retry: Duration::from_secs(1),
            announce_interval: Duration::from_secs(30),
            seen_query_timeout: Duration::from_secs(1),
            meta_pull_interval: Duration::from_secs(1),
            foca_config: foca::Config::new_lan,
            rng_seed: std::collections::hash_map::RandomState::new()
                .hash_one((advertise, std::time::SystemTime::now())),
        }
    }

    fn validate(&self) -> Result<(), MembershipError> {
        if self.gossip_key.len() < MIN_KEY_BYTES {
            return Err(MembershipError::Config(format!(
                "the gossip key must be at least {MIN_KEY_BYTES} bytes"
            )));
        }
        if self.advertise.ip().is_unspecified() || self.advertise.port() == 0 {
            return Err(MembershipError::Config(format!(
                "advertised gossip address {} is not reachable by peers",
                self.advertise
            )));
        }
        if self.cluster_id.is_empty() {
            return Err(MembershipError::Config("the cluster id is empty".into()));
        }
        Ok(())
    }
}

/// Why a membership call failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MembershipError {
    /// The configuration is invalid.
    #[error("invalid membership config: {0}")]
    Config(String),
    /// The node metadata doesn't fit in a gossip datagram.
    #[error("node metadata is {0} bytes; the limit is {MAX_META_BYTES}")]
    MetaTooLarge(usize),
    /// The peers belong to a cluster with another profile. `theirs` is `None` if their
    /// profile names an extension this version doesn't know.
    #[error("the cluster runs profile {}, this node runs {ours}", theirs.map_or("unknown".to_owned(), |p| p.to_string()))]
    ProfileMismatch {
        /// This node's profile.
        ours: Profile,
        /// The cluster's profile.
        theirs: Option<Profile>,
    },
    /// The membership task has stopped, after `leave()` or `abort()`.
    #[error("membership has shut down")]
    Shutdown,
    /// A socket error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Starting,
    Joined,
    /// Not joined, and a peer refused this node's profile.
    Mismatch(Option<Profile>),
    Stopped,
}

type MetaEdit = Box<dyn FnOnce(&mut NodeMeta) + Send>;

enum Command {
    UpdateMeta(MetaEdit, oneshot::Sender<Result<(), MembershipError>>),
    Leave(oneshot::Sender<()>),
}

struct View {
    local: NodeId,
    /// Live peers, by address.
    members: BTreeMap<SocketAddr, NodeId>,
}

struct Shared {
    view: Mutex<View>,
    /// This node's own metadata, as last published.
    local_meta: Mutex<NodeMeta>,
    meta: Arc<Mutex<MetaTable>>,
    events: broadcast::Sender<MembershipEvent>,
    phase: watch::Sender<Phase>,
}

impl Shared {
    fn view(&self) -> MutexGuard<'_, View> {
        self.view.lock().expect("view lock")
    }

    fn emit(&self, event: MembershipEvent) {
        tracing::debug!(?event, "membership event");
        // No subscribers is fine.
        let _ = self.events.send(event);
    }
}

/// A running membership: Foca, its socket, timers and gossip authentication, in one task.
///
/// The handle talks to the task over channels, so it can be used from any runtime.
/// Dropping it stops the task without leaving, as a crash would.
pub struct Membership {
    commands: mpsc::Sender<Command>,
    shared: Arc<Shared>,
    profile: Profile,
    task: AbortHandle,
}

impl Drop for Membership {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl std::fmt::Debug for Membership {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Membership")
            .field("local", &self.local_id())
            .finish_non_exhaustive()
    }
}

impl Membership {
    /// Choose this process's incarnation, then start gossiping on `socket`.
    ///
    /// Before announcing, the node asks every seed for the highest incarnation it has seen
    /// at this address, and picks `max(wall-clock ms, seen + 1)`. The task is spawned on
    /// the current tokio runtime.
    pub async fn start<S: DatagramSocket>(
        socket: S,
        clock: Arc<dyn Clock>,
        config: MembershipConfig,
    ) -> Result<Self, MembershipError> {
        config.validate()?;
        let mut local_rng = StdRng::seed_from_u64(config.rng_seed ^ 0x9e37_79b9_7f4a_7c15);
        let envelope = Envelope::new(&config.gossip_key, &config.cluster_id, config.meta.profile);
        let mut sealer = Sealer::new(envelope.clone(), config.advertise, local_rng.random());
        let mut opener = Opener::new(envelope);

        let seeds: Vec<SocketAddr> = config
            .discovery
            .resolve(config.advertise.port())
            .await
            .into_iter()
            .filter(|s| *s != config.advertise)
            .collect();
        let seen = query_seen(
            &socket,
            &mut sealer,
            &mut opener,
            clock.as_ref(),
            &seeds,
            config.advertise,
            local_rng.random(),
            config.seen_query_timeout,
        )
        .await;
        let incarnation = clock.wall_ms().max(seen.map_or(0, |s| s.saturating_add(1)));
        let local = NodeId::new(config.advertise, incarnation);
        tracing::info!(node = %local, ?seen, "starting membership");

        let meta_table = Arc::new(Mutex::new(MetaTable::default()));
        let foca = Foca::with_custom_broadcast(
            local.clone(),
            (config.foca_config)(NonZeroU32::MIN),
            StdRng::seed_from_u64(config.rng_seed),
            PostcardCodec,
            MetaHandler {
                table: meta_table.clone(),
            },
        );
        let (phase, _) = watch::channel(Phase::Starting);
        let shared = Arc::new(Shared {
            view: Mutex::new(View {
                local: local.clone(),
                members: BTreeMap::new(),
            }),
            local_meta: Mutex::new(config.meta.clone()),
            meta: meta_table,
            events: broadcast::channel(EVENT_BUFFER).0,
            phase,
        });
        let (commands, command_rx) = mpsc::channel(16);
        let profile = config.meta.profile;
        let mut node = Node {
            socket,
            clock,
            foca,
            runtime: AccumulatingRuntime::new(),
            timers: DelayQueue::new(),
            sealer,
            opener,
            shared: shared.clone(),
            commands: command_rx,
            seen: HashMap::from([(local.addr, local.incarnation)]),
            meta: config.meta.clone(),
            meta_version: 1,
            cluster_size: 1,
            joined: false,
            rejected: HashMap::new(),
            push_cursor: 0,
            config,
        };
        node.broadcast_meta()?;
        let task = tokio::spawn(node.run()).abort_handle();
        Ok(Self {
            commands,
            shared,
            profile,
            task,
        })
    }

    /// This node's current identity. It changes when the node renews after being declared
    /// down.
    pub fn local_id(&self) -> NodeId {
        self.shared.view().local.clone()
    }

    /// The live peers this node knows of, with their metadata once received. Excludes this
    /// node.
    pub fn members(&self) -> Vec<Member> {
        let view = self.shared.view();
        let meta = self.shared.meta.lock().expect("meta table lock");
        view.members
            .values()
            .map(|id| Member {
                id: id.clone(),
                meta: meta.get(id).cloned(),
            })
            .collect()
    }

    /// Subscribe to membership events from now on.
    pub fn subscribe(&self) -> broadcast::Receiver<MembershipEvent> {
        self.shared.events.subscribe()
    }

    /// Whether this node has joined: some peer knows it.
    pub fn is_joined(&self) -> bool {
        *self.shared.phase.borrow() == Phase::Joined
    }

    /// Wait until this node has joined. Fails if the task stops first, or if a peer
    /// refuses this node's profile first.
    pub async fn joined(&self) -> Result<(), MembershipError> {
        let mut phase = self.shared.phase.subscribe();
        match phase.wait_for(|p| *p != Phase::Starting).await.as_deref() {
            Ok(Phase::Joined) => Ok(()),
            Ok(Phase::Mismatch(theirs)) => Err(MembershipError::ProfileMismatch {
                ours: self.profile,
                theirs: *theirs,
            }),
            _ => Err(MembershipError::Shutdown),
        }
    }

    /// Publish new metadata for this node.
    pub async fn update_meta(&self, meta: NodeMeta) -> Result<(), MembershipError> {
        self.update_meta_with(move |m| *m = meta).await
    }

    /// Change this node's metadata in place and publish it. Edits from different callers
    /// apply one after another, so none overwrites another's fields.
    pub async fn update_meta_with(
        &self,
        edit: impl FnOnce(&mut NodeMeta) + Send + 'static,
    ) -> Result<(), MembershipError> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::UpdateMeta(Box::new(edit), tx))
            .await
            .map_err(|_| MembershipError::Shutdown)?;
        rx.await.map_err(|_| MembershipError::Shutdown)?
    }

    /// This node's own metadata, as last published.
    pub fn local_meta(&self) -> NodeMeta {
        self.shared
            .local_meta
            .lock()
            .expect("local meta lock")
            .clone()
    }

    /// Tell a few peers this node is leaving, then stop.
    pub async fn leave(&self) -> Result<(), MembershipError> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(Command::Leave(tx))
            .await
            .map_err(|_| MembershipError::Shutdown)?;
        rx.await.map_err(|_| MembershipError::Shutdown)
    }

    /// Stop at once, without telling anyone: what a crash looks like to peers.
    pub fn abort(&self) {
        self.task.abort();
        self.shared.phase.send_replace(Phase::Stopped);
    }
}

/// Ask each seed for the highest incarnation it has recorded for `about`. Waits until every
/// seed answered or `timeout` passed, resending to the silent ones.
#[allow(clippy::too_many_arguments)]
async fn query_seen<S: DatagramSocket>(
    socket: &S,
    sealer: &mut Sealer,
    opener: &mut Opener,
    clock: &dyn Clock,
    seeds: &[SocketAddr],
    about: SocketAddr,
    nonce: u64,
    timeout: Duration,
) -> Option<u64> {
    if seeds.is_empty() {
        return None;
    }
    let query = postcard::to_stdvec(&SeenQuery { addr: about, nonce }).expect("query encodes");
    let deadline = Instant::now() + clock.to_runtime(timeout);
    let resend = clock.to_runtime(timeout / 4);
    let mut answered = HashSet::new();
    let mut best = None;
    let mut next_send = Instant::now();
    while seeds.iter().any(|s| !answered.contains(s)) {
        if Instant::now() >= next_send {
            for seed in seeds.iter().filter(|s| !answered.contains(*s)) {
                let datagram = sealer.seal(Kind::SeenQuery, &query, clock.wall_ms());
                let _ = socket.send_to(*seed, datagram).await;
            }
            next_send = Instant::now() + resend;
        }
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => break,
            _ = tokio::time::sleep_until(next_send) => {}
            received = socket.recv_from() => {
                let Ok((from, data)) = received else { continue };
                let Ok(opened) = opener.open(&data, clock.wall_ms()) else { continue };
                if opened.kind != Kind::SeenReply {
                    continue;
                }
                let Ok(reply) = postcard::from_bytes::<SeenReply>(&opened.payload) else {
                    continue;
                };
                if reply.nonce == nonce {
                    answered.insert(from);
                    answered.insert(opened.sender);
                    best = best.max(reply.incarnation);
                }
            }
        }
    }
    best
}

struct Node<S> {
    socket: S,
    clock: Arc<dyn Clock>,
    config: MembershipConfig,
    foca: Foca<NodeId, PostcardCodec, StdRng, MetaHandler>,
    runtime: AccumulatingRuntime<NodeId>,
    timers: DelayQueue<Timer<NodeId>>,
    sealer: Sealer,
    opener: Opener,
    shared: Arc<Shared>,
    commands: mpsc::Receiver<Command>,
    /// Highest incarnation seen per address, for restarting nodes' seen queries.
    seen: HashMap<SocketAddr, u64>,
    meta: NodeMeta,
    meta_version: u64,
    cluster_size: u32,
    joined: bool,
    /// When each peer was last sent a `ProfileReject`.
    rejected: HashMap<SocketAddr, Instant>,
    /// Where the next metadata push starts, in address order.
    push_cursor: usize,
}

impl<S: DatagramSocket> Node<S> {
    async fn run(mut self) {
        let mut next_announce = Instant::now();
        let mut meta_pull =
            tokio::time::interval(self.clock.to_runtime(self.config.meta_pull_interval));
        meta_pull.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            self.clock.until_running().await;
            tokio::select! {
                received = self.socket.recv_from() => {
                    self.clock.until_running().await;
                    match received {
                        Ok((from, data)) => self.on_datagram(from, data).await,
                        Err(e) => tracing::warn!(error = %e, "gossip socket receive failed"),
                    }
                }
                Some(expired) = poll_fn(|cx| self.timers.poll_expired(cx)), if !self.timers.is_empty() => {
                    self.clock.until_running().await;
                    if let Err(e) = self.foca.handle_timer(expired.into_inner(), &mut self.runtime) {
                        tracing::debug!(error = %e, "foca timer");
                    }
                }
                command = self.commands.recv() => match command {
                    Some(Command::UpdateMeta(edit, reply)) => {
                        let mut meta = self.meta.clone();
                        edit(&mut meta);
                        let _ = reply.send(self.update_meta(meta));
                    }
                    Some(Command::Leave(reply)) => {
                        if let Err(e) = self.foca.leave_cluster(&mut self.runtime) {
                            tracing::warn!(error = %e, "leaving the cluster");
                        }
                        self.flush().await;
                        self.shared.phase.send_replace(Phase::Stopped);
                        let _ = reply.send(());
                        return;
                    }
                    None => {
                        self.shared.phase.send_replace(Phase::Stopped);
                        return;
                    }
                },
                _ = tokio::time::sleep_until(next_announce) => {
                    self.announce_to_seeds().await;
                    let every = if self.joined {
                        self.config.announce_interval
                    } else {
                        self.config.join_retry
                    };
                    next_announce = Instant::now() + self.clock.to_runtime(every);
                }
                _ = meta_pull.tick() => {
                    self.pull_missing_meta().await;
                    self.push_meta().await;
                }
            }
            self.flush().await;
        }
    }

    async fn send(&mut self, to: SocketAddr, kind: Kind, payload: &[u8]) {
        let datagram = self.sealer.seal(kind, payload, self.clock.wall_ms());
        if let Err(e) = self.socket.send_to(to, datagram).await {
            tracing::debug!(%to, error = %e, "gossip send failed");
        }
    }

    async fn on_datagram(&mut self, from: SocketAddr, data: bytes::Bytes) {
        let opened = match self.opener.open(&data, self.clock.wall_ms()) {
            Ok(opened) => opened,
            Err(Reject::OtherProfile) => {
                self.reject_profile(from).await;
                return;
            }
            Err(reason) => {
                tracing::debug!(%from, ?reason, "dropped gossip datagram");
                return;
            }
        };
        match opened.kind {
            Kind::Foca => {
                if let Err(e) = self.foca.handle_data(&opened.payload, &mut self.runtime) {
                    tracing::debug!(%from, error = %e, "foca rejected a message");
                }
            }
            Kind::SeenQuery => {
                let Ok(query) = postcard::from_bytes::<SeenQuery>(&opened.payload) else {
                    return;
                };
                let reply = SeenReply {
                    nonce: query.nonce,
                    incarnation: self.seen.get(&query.addr).copied(),
                };
                let reply = postcard::to_stdvec(&reply).expect("reply encodes");
                self.send(from, Kind::SeenReply, &reply).await;
            }
            // Only awaited while starting.
            Kind::SeenReply => {}
            Kind::MetaRequest => {
                let own = self.own_meta().encode();
                self.send(from, Kind::MetaReply, &own).await;
            }
            Kind::MetaReply => {
                if let Some(b) = MetaBroadcast::decode(&opened.payload) {
                    self.shared.meta.lock().expect("meta table lock").offer(b);
                }
            }
            Kind::ProfileReject => {
                let theirs = Profile::from_bits(opened.profile);
                tracing::warn!(%from, ?theirs, "a peer refused this node's profile");
                // Once joined, this node's cluster is settled: a stray peer can't undo it.
                if !self.joined {
                    self.shared.phase.send_replace(Phase::Mismatch(theirs));
                }
            }
        }
    }

    /// Tell a peer of another profile that this node won't talk to it, at most once per
    /// [`PROFILE_REJECT_EVERY`].
    async fn reject_profile(&mut self, to: SocketAddr) {
        let now = Instant::now();
        if self
            .rejected
            .get(&to)
            .is_some_and(|at| now.duration_since(*at) < PROFILE_REJECT_EVERY)
        {
            return;
        }
        if self.rejected.len() >= 1024 {
            self.rejected
                .retain(|_, at| now.duration_since(*at) < PROFILE_REJECT_EVERY);
        }
        self.rejected.insert(to, now);
        tracing::debug!(%to, "refusing gossip from another profile");
        self.send(to, Kind::ProfileReject, &[]).await;
    }

    /// Send what Foca produced, schedule its timers and handle its notifications, until
    /// nothing is left.
    async fn flush(&mut self) {
        loop {
            while let Some((to, data)) = self.runtime.to_send() {
                self.send(to.addr, Kind::Foca, &data).await;
            }
            while let Some((after, timer)) = self.runtime.to_schedule() {
                self.timers.insert(timer, self.clock.to_runtime(after));
            }
            while let Some(notification) = self.runtime.to_notify() {
                self.on_notification(notification);
            }
            if self.runtime.backlog() == 0 {
                break;
            }
        }
        let changes = self
            .shared
            .meta
            .lock()
            .expect("meta table lock")
            .take_changes();
        for (id, meta) in changes {
            if id.addr != self.config.advertise {
                self.shared.emit(MembershipEvent::MetaUpdated(id, meta));
            }
        }
    }

    fn on_notification(&mut self, notification: OwnedNotification<NodeId>) {
        match notification {
            OwnedNotification::MemberUp(id) => {
                self.record_seen(&id);
                self.shared.view().members.insert(id.addr, id.clone());
                self.shared.emit(MembershipEvent::NodeUp(id));
                self.resize();
            }
            OwnedNotification::MemberDown(id) => {
                {
                    let mut view = self.shared.view();
                    if view.members.get(&id.addr) == Some(&id) {
                        view.members.remove(&id.addr);
                    }
                }
                self.shared.emit(MembershipEvent::NodeDown(id));
                self.resize();
            }
            OwnedNotification::Rename(old, new) => {
                self.record_seen(&new);
                {
                    let mut view = self.shared.view();
                    if view.members.get(&old.addr) == Some(&old) {
                        view.members.insert(new.addr, new.clone());
                    }
                }
                self.shared.emit(if old.incarnation == new.incarnation {
                    MembershipEvent::NodeRenewed { old, new }
                } else {
                    MembershipEvent::NodeRestarted { old, new }
                });
            }
            OwnedNotification::Active => {
                if !self.joined {
                    self.joined = true;
                    // Joined after all, perhaps after a stray peer's refusal.
                    self.shared.phase.send_replace(Phase::Joined);
                    let local = self.shared.view().local.clone();
                    self.shared.emit(MembershipEvent::Joined(local));
                }
            }
            OwnedNotification::Idle => self.shared.emit(MembershipEvent::Isolated),
            OwnedNotification::Rejoin(new) => self.adopt_identity(new),
            OwnedNotification::Defunct => {
                // Can't happen while renew() returns Some; recover by renewing by hand.
                tracing::error!(node = %self.foca.identity(), "declared down with no renewal");
                if let Some(renewed) = foca::Identity::renew(self.foca.identity()) {
                    match self
                        .foca
                        .change_identity(renewed.clone(), &mut self.runtime)
                    {
                        Ok(()) => self.adopt_identity(renewed),
                        Err(e) => tracing::error!(error = %e, "renewing identity"),
                    }
                }
            }
        }
    }

    /// Switch to a renewed identity and republish metadata under it.
    fn adopt_identity(&mut self, new: NodeId) {
        let old = std::mem::replace(&mut self.shared.view().local, new.clone());
        self.record_seen(&new);
        self.shared.emit(MembershipEvent::Rejoined { old, new });
        self.meta_version += 1;
        if let Err(e) = self.broadcast_meta() {
            tracing::warn!(error = %e, "republishing metadata");
        }
    }

    fn record_seen(&mut self, id: &NodeId) {
        let seen = self.seen.entry(id.addr).or_insert(id.incarnation);
        *seen = (*seen).max(id.incarnation);
    }

    /// Re-apply Foca's settings when the cluster size changes.
    fn resize(&mut self) {
        let size = u32::try_from(self.shared.view().members.len() + 1).unwrap_or(u32::MAX);
        if size != self.cluster_size {
            self.cluster_size = size;
            let size = NonZeroU32::new(size).unwrap_or(NonZeroU32::MIN);
            if let Err(e) = self.foca.set_config((self.config.foca_config)(size)) {
                tracing::warn!(error = %e, "resizing foca config");
            }
        }
    }

    fn own_meta(&self) -> MetaBroadcast {
        MetaBroadcast {
            node: self.foca.identity().clone(),
            version: self.meta_version,
            meta: self.meta.clone(),
        }
    }

    fn broadcast_meta(&mut self) -> Result<(), MembershipError> {
        let encoded = self.own_meta().encode();
        if encoded.len() > MAX_META_BYTES {
            return Err(MembershipError::MetaTooLarge(encoded.len()));
        }
        self.foca
            .add_broadcast(&encoded)
            .map_err(|e| MembershipError::Config(e.to_string()))?;
        Ok(())
    }

    fn update_meta(&mut self, meta: NodeMeta) -> Result<(), MembershipError> {
        if meta.profile != self.meta.profile {
            return Err(MembershipError::Config(
                "a node's profile can't change".into(),
            ));
        }
        let previous = std::mem::replace(&mut self.meta, meta);
        self.meta_version += 1;
        self.broadcast_meta().inspect_err(|_| {
            self.meta = previous;
            self.meta_version -= 1;
        })?;
        *self.shared.local_meta.lock().expect("local meta lock") = self.meta.clone();
        Ok(())
    }

    async fn announce_to_seeds(&mut self) {
        let seeds = self
            .config
            .discovery
            .resolve(self.config.advertise.port())
            .await;
        for seed in seeds {
            if seed != self.config.advertise
                && let Err(e) = self
                    .foca
                    .announce(NodeId::placeholder(seed), &mut self.runtime)
            {
                tracing::debug!(%seed, error = %e, "announce");
            }
        }
    }

    /// Send this node's metadata to the next few members, round-robin.
    async fn push_meta(&mut self) {
        let mut peers: Vec<SocketAddr> = {
            let view = self.shared.view();
            view.members.values().map(|id| id.addr).collect()
        };
        if peers.is_empty() {
            return;
        }
        peers.sort();
        let own = self.own_meta().encode();
        let start = self.push_cursor % peers.len();
        let count = META_PUSH_FANOUT.min(peers.len());
        self.push_cursor = start + count;
        for i in 0..count {
            let to = peers[(start + i) % peers.len()];
            self.send(to, Kind::MetaReply, &own).await;
        }
    }

    async fn pull_missing_meta(&mut self) {
        let missing: Vec<SocketAddr> = {
            let view = self.shared.view();
            let meta = self.shared.meta.lock().expect("meta table lock");
            view.members
                .values()
                .filter(|id| meta.get(id).is_none())
                .map(|id| id.addr)
                .collect()
        };
        for addr in missing {
            self.send(addr, Kind::MetaRequest, &[]).await;
        }
    }
}
