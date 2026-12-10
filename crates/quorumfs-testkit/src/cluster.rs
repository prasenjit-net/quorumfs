use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use quorumfs_cache::{CacheNode, CacheNodeSettings, CacheState};
use quorumfs_control::{Control, ControlError, ControlExtension, ControlSettings};
use quorumfs_membership::{
    Discovery, Extension, Membership, MembershipConfig, MembershipEvent, NodeId, NodeMeta, Profile,
    ProtoRange,
};
use quorumfs_notify::{NotifyNode, NotifySettings};
use quorumfs_raft::GroupRouter;
use quorumfs_store::{NamespaceKind, StoreNode, StoreNodeSettings, StoreState};
use quorumfs_transport::Handshake;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::AbortHandle;

use crate::{Faults, History, SimClock, SimNetwork, SimTransport};

/// The gossip key every simulated node shares.
pub const SIM_GOSSIP_KEY: &[u8] = b"quorumfs-testkit-gossip-key-0001";
/// The gossip port of every simulated node; node `i` lives at `10.0.0.{i + 1}`.
pub const GOSSIP_PORT: u16 = 7946;
/// The data (QUIC) port of every simulated node.
pub const DATA_PORT: u16 = 7947;

/// How to build a [`SimCluster`].
#[derive(Clone, Debug)]
pub struct ClusterOptions {
    /// Number of nodes.
    pub nodes: usize,
    /// Seeds the network's faults and every node's random choices, through
    /// [`seed`](crate::seed).
    pub seed: u64,
    /// Network faults from the start.
    pub faults: Faults,
    /// Every node's profile.
    pub profile: Profile,
    /// The cluster id.
    pub cluster_id: String,
    /// Run the control group on every node with these settings. The cluster id comes from
    /// [`cluster_id`](Self::cluster_id), and node [`bootstrap`](Self::bootstrap) bootstraps.
    pub control: Option<ControlSettings>,
    /// The node that bootstraps the control group.
    pub bootstrap: usize,
    /// Run the cache on every node with these settings; needs `control` and a profile
    /// with the cache.
    pub cache: Option<CacheNodeSettings>,
    /// Run the store on every node with these settings; needs `control` and a profile
    /// with `kv` or `volumes`.
    pub store: Option<StoreNodeSettings>,
    /// The wire protocol versions each node speaks, by index, standing in for builds of
    /// other versions; [`ProtoRange::CURRENT`] for the others. Change it between restarts
    /// with [`SimCluster::set_proto`].
    pub protos: BTreeMap<usize, ProtoRange>,
    /// Run notifications on every node with these settings, except those in
    /// [`notifications_off`](Self::notifications_off). Needs no control group.
    pub notifications: Option<NotifySettings>,
    /// Nodes that run without notifications, in a cluster where the others run them.
    pub notifications_off: BTreeSet<usize>,
}

impl Default for ClusterOptions {
    fn default() -> Self {
        Self {
            nodes: 5,
            seed: 1,
            faults: Faults::default(),
            profile: Profile::CORE,
            cluster_id: "sim".into(),
            control: None,
            bootstrap: 0,
            cache: None,
            store: None,
            protos: BTreeMap::new(),
            notifications: None,
            notifications_off: BTreeSet::new(),
        }
    }
}

/// One simulated host and the process running on it, if any.
pub struct SimNode {
    /// Position in the cluster.
    pub index: usize,
    /// Gossip address.
    pub gossip: SocketAddr,
    /// Data address, published in the node's metadata.
    pub data: SocketAddr,
    /// The host's clock; it survives process restarts.
    pub clock: Arc<SimClock>,
    membership: Option<Arc<Membership>>,
    collector: Option<AbortHandle>,
    control: Option<Arc<Control<SimTransport>>>,
    cache: Option<Arc<CacheNode<SimTransport>>>,
    store: Option<Arc<StoreNode<SimTransport>>>,
    notify: Option<Arc<NotifyNode<SimTransport>>>,
    raft_server: Option<AbortHandle>,
    starts: u64,
}

impl SimNode {
    /// The host's IP address.
    pub fn ip(&self) -> IpAddr {
        self.gossip.ip()
    }
}

/// N membership nodes on one [`SimNetwork`], each with its own [`SimClock`].
///
/// Every node lists every other node as a seed, as a DNS name for a headless service would.
/// Every membership event any node observes is recorded in [`SimCluster::history`], with the
/// node's index as the process.
pub struct SimCluster {
    /// The network, for faults and partitions.
    pub net: SimNetwork,
    nodes: Vec<SimNode>,
    options: ClusterOptions,
    history: History<(), MembershipEvent>,
}

impl SimCluster {
    /// Start every node, one after another. The seed goes through [`seed`](crate::seed),
    /// so `QUORUMFS_SEED` varies it.
    pub async fn start(mut options: ClusterOptions) -> Self {
        options.seed = crate::seed(options.seed);
        let net = SimNetwork::new(options.seed);
        net.set_faults(options.faults);
        let nodes = (0..options.nodes)
            .map(|index| {
                let ip = IpAddr::from([10, 0, 0, u8::try_from(index + 1).expect("≤ 254 nodes")]);
                SimNode {
                    index,
                    gossip: SocketAddr::new(ip, GOSSIP_PORT),
                    data: SocketAddr::new(ip, DATA_PORT),
                    clock: Arc::new(SimClock::new()),
                    membership: None,
                    collector: None,
                    control: None,
                    cache: None,
                    store: None,
                    notify: None,
                    raft_server: None,
                    starts: 0,
                }
            })
            .collect();
        let mut cluster = Self {
            net,
            nodes,
            options,
            history: History::new(),
        };
        for i in 0..cluster.nodes.len() {
            let bootstrap = i == cluster.options.bootstrap;
            cluster
                .start_node(i, bootstrap)
                .await
                .expect("control starts");
        }
        cluster
    }

    async fn start_node(&mut self, i: usize, bootstrap: bool) -> Result<(), ControlError> {
        let seeds: Vec<SocketAddr> = self
            .nodes
            .iter()
            .filter(|n| n.index != i)
            .map(|n| n.gossip)
            .collect();
        let node = &mut self.nodes[i];
        node.starts += 1;
        let proto = self
            .options
            .protos
            .get(&i)
            .copied()
            .unwrap_or(ProtoRange::CURRENT);
        let mut meta = NodeMeta::new(node.data, self.options.profile);
        meta.proto = proto;
        meta.tags.insert("zone".into(), format!("zone-{}", i % 3));
        let mut config = MembershipConfig::new(
            self.options.cluster_id.clone(),
            SIM_GOSSIP_KEY,
            node.gossip,
            meta,
        );
        config.discovery = Discovery::Static(seeds);
        config.rng_seed = self.options.seed ^ ((i as u64) << 32) ^ (node.starts << 48);

        let socket = self.net.bind_datagrams(node.gossip);
        let membership = Membership::start(socket, node.clock.clone(), config)
            .await
            .expect("membership starts");
        let mut events = membership.subscribe();
        let history = self.history.clone();
        node.collector = Some(
            tokio::spawn(async move {
                loop {
                    match events.recv().await {
                        Ok(event) => history.record(i as u64, (), event),
                        Err(RecvError::Lagged(n)) => {
                            tracing::warn!(node = i, missed = n, "event collector lagged");
                        }
                        Err(RecvError::Closed) => break,
                    }
                }
            })
            .abort_handle(),
        );
        let membership = Arc::new(membership);
        node.membership = Some(membership.clone());

        let notify = self
            .options
            .notifications
            .clone()
            .filter(|_| !self.options.notifications_off.contains(&i));
        let transport = (self.options.control.is_some() || notify.is_some()).then(|| {
            let handshake = Handshake {
                cluster_id: self.options.cluster_id.clone(),
                profile: self.options.profile.bits(),
                proto_min: proto.min,
                proto_max: proto.max,
            };
            self.net.bind_transport_with(node.data, Some(handshake))
        });
        if let Some(settings) = notify {
            let transport = transport.clone().expect("bound above");
            let service =
                NotifyNode::start(membership.clone(), transport, node.clock.clone(), settings)
                    .expect("notifications start");
            node.notify = Some(Arc::new(service));
        }
        if let Some(template) = &self.options.control {
            let transport = transport.expect("bound above");
            let router = GroupRouter::new();
            node.raft_server = Some(router.serve(&transport).expect("serve Raft").abort_handle());
            let settings = ControlSettings {
                cluster_id: self.options.cluster_id.clone(),
                bootstrap,
                proto,
                ..template.clone()
            };
            let clock: Arc<dyn quorumfs_transport::Clock> = node.clock.clone();
            let mut extensions: Vec<Box<dyn ControlExtension>> = Vec::new();
            if self.options.store.is_some() {
                let profile = self.options.profile;
                let kinds = [
                    (Extension::Kv, NamespaceKind::Kv),
                    (Extension::Volumes, NamespaceKind::Volume),
                ]
                .into_iter()
                .filter(|(ext, _)| profile.contains(*ext))
                .map(|(_, kind)| kind);
                extensions.push(Box::new(StoreState::new(kinds)));
            }
            if self.options.cache.is_some() {
                extensions.push(Box::new(CacheState::new()));
            }
            let control = Control::start(
                membership.clone(),
                transport.clone(),
                clock.clone(),
                &router,
                settings,
                extensions,
            )
            .await?;
            let control = Arc::new(control);
            node.control = Some(control.clone());
            if let Some(store) = &self.options.store {
                let service = StoreNode::start(
                    control.clone(),
                    membership.clone(),
                    transport.clone(),
                    router.clone(),
                    clock.clone(),
                    store.clone(),
                )
                .expect("store starts");
                node.store = Some(Arc::new(service));
            }
            if let Some(cache) = &self.options.cache {
                let service =
                    CacheNode::start(control, membership, transport, clock, cache.clone())
                        .expect("cache starts");
                node.cache = Some(Arc::new(service));
            }
        }
        Ok(())
    }

    /// Number of hosts.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Whether the cluster has no hosts.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Host `i`.
    pub fn node(&self, i: usize) -> &SimNode {
        &self.nodes[i]
    }

    /// The running membership on host `i`. Panics if it was killed.
    pub fn membership(&self, i: usize) -> &Membership {
        self.nodes[i].membership.as_ref().expect("node is running")
    }

    /// Host `i`'s control duties. Panics if it was killed or runs no control group.
    pub fn control(&self, i: usize) -> &Control<SimTransport> {
        self.nodes[i].control.as_ref().expect("node runs control")
    }

    /// A shared handle on host `i`'s control duties, for tasks that outlive a borrow of the
    /// cluster. Panics if it was killed or runs no control group.
    pub fn control_handle(&self, i: usize) -> Arc<Control<SimTransport>> {
        self.nodes[i].control.clone().expect("node runs control")
    }

    /// Host `i`'s cache service. Panics if it was killed or runs no cache.
    pub fn cache(&self, i: usize) -> &Arc<CacheNode<SimTransport>> {
        self.nodes[i].cache.as_ref().expect("node runs the cache")
    }

    /// Host `i`'s store service. Panics if it was killed or runs no store.
    pub fn store(&self, i: usize) -> &Arc<StoreNode<SimTransport>> {
        self.nodes[i].store.as_ref().expect("node runs the store")
    }

    /// Host `i`'s notification service. Panics if it was killed or runs without
    /// notifications.
    pub fn notify(&self, i: usize) -> &Arc<NotifyNode<SimTransport>> {
        self.nodes[i]
            .notify
            .as_ref()
            .expect("node runs notifications")
    }

    /// Whether host `i`'s process runs notifications.
    pub fn runs_notifications(&self, i: usize) -> bool {
        self.nodes[i].notify.is_some()
    }

    /// Whether host `i`'s process is paused.
    pub fn is_paused(&self, i: usize) -> bool {
        self.nodes[i].clock.is_paused()
    }

    /// Whether host `i` has a running process.
    pub fn is_running(&self, i: usize) -> bool {
        self.nodes[i].membership.is_some()
    }

    /// The hosts whose process believes it leads the control group.
    pub fn control_leaders(&self) -> Vec<usize> {
        (0..self.nodes.len())
            .filter(|&i| {
                self.nodes[i]
                    .control
                    .as_ref()
                    .is_some_and(|c| c.status().is_leader)
            })
            .collect()
    }

    /// Host `i`'s current identity. Panics if it was killed.
    pub fn id(&self, i: usize) -> NodeId {
        self.membership(i).local_id()
    }

    /// Every membership event observed so far, with the observing node as the process.
    pub fn history(&self) -> &History<(), MembershipEvent> {
        &self.history
    }

    /// The events node `i` observed, in order.
    pub fn events(&self, i: usize) -> Vec<MembershipEvent> {
        self.history
            .entries()
            .into_iter()
            .filter(|e| e.process == i as u64)
            .filter_map(|e| e.completed.map(|(_, event)| event))
            .collect()
    }

    /// Crash host `i`'s process: no leave, no goodbye.
    pub fn kill(&mut self, i: usize) {
        let node = &mut self.nodes[i];
        if let Some(n) = node.notify.take() {
            n.abort();
        }
        if let Some(c) = node.cache.take() {
            c.abort();
        }
        if let Some(s) = node.store.take() {
            s.abort();
        }
        if let Some(c) = node.control.take() {
            c.abort();
        }
        if let Some(s) = node.raft_server.take() {
            s.abort();
        }
        self.net.unbind_transport(node.data);
        if let Some(m) = node.membership.take() {
            m.abort();
        }
        if let Some(c) = node.collector.take() {
            c.abort();
        }
    }

    /// The protocol versions host `i`'s next process speaks: a stand-in for upgrading
    /// (or downgrading) its build.
    pub fn set_proto(&mut self, i: usize, proto: ProtoRange) {
        self.options.protos.insert(i, proto);
    }

    /// Start a new process on host `i` (killing the current one first, if any).
    pub async fn restart(&mut self, i: usize) {
        self.restart_with(i, false).await;
    }

    /// Start a new process on host `i`, as a bootstrap node if `bootstrap`.
    pub async fn restart_with(&mut self, i: usize, bootstrap: bool) {
        self.kill(i);
        self.nodes[i].clock.resume();
        self.net.resume(self.nodes[i].ip());
        self.start_node(i, bootstrap).await.expect("control starts");
    }

    /// Start a new process on host `i`, returning why its control duties failed to start,
    /// such as the control group refusing it a Raft id. The process stays half-started
    /// (gossip only) until [`kill`](Self::kill) or a restart.
    pub async fn try_restart(&mut self, i: usize) -> Result<(), ControlError> {
        self.kill(i);
        self.nodes[i].clock.resume();
        self.net.resume(self.nodes[i].ip());
        self.start_node(i, false).await
    }

    /// Stop host `i`'s process without killing it: its tasks freeze and messages to it are
    /// lost.
    pub fn pause(&self, i: usize) {
        self.nodes[i].clock.pause();
        self.net.pause(self.nodes[i].ip());
    }

    /// Let a paused host run again.
    pub fn resume(&self, i: usize) {
        self.net.resume(self.nodes[i].ip());
        self.nodes[i].clock.resume();
    }

    /// Cut the network between hosts `a` and hosts `b`.
    pub fn partition(&self, a: &[usize], b: &[usize]) {
        let ips = |s: &[usize]| s.iter().map(|i| self.nodes[*i].ip()).collect::<Vec<_>>();
        self.net.partition(&ips(a), &ips(b));
    }

    /// Remove every partition.
    pub fn heal(&self) {
        self.net.heal();
    }

    /// Whether every node in `group` sees exactly the others in `group` as live, under their
    /// current identities, with their metadata.
    pub fn converged(&self, group: &[usize]) -> bool {
        group.iter().all(|&i| {
            let Some(m) = self.nodes[i].membership.as_ref() else {
                return false;
            };
            let expected: BTreeSet<NodeId> = group
                .iter()
                .filter(|&&j| j != i)
                .filter_map(|&j| self.nodes[j].membership.as_ref().map(|m| m.local_id()))
                .collect();
            let members = m.members();
            let seen: BTreeSet<NodeId> = members.iter().map(|m| m.id.clone()).collect();
            seen == expected && members.iter().all(|m| m.meta.is_some())
        })
    }

    /// Poll `done` every 100 ms of simulated time until it holds or `timeout` passes.
    /// Returns whether it held.
    pub async fn wait_until(&self, timeout: Duration, mut done: impl FnMut(&Self) -> bool) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if done(self) {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
