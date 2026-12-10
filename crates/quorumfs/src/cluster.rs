use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use quorumfs_control::{Control, ControlSettings};

use crate::lease::{AbortOnDrop, Lease};
use quorumfs_control::ControlExtension;
use quorumfs_membership::{
    Discovery, Extension, Member, Membership, MembershipConfig, NodeId, NodeMeta, ProcessId,
    Profile, ProtoRange,
};
use quorumfs_raft::GroupRouter;
use quorumfs_transport::{
    Clock, DatagramSocket, Handshake, QuicTransport, SystemClock, TlsConfig, Transport,
    UdpDatagrams,
};
use tokio::task::AbortHandle;

use crate::observe::{Observer, SAMPLE_EVERY, Sample};
use crate::runtime::RuntimeHost;
use crate::{Error, Events, Runtime};

/// Settings for a node, collected before it starts. From [`Cluster::builder`].
#[must_use = "a builder does nothing until join() or bootstrap()"]
pub struct ClusterBuilder {
    cluster_id: Option<String>,
    gossip_key: Option<Vec<u8>>,
    tls: Option<TlsConfig>,
    gossip_bind: Option<String>,
    gossip_advertise: Option<String>,
    data_bind: Option<String>,
    data_advertise: Option<String>,
    discovery: Discovery,
    tags: BTreeMap<String, String>,
    runtime: Runtime,
    node_lease_ttl: Duration,
    lease_margin: Duration,
    leave_timeout: Duration,
    profile: Profile,
    #[cfg(feature = "cache")]
    cache_memory: Option<u64>,
    #[cfg(feature = "cache")]
    cache_partitions: u32,
    #[cfg(any(feature = "kv", feature = "volumes"))]
    store_memory: Option<u64>,
    #[cfg(any(feature = "kv", feature = "volumes"))]
    snapshot_sink: Option<Arc<dyn quorumfs_store::SnapshotSink>>,
    #[cfg(any(feature = "kv", feature = "volumes"))]
    snapshot_every: Duration,
    #[cfg(feature = "notifications")]
    notification_memory: Option<u64>,
}

impl fmt::Debug for ClusterBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Leaves out the gossip key.
        f.debug_struct("ClusterBuilder")
            .field("cluster_id", &self.cluster_id)
            .field("gossip_bind", &self.gossip_bind)
            .field("data_bind", &self.data_bind)
            .field("discovery", &self.discovery)
            .field("tags", &self.tags)
            .field("runtime", &self.runtime)
            .field("node_lease_ttl", &self.node_lease_ttl)
            .field("lease_margin", &self.lease_margin)
            .field("leave_timeout", &self.leave_timeout)
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

fn parse_addr(what: &str, value: &Option<String>) -> Result<Option<SocketAddr>, Error> {
    value
        .as_deref()
        .map(|s| {
            s.parse()
                .map_err(|_| Error::Config(format!("{what} `{s}` is not an IP address and port")))
        })
        .transpose()
}

/// The address peers use: the advertised one, else the bound one if it is a real address.
fn advertised(
    what: &str,
    advertise: Option<SocketAddr>,
    bound: SocketAddr,
) -> Result<SocketAddr, Error> {
    let addr = advertise.unwrap_or(bound);
    if addr.ip().is_unspecified() || addr.port() == 0 {
        return Err(Error::Config(format!(
            "{what} is bound to {bound}; set the address peers should use with {what}_advertise"
        )));
    }
    Ok(addr)
}

impl ClusterBuilder {
    fn new() -> Self {
        Self {
            cluster_id: None,
            gossip_key: None,
            tls: None,
            gossip_bind: None,
            gossip_advertise: None,
            data_bind: None,
            data_advertise: None,
            discovery: Discovery::None,
            tags: BTreeMap::new(),
            runtime: Runtime::default(),
            node_lease_ttl: Duration::from_secs(10),
            lease_margin: Duration::from_secs(2),
            leave_timeout: Duration::from_secs(300),
            profile: Profile::CORE,
            #[cfg(feature = "cache")]
            cache_memory: None,
            #[cfg(feature = "cache")]
            cache_partitions: 256,
            #[cfg(any(feature = "kv", feature = "volumes"))]
            store_memory: None,
            #[cfg(any(feature = "kv", feature = "volumes"))]
            snapshot_sink: None,
            #[cfg(any(feature = "kv", feature = "volumes"))]
            snapshot_every: Duration::from_secs(30),
            #[cfg(feature = "notifications")]
            notification_memory: None,
        }
    }

    /// Enable an extension. Every node of a cluster must enable the same ones: a node with
    /// another profile can't join. The extension's cargo feature must be on too.
    pub fn with(mut self, extension: Extension) -> Self {
        self.profile = self.profile.with(extension);
        self
    }

    /// Memory this node gives the cache, in bytes, shared by every cache: the most its
    /// partition copies may reserve. Required with [`Extension::Cache`].
    #[cfg(feature = "cache")]
    pub fn cache_memory(mut self, bytes: u64) -> Self {
        self.cache_memory = Some(bytes);
        self
    }

    /// Memory this node gives the store, in bytes, shared by every namespace replica it
    /// holds: the most their reservations may add up to. Each replica reserves its
    /// namespace's `max_bytes + max_log_bytes`, and the node keeps headroom for one
    /// snapshot of the largest. Shared by KV namespaces and volumes. Required with
    /// [`Extension::Kv`] or [`Extension::Volumes`].
    #[cfg(any(feature = "kv", feature = "volumes"))]
    pub fn store_memory(mut self, bytes: u64) -> Self {
        self.store_memory = Some(bytes);
        self
    }

    /// Turn notifications on for this node, holding up to `bytes` of the notifications it
    /// publishes until they are delivered or expire: their payloads, attributes and
    /// names, plus 256 bytes each. A publish past it fails with [`Error::Overloaded`].
    ///
    /// Notifications are per node, not part of the profile: nodes with and without them
    /// share a cluster, and a node without them returns [`Error::NotEnabled`] from
    /// [`Cluster::notifications`]. Unset by default.
    #[cfg(feature = "notifications")]
    pub fn notification_memory(mut self, bytes: u64) -> Self {
        self.notification_memory = Some(bytes);
        self
    }

    /// The cache's partition count, fixed by the first node of the cluster; ignored on
    /// the others. Default 256.
    #[cfg(feature = "cache")]
    pub fn cache_partitions(mut self, partitions: u32) -> Self {
        self.cache_partitions = partitions;
        self
    }

    /// Name of the cluster. Required. Nodes drop gossip from other clusters, so apps that
    /// share a network stay apart.
    pub fn cluster_id(mut self, id: impl Into<String>) -> Self {
        self.cluster_id = Some(id.into());
        self
    }

    /// Shared HMAC key that authenticates gossip, at least 16 bytes. Required.
    pub fn gossip_key(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.gossip_key = Some(key.into());
        self
    }

    /// Mutual TLS for QUIC. Required.
    pub fn tls(mut self, tls: TlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Where Foca listens for gossip over UDP, such as `"0.0.0.0:7946"`. Required.
    pub fn gossip_bind(mut self, addr: impl ToString) -> Self {
        self.gossip_bind = Some(addr.to_string());
        self
    }

    /// The gossip address peers use, if not the bound one (needed when binding `0.0.0.0`).
    /// This address is the node's identity.
    pub fn gossip_advertise(mut self, addr: impl ToString) -> Self {
        self.gossip_advertise = Some(addr.to_string());
        self
    }

    /// Where QUIC listens for Raft and cache traffic, such as `"0.0.0.0:7947"`. Required.
    pub fn data_bind(mut self, addr: impl ToString) -> Self {
        self.data_bind = Some(addr.to_string());
        self
    }

    /// The data address peers use, if not the bound one.
    pub fn data_advertise(mut self, addr: impl ToString) -> Self {
        self.data_advertise = Some(addr.to_string());
        self
    }

    /// Where to find seeds to join through.
    pub fn discovery(mut self, discovery: Discovery) -> Self {
        self.discovery = discovery;
        self
    }

    /// Add a tag to this node's metadata. The `zone` tag spreads replicas across zones.
    pub fn tag(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.tags.insert(key.into(), value.into());
        self
    }

    /// Which runtime runs quorumfs's tasks. Default: [`Runtime::Dedicated`] with 2 threads.
    pub fn runtime(mut self, runtime: Runtime) -> Self {
        self.runtime = runtime;
        self
    }

    /// Node lease length; the lease is renewed every third of it. Default 10 s.
    pub fn node_lease_ttl(mut self, ttl: Duration) -> Self {
        self.node_lease_ttl = ttl;
        self
    }

    /// How long before the control leader would a node treat its lease as lost. At least
    /// `2 × ttl × max clock drift` plus the longest pause to tolerate. Default 2 s.
    pub fn lease_margin(mut self, margin: Duration) -> Self {
        self.lease_margin = margin;
        self
    }

    /// How long [`Cluster::leave`] waits for a node to take over this node's duties.
    /// Default 5 min.
    pub fn leave_timeout(mut self, timeout: Duration) -> Self {
        self.leave_timeout = timeout;
        self
    }

    /// Join an existing cluster through the seeds from [`ClusterBuilder::discovery`]. Waits
    /// until a peer knows this node and the control group has given it a Raft id (and, with
    /// the cache, recorded its `cache_memory`): as long
    /// as no seed answers, or no cluster has bootstrapped yet. Wrap it in a timeout if that
    /// matters.
    ///
    /// Fails with [`Error::ProfileMismatch`] if the seeds run another profile.
    pub async fn join(self) -> Result<Cluster, Error> {
        if self.discovery == Discovery::None {
            return Err(Error::Config(
                "join() needs discovery to find seeds; start the first node with bootstrap()"
                    .into(),
            ));
        }
        self.start(false).await
    }

    /// Copy every namespace's snapshot to `sink` (from the node leading it, every
    /// [`snapshot_every`](Self::snapshot_every)), so namespaces survive a restart of the
    /// whole cluster: [`bootstrap`](Self::bootstrap) restores them all, losing only the
    /// writes after the last copy. Give every node the same sink, such as a
    /// [`DirSink`](crate::DirSink) on a shared directory.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    pub fn snapshot_sink(mut self, sink: impl quorumfs_store::SnapshotSink) -> Self {
        self.snapshot_sink = Some(Arc::new(sink));
        self
    }

    /// How often a namespace's leader copies its snapshot to the sink, if it changed.
    /// Default 30 s.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    pub fn snapshot_every(mut self, every: Duration) -> Self {
        self.snapshot_every = every;
        self
    }

    /// Start the first node of a new cluster, which fixes the cluster's profile.
    ///
    /// Call this on exactly one node. It first listens to gossip for a few seconds: if it
    /// finds a cluster with this profile, it joins it instead, so a restarted bootstrap node
    /// rejoins its cluster. A cluster with another profile fails it with
    /// [`Error::ProfileMismatch`]. With discovery set, it also announces itself to the
    /// seeds, so a list of every node's address works for all of them.
    ///
    /// With a [`snapshot_sink`](Self::snapshot_sink), a node that starts a new cluster
    /// then restores every namespace the sink holds, as
    /// [`Cluster::restore_namespace`] does, before returning.
    pub async fn bootstrap(self) -> Result<Cluster, Error> {
        #[cfg(any(feature = "kv", feature = "volumes"))]
        let restore = self.snapshot_sink.is_some();
        let cluster = self.start(true).await?;
        #[cfg(any(feature = "kv", feature = "volumes"))]
        // Only a node that started a new cluster: one that found its cluster joined it.
        if restore && cluster.inner.inner.control.id() == quorumfs_control::bootstrap_id(1) {
            cluster.restore_all().await?;
        }
        Ok(cluster)
    }

    async fn start(self, bootstrap: bool) -> Result<Cluster, Error> {
        let missing = |what: &str| Error::Config(format!("{what} is required"));
        let cluster_id = self.cluster_id.ok_or_else(|| missing("cluster_id"))?;
        let gossip_key = self.gossip_key.ok_or_else(|| missing("gossip_key"))?;
        let tls = self.tls.ok_or_else(|| missing("tls"))?;
        let gossip_bind =
            parse_addr("gossip_bind", &self.gossip_bind)?.ok_or_else(|| missing("gossip_bind"))?;
        let gossip_advertise = parse_addr("gossip_advertise", &self.gossip_advertise)?;
        let data_bind =
            parse_addr("data_bind", &self.data_bind)?.ok_or_else(|| missing("data_bind"))?;
        let data_advertise = parse_addr("data_advertise", &self.data_advertise)?;
        let discovery = self.discovery;
        let tags = self.tags;
        if self.lease_margin >= self.node_lease_ttl {
            return Err(Error::Config(
                "lease_margin must be shorter than node_lease_ttl".into(),
            ));
        }
        let profile = self.profile;
        #[cfg(not(feature = "kv"))]
        if profile.contains(Extension::Kv) {
            return Err(Error::Config(
                "Extension::Kv needs quorumfs's `kv` feature".into(),
            ));
        }
        #[cfg(not(feature = "volumes"))]
        if profile.contains(Extension::Volumes) {
            return Err(Error::Config(
                "Extension::Volumes needs quorumfs's `volumes` feature".into(),
            ));
        }
        #[cfg(any(feature = "kv", feature = "volumes"))]
        let store_settings =
            if profile.contains(Extension::Kv) || profile.contains(Extension::Volumes) {
                let budget = self.store_memory.ok_or_else(|| {
                    missing("store_memory, with Extension::Kv or Extension::Volumes,")
                })?;
                Some(quorumfs_store::StoreNodeSettings {
                    sink: self.snapshot_sink.clone(),
                    sink_every: self.snapshot_every,
                    ..quorumfs_store::StoreNodeSettings::new(budget)
                })
            } else {
                None
            };
        #[cfg(not(feature = "cache"))]
        if profile.contains(Extension::Cache) {
            return Err(Error::Config(
                "Extension::Cache needs quorumfs's `cache` feature".into(),
            ));
        }
        #[cfg(feature = "cache")]
        let cache_settings = if profile.contains(Extension::Cache) {
            let budget = self
                .cache_memory
                .ok_or_else(|| missing("cache_memory, with Extension::Cache,"))?;
            if self.cache_partitions == 0 {
                return Err(Error::Config("cache_partitions must be above zero".into()));
            }
            Some(quorumfs_cache::CacheNodeSettings {
                partitions: self.cache_partitions,
                // Past a node lease's expiry, the worst clock drift (1%) of its length.
                failover_grace: self.node_lease_ttl / 100,
                ..quorumfs_cache::CacheNodeSettings::new(budget)
            })
        } else {
            None
        };
        #[cfg(feature = "notifications")]
        let notify_settings = match self.notification_memory {
            Some(0) => {
                return Err(Error::Config(
                    "notification_memory must be above zero".into(),
                ));
            }
            Some(bytes) => Some(quorumfs_notify::NotifySettings::new(bytes)),
            None => None,
        };
        let handshake = Handshake {
            cluster_id: cluster_id.clone(),
            profile: profile.bits(),
            proto_min: ProtoRange::CURRENT.min,
            proto_max: ProtoRange::CURRENT.max,
        };
        let tls = tls.handshake(&handshake);
        let control_settings = ControlSettings {
            bootstrap,
            node_lease_ttl: self.node_lease_ttl,
            lease_margin: self.lease_margin,
            ..ControlSettings::new(cluster_id.clone())
        };

        let host = Arc::new(RuntimeHost::new(&self.runtime)?);
        // Sockets belong to the runtime that drives them, so bind them on it.
        let inner = host
            .handle
            .spawn(async move {
                let transport = QuicTransport::bind(data_bind, &tls).await?;
                let data_addr = advertised("data", data_advertise, transport.local_addr())?;
                let socket = UdpDatagrams::bind(gossip_bind).await?;
                let gossip_addr = advertised("gossip", gossip_advertise, socket.local_addr())?;

                let mut meta = NodeMeta::new(data_addr, profile);
                meta.tags = tags;
                let mut config = MembershipConfig::new(cluster_id, gossip_key, gossip_addr, meta);
                config.discovery = discovery;
                let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
                let membership = Arc::new(Membership::start(socket, clock.clone(), config).await?);

                #[allow(unused_mut)]
                let mut extensions: Vec<Box<dyn ControlExtension>> = Vec::new();
                #[cfg(any(feature = "kv", feature = "volumes"))]
                if store_settings.is_some() {
                    let kinds = [
                        (Extension::Kv, quorumfs_store::NamespaceKind::Kv),
                        (Extension::Volumes, quorumfs_store::NamespaceKind::Volume),
                    ]
                    .into_iter()
                    .filter(|(ext, _)| profile.contains(*ext))
                    .map(|(_, kind)| kind);
                    extensions.push(Box::new(quorumfs_store::StoreState::new(kinds)));
                }
                #[cfg(feature = "cache")]
                if cache_settings.is_some() {
                    extensions.push(Box::new(quorumfs_cache::CacheState::new()));
                }

                let router = GroupRouter::new();
                let raft_server = router.serve(&transport)?.abort_handle();
                let control = Control::start(
                    membership.clone(),
                    transport.clone(),
                    clock.clone(),
                    &router,
                    control_settings,
                    extensions,
                )
                .await
                .inspect_err(|_| raft_server.abort())?;
                let control = Arc::new(control);
                #[cfg(feature = "notifications")]
                let notify = match notify_settings {
                    Some(settings) => {
                        let node = quorumfs_notify::NotifyNode::start(
                            membership.clone(),
                            transport.clone(),
                            clock.clone(),
                            settings,
                        );
                        match node {
                            Ok(node) => Some(Arc::new(node)),
                            Err(e) => {
                                control.abort();
                                raft_server.abort();
                                return Err(e.into());
                            }
                        }
                    }
                    None => None,
                };
                #[cfg(any(feature = "kv", feature = "volumes"))]
                let store = match store_settings {
                    Some(settings) => {
                        let node = quorumfs_store::StoreNode::start(
                            control.clone(),
                            membership.clone(),
                            transport.clone(),
                            router.clone(),
                            clock.clone(),
                            settings,
                        );
                        match node {
                            Ok(node) => {
                                // Ready to hold replicas once the control group knows its
                                // memory.
                                node.registered().await;
                                Some(node)
                            }
                            Err(e) => {
                                #[cfg(feature = "notifications")]
                                if let Some(n) = &notify {
                                    n.abort();
                                }
                                control.abort();
                                raft_server.abort();
                                return Err(crate::Error::from(e));
                            }
                        }
                    }
                    None => None,
                };
                #[cfg(feature = "cache")]
                let cache = match cache_settings {
                    Some(settings) => {
                        let node = quorumfs_cache::CacheNode::start(
                            control.clone(),
                            membership.clone(),
                            transport.clone(),
                            clock,
                            settings,
                        );
                        match node {
                            Ok(node) => {
                                // Ready to hold copies once the control group knows its
                                // memory.
                                node.registered().await;
                                Some(node)
                            }
                            Err(e) => {
                                #[cfg(feature = "notifications")]
                                if let Some(n) = &notify {
                                    n.abort();
                                }
                                control.abort();
                                raft_server.abort();
                                return Err(e.into());
                            }
                        }
                    }
                    None => None,
                };
                #[cfg(not(feature = "cache"))]
                drop(clock);
                Ok::<_, Error>(Inner {
                    #[cfg(feature = "cache")]
                    cache,
                    #[cfg(any(feature = "kv", feature = "volumes"))]
                    store,
                    #[cfg(feature = "notifications")]
                    notify,
                    control,
                    raft_server,
                    membership,
                    transport,
                })
            })
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        let inner = Arc::new(inner);
        let observer = AbortOnDrop(host.handle.spawn(observe(Arc::downgrade(&inner))));
        Ok(Cluster {
            inner: Arc::new(Node {
                _observer: observer,
                inner,
                leave_timeout: self.leave_timeout,
                host,
            }),
        })
    }
}

/// The lease TTL of [`Cluster::lead`].
pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(10);

/// The longest lease name, in bytes.
pub const MAX_LEASE_NAME: usize = 256;

fn check_lease_name(name: &str) -> Result<(), Error> {
    if name.is_empty() || name.len() > MAX_LEASE_NAME {
        return Err(Error::Config(format!(
            "a lease name must be 1 to {MAX_LEASE_NAME} bytes"
        )));
    }
    if name.starts_with("quorumfs/") {
        return Err(Error::Config(format!(
            "lease name `{name}`: names starting with `quorumfs/` are reserved"
        )));
    }
    Ok(())
}

/// A node's health, from [`Cluster::health`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Health {
    /// Some peer knows this node. A lone bootstrap node has no peers yet.
    pub joined: bool,
    /// This node holds a valid node lease.
    pub node_lease: bool,
    /// This node leads the control group.
    pub control_leader: bool,
    /// This node is a control voter.
    pub control_voter: bool,
    /// KV namespaces and volumes with fewer replicas than they need on processes gossip
    /// sees: short of voters, or holding one on a node that is gone. Empty without `kv`
    /// or `volumes`.
    pub under_replicated_namespaces: Vec<String>,
    /// Cache partitions with fewer in-sync copies than the caches need on processes gossip
    /// sees. Empty without `cache`.
    pub under_replicated_partitions: Vec<u32>,
}

impl Health {
    /// Holding a node lease: ready for traffic, and able to take over duties. Only a
    /// control leader grants node leases, so this also means the node is in a working
    /// cluster, even a cluster of one.
    pub fn is_ready(&self) -> bool {
        self.node_lease
    }
}

/// What [`Cluster::force_recover_control`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ControlRecovery {
    /// The cluster epoch the control group started again at.
    pub cluster_epoch: u64,
    /// The log index its state stands at: this node's last log entry.
    pub index: u64,
}

/// How [`Cluster::leave_with`] hands off this node's duties.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LeaveOptions {
    /// Leave even if no node can take over: the control group, cache partitions and
    /// namespaces run one copy short until a node returns, and one more failure can stall
    /// them.
    pub shrink: bool,
}

/// A running node: this app instance's handle to the cluster.
///
/// Cheap to clone; clones share the node. Dropping the last clone stops the node without
/// leaving, which peers see as a crash; call [`Cluster::leave`] to go cleanly.
#[derive(Clone, Debug)]
pub struct Cluster {
    inner: Arc<Node>,
}

#[derive(Debug)]
struct Node {
    // Field order is drop order: stop the tasks, then the runtime under them.
    _observer: AbortOnDrop<()>,
    inner: Arc<Inner>,
    leave_timeout: Duration,
    host: Arc<RuntimeHost>,
}

#[derive(Debug)]
struct Inner {
    // Stops before the control group it uses.
    #[cfg(feature = "cache")]
    cache: Option<quorumfs_cache::CacheNode<QuicTransport>>,
    #[cfg(any(feature = "kv", feature = "volumes"))]
    store: Option<quorumfs_store::StoreNode<QuicTransport>>,
    #[cfg(feature = "notifications")]
    notify: Option<Arc<quorumfs_notify::NotifyNode<QuicTransport>>>,
    control: Arc<Control<QuicTransport>>,
    raft_server: AbortHandle,
    membership: Arc<Membership>,
    transport: QuicTransport,
}

#[cfg(feature = "cache")]
impl Inner {
    fn cache_node(&self) -> &quorumfs_cache::CacheNode<QuicTransport> {
        self.cache.as_ref().expect("checked by Cluster::cache_node")
    }
}

#[cfg(any(feature = "kv", feature = "volumes"))]
impl Inner {
    fn store_node(&self) -> &quorumfs_store::StoreNode<QuicTransport> {
        self.store.as_ref().expect("checked by Cluster::store_node")
    }
}

impl Inner {
    /// Whether gossip sees `process`: this node, or a member.
    fn alive(&self) -> impl Fn(&ProcessId) -> bool + use<> {
        let mut alive: std::collections::HashSet<ProcessId> = self
            .membership
            .members()
            .iter()
            .map(|m| m.id.process())
            .collect();
        alive.insert(self.membership.local_id().process());
        move |process| alive.contains(process)
    }

    /// The namespaces and partitions with fewer healthy copies than they need, as this
    /// node sees them; `None` without the extension.
    fn under_replicated(&self) -> (Option<Vec<String>>, Option<Vec<u32>>) {
        #[allow(unused_variables)]
        let alive = self.alive();
        #[cfg(any(feature = "kv", feature = "volumes"))]
        let namespaces = self
            .store
            .as_ref()
            .map(|store| store.table().under_replicated(&alive));
        #[cfg(not(any(feature = "kv", feature = "volumes")))]
        let namespaces = None;
        #[cfg(feature = "cache")]
        let partitions = self
            .cache
            .as_ref()
            .map(|cache| cache.table().under_replicated(&alive));
        #[cfg(not(feature = "cache"))]
        let partitions = None;
        (namespaces, partitions)
    }

    fn sample(&self) -> Sample {
        let (namespaces, partitions) = self.under_replicated();
        #[cfg(any(feature = "kv", feature = "volumes"))]
        let store_memory = self.store.as_ref().map(|store| {
            let m = store.memory();
            crate::observe::Memory {
                budget: m.budget,
                reserved: m.reserved,
                used: m.used,
            }
        });
        #[cfg(not(any(feature = "kv", feature = "volumes")))]
        let store_memory = None;
        #[cfg(feature = "cache")]
        let cache_memory = self.cache.as_ref().map(|cache| {
            let m = cache.memory();
            crate::observe::Memory {
                budget: m.budget,
                reserved: m.reserved,
                used: m.used,
            }
        });
        #[cfg(not(feature = "cache"))]
        let cache_memory = None;
        #[cfg(feature = "notifications")]
        let notifications = self.notify.as_ref().map(|n| {
            let stats = n.stats();
            crate::observe::NotifySample {
                held_bytes: stats.held_bytes,
                subscriptions: stats.subscriptions,
            }
        });
        #[cfg(not(feature = "notifications"))]
        let notifications = None;
        Sample {
            control_leader: self.control.status().is_leader,
            namespaces,
            partitions,
            store_memory,
            cache_memory,
            notifications,
        }
    }
}

/// Sample this node's metrics every [`SAMPLE_EVERY`] until the cluster stops.
async fn observe(inner: std::sync::Weak<Inner>) {
    let mut observer = Observer::default();
    let mut tick = tokio::time::interval(SAMPLE_EVERY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let Some(inner) = inner.upgrade() else {
            return;
        };
        let sample = inner.sample();
        drop(inner);
        observer.record(sample, tokio::time::Instant::now());
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        #[cfg(feature = "notifications")]
        if let Some(notify) = &self.notify {
            notify.abort();
        }
        #[cfg(feature = "cache")]
        if let Some(cache) = &self.cache {
            cache.abort();
        }
        #[cfg(any(feature = "kv", feature = "volumes"))]
        if let Some(store) = &self.store {
            store.abort();
        }
        self.control.abort();
        self.raft_server.abort();
    }
}

impl Cluster {
    /// Start configuring a node.
    pub fn builder() -> ClusterBuilder {
        ClusterBuilder::new()
    }

    /// This node's identity. Its address is the advertised gossip address.
    pub fn local_node(&self) -> NodeId {
        self.inner.inner.membership.local_id()
    }

    /// The advertised address of this node's QUIC transport.
    pub fn data_addr(&self) -> SocketAddr {
        self.inner.inner.transport.local_addr()
    }

    /// The live peers this node knows of, with their metadata once received.
    pub fn members(&self) -> Vec<Member> {
        self.inner.inner.membership.members()
    }

    /// Subscribe to membership events from now on.
    pub fn events(&self) -> Events {
        Events::new(self.inner.inner.membership.subscribe())
    }

    /// Whether this node holds a valid node lease from the control group.
    pub fn has_node_lease(&self) -> bool {
        self.inner.inner.control.node_lease_valid()
    }

    /// Whether this node leads the control group.
    pub fn is_control_leader(&self) -> bool {
        self.inner.inner.control.status().is_leader
    }

    /// This node's health. Use [`Health::is_ready`] as a readiness probe: a ready node
    /// holds a node lease, so it can take over duties from a node that leaves.
    pub async fn health(&self) -> Health {
        let inner = &self.inner.inner;
        let status = inner.control.status();
        let (namespaces, partitions) = inner.under_replicated();
        Health {
            joined: inner.membership.is_joined(),
            node_lease: inner.control.node_lease_valid(),
            control_leader: status.is_leader,
            control_voter: status.voters.contains(&inner.control.id()),
            under_replicated_namespaces: namespaces.unwrap_or_default(),
            under_replicated_partitions: partitions.unwrap_or_default(),
        }
    }

    /// Lead `name` with the default TTL of 10 s: wait until this process holds the lease,
    /// then return it. See [`lead_with`](Self::lead_with).
    pub async fn lead(&self, name: &str) -> Result<Lease, Error> {
        self.lead_with(name, DEFAULT_LEASE_TTL).await
    }

    /// Lead `name`: wait until this process holds the lease, then return it.
    ///
    /// Leases are app-level leaders. The control leader grants a lease once it is free, or
    /// once its holder hasn't renewed it for a full `ttl`; each grant carries a
    /// [`FencingToken`](crate::FencingToken) higher than every earlier one. The holder
    /// renews it every `ttl / 3` and treats it as lost `lease_margin` before the leader
    /// would grant it to someone else. Names starting with `quorumfs/` are reserved.
    pub async fn lead_with(&self, name: &str, ttl: Duration) -> Result<Lease, Error> {
        check_lease_name(name)?;
        let inner = self.inner.inner.clone();
        let owned = name.to_owned();
        // Aborted if this future is dropped: no lease is taken that nobody holds.
        let mut task = AbortOnDrop(
            self.inner
                .host
                .handle
                .spawn(async move { inner.control.lead(&owned, ttl).await }),
        );
        let lease = (&mut task.0)
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        Ok(Lease::new(lease, self.inner.host.clone()))
    }

    /// Open cache `name`, creating it with `config` if it doesn't exist yet. Every node
    /// that calls this must pass the same settings: a cache that exists with other ones
    /// fails it with [`Error::ConfigMismatch`].
    ///
    /// Creating fails with [`Error::NotEnoughReplicas`] if fewer nodes run the cache than
    /// `replicas`, and with [`Error::NotEnoughCapacity`] if their `cache_memory` can't hold
    /// `max_bytes × replicas` on top of the caches already there. Needs
    /// [`Extension::Cache`], else [`Error::NotEnabled`].
    #[cfg(feature = "cache")]
    pub async fn cache(
        &self,
        name: &str,
        config: crate::CacheConfig,
    ) -> Result<crate::Cache, Error> {
        let node = self.cache_node()?;
        let owned = name.to_owned();
        let handle = self
            .on_runtime(async move { node.cache_node().create(&owned, config.spec).await })
            .await??;
        Ok(crate::Cache::new(handle, self.inner.host.clone()))
    }

    /// Open cache `name`, which must exist, else [`Error::NotFound`].
    #[cfg(feature = "cache")]
    pub async fn open_cache(&self, name: &str) -> Result<crate::Cache, Error> {
        let node = self.cache_node()?;
        let owned = name.to_owned();
        let handle = self
            .on_runtime(async move { node.cache_node().open(&owned).await })
            .await??;
        Ok(crate::Cache::new(handle, self.inner.host.clone()))
    }

    /// Delete cache `name` and every entry in it, on every node. Handles on it then fail
    /// with [`Error::NotFound`].
    #[cfg(feature = "cache")]
    pub async fn delete_cache(&self, name: &str) -> Result<(), Error> {
        let node = self.cache_node()?;
        let owned = name.to_owned();
        Ok(self
            .on_runtime(async move { node.cache_node().delete(&owned).await })
            .await??)
    }

    #[cfg(feature = "cache")]
    fn cache_node(&self) -> Result<Arc<Inner>, Error> {
        match self.inner.inner.cache {
            Some(_) => Ok(self.inner.inner.clone()),
            None => Err(Error::NotEnabled),
        }
    }

    /// Publish and subscribe to notifications on this node: small, best-effort messages
    /// to a name, one-to-one or one-to-many, with a TTL. See [`Notifications`](crate::Notifications).
    ///
    /// Fails with [`Error::NotEnabled`] on a node built without
    /// [`notification_memory`](ClusterBuilder::notification_memory), whatever the
    /// cluster's profile: notifications are per node.
    #[cfg(feature = "notifications")]
    pub fn notifications(&self) -> Result<crate::Notifications, Error> {
        match &self.inner.inner.notify {
            Some(node) => Ok(crate::Notifications::new(
                node.clone(),
                self.inner.host.clone(),
            )),
            None => Err(Error::NotEnabled),
        }
    }

    /// Open KV namespace `name`, creating it with `config` if it doesn't exist yet. Every
    /// node that calls this must pass the same settings: a namespace that exists with other
    /// ones, or as a volume, fails it with [`Error::ConfigMismatch`].
    ///
    /// Creating places `replicas` replicas on distinct nodes, across zones when the nodes'
    /// tags allow, and fails with [`Error::NotEnoughReplicas`] if fewer nodes have room in
    /// their `store_memory`. Needs [`Extension::Kv`], else [`Error::NotEnabled`].
    #[cfg(feature = "kv")]
    pub async fn kv(&self, name: &str, config: crate::KvConfig) -> Result<crate::Kv, Error> {
        let node = self.store_node()?;
        let owned = name.to_owned();
        let ns = self
            .on_runtime(async move {
                node.store_node()
                    .create(&owned, quorumfs_store::NamespaceKind::Kv, config.spec)
                    .await
            })
            .await??;
        Ok(crate::Kv::new(
            quorumfs_kv::Kv::new(ns)?,
            self.inner.host.clone(),
        ))
    }

    /// Open KV namespace `name`, which must exist, else [`Error::NotFound`].
    #[cfg(feature = "kv")]
    pub async fn open_kv(&self, name: &str) -> Result<crate::Kv, Error> {
        let node = self.store_node()?;
        let owned = name.to_owned();
        let ns = self
            .on_runtime(async move {
                node.store_node()
                    .open(&owned, quorumfs_store::NamespaceKind::Kv)
                    .await
            })
            .await??;
        Ok(crate::Kv::new(
            quorumfs_kv::Kv::new(ns)?,
            self.inner.host.clone(),
        ))
    }

    /// Open volume `name`, creating it with `config` if it doesn't exist yet. Every node
    /// that calls this must pass the same settings: a volume that exists with other ones,
    /// or a KV namespace of that name, fails it with [`Error::ConfigMismatch`].
    ///
    /// Creating places `replicas` replicas on distinct nodes, across zones when the nodes'
    /// tags allow, and fails with [`Error::NotEnoughReplicas`] if fewer nodes have room in
    /// their `store_memory`. Needs [`Extension::Volumes`], else [`Error::NotEnabled`].
    #[cfg(feature = "volumes")]
    pub async fn volume(
        &self,
        name: &str,
        config: crate::VolumeConfig,
    ) -> Result<crate::Volume, Error> {
        let node = self.store_node()?;
        let owned = name.to_owned();
        let ns = self
            .on_runtime(async move {
                node.store_node()
                    .create(&owned, quorumfs_store::NamespaceKind::Volume, config.spec)
                    .await
            })
            .await??;
        Ok(crate::Volume::new(
            quorumfs_volume::Volume::new(ns)?,
            self.inner.host.clone(),
        ))
    }

    /// Open volume `name`, which must exist, else [`Error::NotFound`].
    #[cfg(feature = "volumes")]
    pub async fn open_volume(&self, name: &str) -> Result<crate::Volume, Error> {
        let node = self.store_node()?;
        let owned = name.to_owned();
        let ns = self
            .on_runtime(async move {
                node.store_node()
                    .open(&owned, quorumfs_store::NamespaceKind::Volume)
                    .await
            })
            .await??;
        Ok(crate::Volume::new(
            quorumfs_volume::Volume::new(ns)?,
            self.inner.host.clone(),
        ))
    }

    /// Delete namespace `name` (a KV namespace or a volume) and everything in it, on every node: its memory is released
    /// at once, and its replicas stop as their nodes learn of it, within moments. Handles
    /// on it fail with [`Error::NotFound`] once they have.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    pub async fn delete_namespace(&self, name: &str) -> Result<(), Error> {
        let node = self.store_node()?;
        let owned = name.to_owned();
        Ok(self
            .on_runtime(async move { node.store_node().delete(&owned).await })
            .await??)
    }

    /// Start namespace `name` again from its most up-to-date surviving replica, after a
    /// majority of its replicas was lost at once and the namespace stalled. An explicit
    /// operator call; it needs the control group's majority.
    ///
    /// The lost replicas' processes are evicted: they never serve again, and must restart
    /// to rejoin. Once their node leases have run out, the namespace starts again under a
    /// new epoch from the survivor's state, and repair adds replicas back. Writes the lost
    /// replicas held that the survivor doesn't are gone: the result says from which
    /// revision on that may be.
    ///
    /// Fails with [`Error::RecoveryRefused`] while a majority of the replicas holds node
    /// leases (the namespace isn't stalled; this node may be cut off from it), or while
    /// none does.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    pub async fn force_recover(&self, name: &str) -> Result<crate::Recovery, Error> {
        let node = self.store_node()?;
        let owned = name.to_owned();
        Ok(self
            .on_runtime(async move { node.store_node().force_recover(&owned).await })
            .await??)
    }

    /// Create namespace `name` (a KV namespace or a volume) from its snapshot in the
    /// builder's [`snapshot_sink`](ClusterBuilder::snapshot_sink), with the kind and settings
    /// it had. One replica starts from the snapshot, then repair adds the others. Writes
    /// after the snapshot was copied are gone; versions go on from the snapshot's.
    ///
    /// Fails with [`Error::NamespaceExists`] if the namespace exists, [`Error::NotFound`]
    /// if the sink has no snapshot of it, and [`Error::Config`] without a sink.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    pub async fn restore_namespace(&self, name: &str) -> Result<(), Error> {
        let node = self.store_node()?;
        let owned = name.to_owned();
        self.on_runtime(async move { node.store_node().restore_namespace(&owned).await })
            .await??;
        Ok(())
    }

    /// Restore every namespace the snapshot sink holds that the cluster lacks; return
    /// their names. [`ClusterBuilder::bootstrap`] does this for a new cluster.
    #[cfg(any(feature = "kv", feature = "volumes"))]
    pub async fn restore_all(&self) -> Result<Vec<String>, Error> {
        let node = self.store_node()?;
        Ok(self
            .on_runtime(async move { node.store_node().restore_all().await })
            .await??)
    }

    #[cfg(any(feature = "kv", feature = "volumes"))]
    fn store_node(&self) -> Result<Arc<Inner>, Error> {
        match self.inner.inner.store {
            Some(_) => Ok(self.inner.inner.clone()),
            None => Err(Error::NotEnabled),
        }
    }

    /// Start the control group again from this node, a surviving control voter, after a
    /// majority of the control voters was lost for good: name the lost voters'
    /// processes in `assert_dead`. An explicit operator call; entries the lost voters
    /// committed that this node lacks are gone.
    ///
    /// Refused with [`Error::ControlRecoveryRefused`] if gossip shows any process named,
    /// if the voters not named may still form a majority, if this node isn't a voter, or
    /// if not every node speaks protocol 2 yet. Otherwise the control group starts again
    /// under the next cluster epoch, with this node as its only voter; every id and
    /// fencing token from then on is higher than any before, so none is reused. The
    /// processes named are evicted. No lease is granted for a node-lease TTL. Every
    /// other node rejoins with a new Raft id, and repair adds voters back. Namespace
    /// records the lost voters knew are restored from what nodes held; cache partitions
    /// start empty under a new lineage.
    pub async fn force_recover_control(
        &self,
        assert_dead: &[NodeId],
    ) -> Result<ControlRecovery, Error> {
        let inner = self.inner.inner.clone();
        let dead: Vec<_> = assert_dead.iter().map(NodeId::process).collect();
        let record = self
            .inner
            .host
            .handle
            .spawn(async move { inner.control.force_recover(&dead).await })
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        Ok(ControlRecovery {
            cluster_epoch: record.cluster_epoch,
            index: record.index,
        })
    }

    /// The wire protocol version the cluster speaks, as this node last saw it. The
    /// control leader raises it to the highest every member speaks: after a rolling
    /// upgrade, once the last node runs the new version.
    pub fn active_proto(&self) -> u16 {
        self.inner.inner.control.active_proto()
    }

    /// Run `f` on the node's runtime; dropping the returned future cancels it.
    #[cfg(any(feature = "cache", feature = "kv", feature = "volumes"))]
    async fn on_runtime<R: Send + 'static>(
        &self,
        f: impl Future<Output = R> + Send + 'static,
    ) -> Result<R, Error> {
        let mut task = AbortOnDrop(self.inner.host.handle.spawn(f));
        (&mut task.0)
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))
    }

    /// Leave the cluster. With the cache, this node's partition copies move to other nodes
    /// first; with the store, its namespace replicas do. If this node is a control voter, another node takes its place next (a leader
    /// hands its leadership over before that); then the node lease ends. With
    /// notifications, its subscriptions end with [`Error::Shutdown`] and every peer
    /// forgets them, and the notifications it holds are dropped. Last, the node tells a
    /// few peers it is leaving and stops gossiping.
    ///
    /// Fails with [`Error::NoReplacementTarget`] if no node takes over within the
    /// builder's `leave_timeout`; the node is still running then. See
    /// [`leave_with`](Self::leave_with) to leave anyway.
    pub async fn leave(&self) -> Result<(), Error> {
        self.leave_with(LeaveOptions::default()).await
    }

    /// [`leave`](Self::leave), with options.
    pub async fn leave_with(&self, options: LeaveOptions) -> Result<(), Error> {
        let inner = self.inner.inner.clone();
        let timeout = self.inner.leave_timeout;
        // The control group's timers run on the node's own runtime.
        self.inner
            .host
            .handle
            .spawn(async move {
                #[cfg(feature = "cache")]
                if let Some(cache) = &inner.cache {
                    match cache.drain(timeout).await {
                        Ok(()) => {}
                        // Leave anyway: its partitions fail over once it is gone.
                        Err(_) if options.shrink => {}
                        Err(quorumfs_cache::CacheError::Timeout) => {
                            return Err(Error::NoReplacementTarget);
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                #[cfg(any(feature = "kv", feature = "volumes"))]
                if let Some(store) = &inner.store {
                    match store.drain(options.shrink, timeout).await {
                        Ok(()) => {}
                        // Leave anyway: its replicas are replaced once it is gone.
                        Err(_) if options.shrink => {}
                        Err(e) => return Err(e.into()),
                    }
                }
                inner.control.leave(options.shrink, timeout).await?;
                // Tell every peer this node's subscriptions are gone, end them, and drop
                // the notifications it holds: nothing is handed off.
                #[cfg(feature = "notifications")]
                if let Some(notify) = &inner.notify {
                    notify.leave().await;
                }
                inner.membership.leave().await?;
                #[cfg(feature = "cache")]
                if let Some(cache) = &inner.cache {
                    cache.abort();
                }
                #[cfg(any(feature = "kv", feature = "volumes"))]
                if let Some(store) = &inner.store {
                    store.abort();
                }
                Ok::<_, Error>(())
            })
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))?
    }
}
