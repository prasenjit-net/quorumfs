use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;

use quorumfs_membership::{
    Discovery, Member, Membership, MembershipConfig, NodeId, NodeMeta, Profile,
};
use quorumfs_transport::{
    DatagramSocket, QuicTransport, SystemClock, TlsConfig, Transport, UdpDatagrams,
};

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
        }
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

    /// Join an existing cluster through the seeds from [`ClusterBuilder::discovery`], and
    /// wait until a peer knows this node. Seeds are retried every second, so this waits as
    /// long as no seed answers: wrap it in a timeout if that matters.
    pub async fn join(self) -> Result<Cluster, Error> {
        if self.discovery == Discovery::None {
            return Err(Error::Config(
                "join() needs discovery to find seeds; start the first node with bootstrap()"
                    .into(),
            ));
        }
        let cluster = self.start().await?;
        cluster.inner.membership.joined().await?;
        Ok(cluster)
    }

    /// Start the first node of a new cluster. It doesn't wait for peers; others join it.
    ///
    /// Call this on exactly one node. With discovery set, it also announces itself to the
    /// seeds, so a list of every node's address works for all of them.
    pub async fn bootstrap(self) -> Result<Cluster, Error> {
        self.start().await
    }

    async fn start(self) -> Result<Cluster, Error> {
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

        let host = Arc::new(RuntimeHost::new(&self.runtime)?);
        // Sockets belong to the runtime that drives them, so bind them on it.
        let (membership, transport) = host
            .handle
            .spawn(async move {
                let transport = QuicTransport::bind(data_bind, &tls).await?;
                let data_addr = advertised("data", data_advertise, transport.local_addr())?;
                let socket = UdpDatagrams::bind(gossip_bind).await?;
                let gossip_addr = advertised("gossip", gossip_advertise, socket.local_addr())?;

                let mut meta = NodeMeta::new(data_addr, Profile::CORE);
                meta.tags = tags;
                let mut config = MembershipConfig::new(cluster_id, gossip_key, gossip_addr, meta);
                config.discovery = discovery;
                let membership =
                    Membership::start(socket, Arc::new(SystemClock::new()), config).await?;
                Ok::<_, Error>((membership, transport))
            })
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        Ok(Cluster {
            inner: Arc::new(Inner {
                membership,
                transport,
                _host: host,
            }),
        })
    }
}

/// A running node: this app instance's handle to the cluster.
///
/// Cheap to clone; clones share the node. Dropping the last clone stops the node without
/// leaving, which peers see as a crash; call [`Cluster::leave`] to go cleanly.
#[derive(Clone, Debug)]
pub struct Cluster {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    // Field order is drop order: stop the tasks, then the runtime under them.
    membership: Membership,
    transport: QuicTransport,
    _host: Arc<RuntimeHost>,
}

impl Cluster {
    /// Start configuring a node.
    pub fn builder() -> ClusterBuilder {
        ClusterBuilder::new()
    }

    /// This node's identity. Its address is the advertised gossip address.
    pub fn local_node(&self) -> NodeId {
        self.inner.membership.local_id()
    }

    /// The advertised address of this node's QUIC transport.
    pub fn data_addr(&self) -> SocketAddr {
        self.inner.transport.local_addr()
    }

    /// The live peers this node knows of, with their metadata once received.
    pub fn members(&self) -> Vec<Member> {
        self.inner.membership.members()
    }

    /// Subscribe to membership events from now on.
    pub fn events(&self) -> Events {
        Events::new(self.inner.membership.subscribe())
    }

    /// Leave the cluster: tell a few peers, then stop gossiping. Later releases also hand
    /// off this node's duties first.
    pub async fn leave(&self) -> Result<(), Error> {
        Ok(self.inner.membership.leave().await?)
    }
}
