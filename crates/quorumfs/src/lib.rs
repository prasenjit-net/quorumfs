//! quorumfs: an embeddable clustering core with optional extensions.
//!
//! Every app gets the core: discovery, SWIM membership, a control group, node leases
//! and named leases with fencing tokens. Cargo features add extensions:
//!
//! | Feature | Adds |
//! | --- | --- |
//! | `kv` | Replicated key-value namespaces. |
//! | `volumes` | Replicated volumes with a file API. |
//! | `cache` | A partitioned in-memory cache with an optional near cache. |
//! | `notifications` | Small, best-effort notifications between nodes, one-to-one or one-to-many, to subscriptions that filter on attributes. Not part of the profile: each node turns them on with [`ClusterBuilder::notification_memory`]. |
//! | `certs` | `ClusterCa`: a cluster CA that issues node certificates, for deployments without a PKI of their own. |
//! | `dev-insecure` | Self-signed TLS for local development. |
//! | `k8s`, `mdns` | Reserved for Kubernetes API and LAN discovery; they add nothing yet. Use [`Discovery::Dns`] with a headless service on Kubernetes. |
//!
//! Default features are empty, so a plain dependency builds the core only. A feature
//! only makes an extension available: each node adds it to its profile with
//! [`ClusterBuilder::with`], and every node of a cluster runs the same profile.
//! [`guide::choosing_extensions`] compares them and shows how to size their memory.
//!
//! # Where to start
//!
//! - [`Cluster::builder`] configures a node; the first node of a cluster calls
//!   [`bootstrap`](ClusterBuilder::bootstrap), every other one
//!   [`join`](ClusterBuilder::join).
//! - [`Cluster::lead`] makes this process the leader of a name, with a [`FencingToken`]
//!   that external systems can check.
//! - With the extensions: `Cluster::kv`, `Cluster::volume` and `Cluster::cache` create or
//!   open a store, usable from any node.
//! - With `notifications`: `Cluster::notifications` publishes to a name and subscribes to
//!   it.
//! - [`Cluster::health`] is a readiness probe and reports under-replicated namespaces and
//!   partitions. [`Cluster::leave`] hands this node's duties to others before it stops.
//! - [`guide::metrics`] lists the metrics quorumfs records through the `metrics` crate.
//!
//! # Guarantees
//!
//! KV namespaces and volumes keep every acknowledged write while a majority of their
//! replicas lives, repair lost replicas on their own, and with a snapshot sink survive a
//! restart of the whole cluster. Caches keep a write while one in-sync copy of its
//! partition lives. Lease tokens and Raft ids are never reused, even across forced
//! recovery. Nodes upgrade one at a time: the cluster speaks the newest protocol version
//! every node does. `DESIGN.md` in the repository states every guarantee and the timing
//! assumptions they rest on.
//!
//! ```no_run
//! # async fn run(key: Vec<u8>, tls: quorumfs::TlsConfig) -> Result<(), quorumfs::Error> {
//! use quorumfs::{Cluster, ClusterEvent, Discovery};
//!
//! let cluster = Cluster::builder()
//!     .cluster_id("myapp")
//!     .gossip_key(key)                                  // HMAC key for gossip
//!     .tls(tls)                                         // mutual TLS for QUIC
//!     .gossip_bind("0.0.0.0:7946")
//!     .gossip_advertise("10.0.0.5:7946")
//!     .data_bind("0.0.0.0:7947")
//!     .data_advertise("10.0.0.5:7947")
//!     .discovery(Discovery::Dns("myapp.svc.cluster.local".into()))
//!     .tag("zone", "us-west-2a")
//!     .join()
//!     .await?;
//!
//! let mut events = cluster.events();
//! while let Some(event) = events.next().await {
//!     if let ClusterEvent::NodeDown(node) = event {
//!         println!("{node} is down");
//!     }
//! }
//! # Ok(()) }
//! ```

// Laying out the extensions' async calls (`Kv::get`, say) goes deeper than the default
// query limit of 128 on some compilers: Rust 1.99 fails to build any extension feature.
#![recursion_limit = "256"]

#[cfg(feature = "cache")]
mod cache;
mod cluster;
mod error;
mod event;
pub mod guide;
#[cfg(feature = "kv")]
mod kv;
mod lease;
#[cfg(feature = "notifications")]
mod notify;
mod observe;
mod runtime;
#[cfg(any(feature = "kv", feature = "volumes"))]
mod store;
#[cfg(feature = "volumes")]
mod volume;

#[cfg(feature = "cache")]
pub use cache::{Cache, CacheConfig, CacheEntry, CacheRead, CacheVersion, NearCache};
pub use cluster::{
    Cluster, ClusterBuilder, ControlRecovery, DEFAULT_LEASE_TTL, Health, LeaveOptions,
    MAX_LEASE_NAME,
};
pub use error::Error;
pub use event::{ClusterEvent, Events};
#[cfg(feature = "kv")]
pub use kv::{
    Cmp, Compare, Kv, KvConfig, KvEntry, KvEvent, KvPage, KvWatch, Op, OpResult, Txn, TxnResult,
};
pub use lease::{FencingToken, Lease};
#[cfg(feature = "notifications")]
pub use notify::{
    Delivery, Filter, Notification, NotificationId, Notifications, Received, Subscription,
};
pub use quorumfs_membership::{Discovery, Extension, Member, NodeId, NodeMeta, ProcessId, Profile};
pub use quorumfs_transport::TlsConfig;
#[cfg(feature = "certs")]
pub use quorumfs_transport::{ClusterCa, NodeCert};
pub use runtime::Runtime;
#[cfg(any(feature = "kv", feature = "volumes"))]
pub use store::{DirSink, ReadMode, Recovery, SnapshotSink, Version};
#[cfg(feature = "volumes")]
pub use volume::{FileContent, FsEvent, FsWatch, Volume, VolumeConfig};
