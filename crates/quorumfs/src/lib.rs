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
//! | `k8s` | Kubernetes API discovery. |
//! | `mdns` | LAN discovery. |
//! | `dev-insecure` | Self-signed TLS for local development. |
//!
//! Default features are empty, so a plain dependency builds the core only. A feature
//! only makes an extension available; the cluster's profile is chosen at run time.
//!
//! Status: milestone M10. The core is complete (membership, the control group, node
//! leases, and leases with fencing tokens), and so are the three extensions:
//!
//! - The cache, enabled with `.with(Extension::Cache)` and the `cache` feature:
//!   partitions, replication, failover, rebalancing, hand-off on `leave()`, and near
//!   caches.
//! - The key-value store, enabled with `.with(Extension::Kv)` and the `kv` feature:
//!   replicated namespaces placed across zones and used from any node, with conditional
//!   writes, transactions, writes fenced by a lease, ranges, watches and three read modes.
//! - Volumes, enabled with `.with(Extension::Volumes)` and the `volumes` feature: replicated
//!   files with path rules, conditional and fenced writes, appends, atomic renames,
//!   listings and watches. KV namespaces and volumes share the node's `store_memory`.
//!
//! In both stores, lost replicas are replaced, `leave()` hands replicas off, and
//! `force_recover` restarts a namespace that lost its majority. With a snapshot sink,
//! namespaces survive a restart of the whole cluster. `force_recover_control` restarts a
//! control group that lost its majority, and nodes can be upgraded one at a time: the
//! cluster speaks the newest protocol version every node does. Production hardening comes
//! next (see `DESIGN.md` in the repository).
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

#[cfg(feature = "cache")]
mod cache;
mod cluster;
mod error;
mod event;
#[cfg(feature = "kv")]
mod kv;
mod lease;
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
pub use quorumfs_membership::{Discovery, Extension, Member, NodeId, NodeMeta, ProcessId, Profile};
pub use quorumfs_transport::TlsConfig;
pub use runtime::Runtime;
#[cfg(any(feature = "kv", feature = "volumes"))]
pub use store::{DirSink, ReadMode, Recovery, SnapshotSink, Version};
#[cfg(feature = "volumes")]
pub use volume::{FileContent, FsEvent, FsWatch, Volume, VolumeConfig};
