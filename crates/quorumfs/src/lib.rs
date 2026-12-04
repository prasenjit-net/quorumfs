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
//! This crate is a skeleton (milestone M0); see `DESIGN.md` in the repository.

// Dependencies this crate builds on; they gain real uses in later milestones.
#[cfg(feature = "cache")]
use quorumfs_cache as _;
use quorumfs_control as _;
#[cfg(feature = "kv")]
use quorumfs_kv as _;
use quorumfs_membership as _;
#[cfg(any(feature = "kv", feature = "volumes"))]
use quorumfs_store as _;
use quorumfs_transport as _;
#[cfg(feature = "volumes")]
use quorumfs_volume as _;
