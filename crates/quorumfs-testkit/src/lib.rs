//! Test support for quorumfs.
//!
//! - [`SimNetwork`]: a seeded in-memory network for datagrams ([`SimSocket`]) and requests
//!   ([`SimTransport`]), with drops, delays, duplicates, reordering, partitions and pauses.
//! - [`SimClock`]: per-host clocks with drift, wall-clock steps and process pauses.
//! - [`History`]: a recorder of invocations and results for invariant checks.
//! - [`SimCluster`]: N membership nodes on one simulated network.
//! - [`NotifyLog`]: publishes and receipts of notifications, with their checkers.
//! - [`TestCa`]: throwaway certificates for real-network QUIC tests.
//! - [`seed`]: fixed seeds, or seeds varied by `QUORUMFS_SEED` for nightly runs.
//!
//! Everything runs on tokio timers, so tests use paused time
//! (`#[tokio::test(start_paused = true)]`): simulated minutes pass in milliseconds.

mod clock;
mod cluster;
mod history;
mod metrics;
mod net;
mod notify;
mod rng;
mod seed;
mod tls;

pub use clock::{SIM_EPOCH_MS, SimClock};
pub use cluster::{ClusterOptions, DATA_PORT, GOSSIP_PORT, SIM_GOSSIP_KEY, SimCluster, SimNode};
pub use history::{Call, Entry, History};
pub use metrics::Metrics;
pub use net::{Faults, SimNetwork, SimSocket, SimTransport};
pub use notify::{NotifyLog, Published, Receipt};
pub use seed::{SEED_VAR, seed};
pub use tls::{NodePem, TestCa};
