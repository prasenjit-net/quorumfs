# quorumfs

[![crates.io](https://img.shields.io/crates/v/quorumfs.svg)](https://crates.io/crates/quorumfs)
[![docs.rs](https://img.shields.io/docsrs/quorumfs)](https://docs.rs/quorumfs)
[![CI](https://github.com/prasenjit-net/quorumfs/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/prasenjit-net/quorumfs/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![MSRV 1.88](https://img.shields.io/badge/rustc-1.88+-orange.svg)](https://github.com/prasenjit-net/quorumfs/blob/main/Cargo.toml)

Embeddable clustering for Rust apps. Link one crate, and your app's instances find each
other, elect leaders with fencing tokens, and, if you want, share replicated key-value
data, files and a distributed cache, and send each other notifications. No external
servers to run.

> **Status: early release.** Every milestone of [`DESIGN.md`](https://github.com/prasenjit-net/quorumfs/blob/main/DESIGN.md) (M0–M12) is done.
> Until 1.0, expect the API to change between minor versions.

![The clustering core with three optional extensions](https://raw.githubusercontent.com/prasenjit-net/quorumfs/main/docs/diagrams/01-core-and-extensions.svg)

## What you get

Every app gets the **core**:

- **Discovery and membership:** nodes find each other from seeds (a static list or DNS)
  and track each other with SWIM gossip ([Foca](https://github.com/caio/foca)).
- **A control group:** a Raft group ([openraft](https://github.com/databendlabs/openraft))
  of three voters that repairs itself when nodes fail or leave.
- **Leases with fencing tokens:** `cluster.lead("name")` makes this process the leader
  of `name`. Every grant carries a token higher than any before it, even across forced
  recovery, so external systems can turn away a stale leader.

Cargo features add **extensions**, chosen per cluster at bootstrap, and notifications, turned
on per node:

| Feature | Adds |
| --- | --- |
| `kv` | Replicated key-value namespaces: versions, compare-and-set, transactions, ranges, watches, lease-fenced writes, three read modes. |
| `volumes` | Replicated volumes with a small file API: write, read, append, rename, delete, list, watch, conditional and fenced writes. |
| `cache` | A partitioned in-memory cache: per-cache replicas, TTLs, eviction, compare-and-set, and an optional near cache on every node. |
| `notifications` | Best-effort notifications between nodes: one-to-one (work for one subscriber) or one-to-many, with a TTL and attribute filters. Per node, not part of the profile. |
| `certs` | `ClusterCa`: a cluster CA that issues node certificates, for clusters without a PKI of their own. |
| `dev-insecure` | Self-signed TLS, for local development only. |

KV namespaces and volumes share one engine: each namespace is its own Raft group, held
whole in memory on each replica and placed across zones. The cache doesn't use
consensus per write: each partition's primary copies writes to its backups.

Default features are empty, so a plain dependency builds the core only. The `k8s` and
`mdns` features are reserved for Kubernetes API and LAN discovery and add nothing yet:
on Kubernetes, use `Discovery::Dns` with a headless service.

## Durability in one paragraph

Data lives in memory. A namespace keeps every acknowledged write while a majority of
its replicas stays alive. Lost replicas are replaced automatically, and `leave()` hands
them off first. If every replica is lost at once, as in a full restart, the data is gone
unless a **snapshot sink** is configured. With a sink, namespaces come back, losing only
the writes after the last copy. Caches never touch disk. `DESIGN.md` covers the
failure semantics in full.

## Quick start

```toml
[dependencies]
quorumfs = { version = "0.2", features = ["kv"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Every node runs the same code. Start the first with `bootstrap()`, the rest with `join()`:

```rust,no_run
use quorumfs::{Cluster, Discovery, Extension, KvConfig, TlsConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Mutual TLS: this node's certificate and key, signed by the cluster's CA.
    let tls = TlsConfig::from_pem(
        std::fs::read("node.crt")?,
        std::fs::read("node.key")?,
        std::fs::read("ca.crt")?,
    )?;
    let cluster = Cluster::builder()
        .cluster_id("myapp")
        .gossip_key(std::env::var("GOSSIP_KEY")?.into_bytes()) // 32 bytes, shared
        .tls(tls)
        .gossip_bind("0.0.0.0:7946")
        .gossip_advertise("10.0.0.5:7946")
        .data_bind("0.0.0.0:7947")
        .data_advertise("10.0.0.5:7947")
        .discovery(Discovery::Dns("myapp.svc.cluster.local".into()))
        .tag("zone", "us-west-2a")
        .with(Extension::Kv)
        .store_memory(256 << 20)
        .join() // `bootstrap()` on the first node
        .await?;

    // Leader election with a fencing token.
    let lease = cluster.lead("nightly-report").await?;
    println!("leading with token {}", lease.fencing_token());

    // A replicated KV namespace with three replicas, usable from any node.
    let config = cluster.kv("config", KvConfig::new(16 << 20).replicas(3)).await?;
    let version = config.put("feature/dark-mode", "on").await?;
    let entry = config.get("feature/dark-mode").await?;
    assert_eq!(entry.map(|e| e.version), Some(version));

    cluster.leave().await?; // hand duties to other nodes first
    Ok(())
}
```

## Examples

Each example runs a small cluster on localhost:

```sh
cargo run -p quorumfs --example leader-job --features certs          # leases and fencing tokens
cargo run -p quorumfs --example config-store --features kv,certs     # KV with watches, CAS, transactions
cargo run -p quorumfs --example session-cache --features cache,certs # cache with near cache and TTLs
cargo run -p quorumfs --example three-nodes --all-features           # KV, volumes and a cache together
cargo run -p quorumfs --example work-hints --features notifications,certs # jobs and hints as notifications
```

Every node needs a certificate from the cluster's CA. Without a PKI of your own, the
`gen-certs` example makes a CA and node certificates for `TlsConfig::from_pem`:

```sh
cargo run -p quorumfs --example gen-certs --features certs -- ./certs 3
```

[`quorumfs::guide`](https://docs.rs/quorumfs/latest/quorumfs/guide/) helps choose
extensions and size their memory, and lists the metrics.

## Operations

- **Readiness and alerts:** `cluster.health()` is ready once the node holds a node lease,
  and lists under-replicated namespaces and cache partitions on every node.
- **Metrics:** quorumfs records elections, lease renewals, memory, repairs, rejected
  fenced writes and cache hit ratios through the [`metrics`](https://docs.rs/metrics)
  crate. Install any recorder, such as the Prometheus exporter, to export them.
- **Leaving:** `cluster.leave()` hands this node's control seat, namespace replicas and
  cache partitions to other nodes before it stops.
- **A namespace lost its majority:** `cluster.force_recover(name)` starts it again from the
  most up-to-date surviving replica.
- **The control group lost its majority:** `cluster.force_recover_control(assert_dead)`
  on a surviving voter starts it again under a new epoch. No id or token is ever reused.
- **Full restart:** with `ClusterBuilder::snapshot_sink(DirSink::new(dir)?)`, `bootstrap()`
  restores every namespace from the sink.
- **Upgrades:** nodes upgrade one at a time. The cluster switches to a newer protocol
  version only once every node speaks it.
- **Deploying:** [`deploy/`](deploy/README.md) has a Dockerfile, a Docker Compose file and
  a Kubernetes StatefulSet for a small demo app, with notes on how each setting fits
  quorumfs.

## Design

[`DESIGN.md`](https://github.com/prasenjit-net/quorumfs/blob/main/DESIGN.md) is the source of truth: the architecture, every protocol,
failure semantics per extension, the milestones and the testing strategy. The diagrams
in [`docs/diagrams`](https://github.com/prasenjit-net/quorumfs/tree/main/docs/diagrams) illustrate it.

Correctness is tested in a deterministic simulation (`quorumfs-testkit`): whole clusters
run on a simulated network under paused time, with crashes, pauses and partitions. The
tests check linearizability, model-based properties, and never reusing an id or token.

## For coding agents

[`llms.txt`](https://github.com/prasenjit-net/quorumfs/blob/main/llms.txt) indexes the docs
for LLMs and coding agents.
[`llms-full.txt`](https://github.com/prasenjit-net/quorumfs/blob/main/llms-full.txt) is the
whole public API in one file, with defaults, errors, patterns and pitfalls, for agents
writing code that uses quorumfs. [`AGENTS.md`](https://github.com/prasenjit-net/quorumfs/blob/main/AGENTS.md)
is for agents working on this repository.

## Contributing

See [CONTRIBUTING.md](https://github.com/prasenjit-net/quorumfs/blob/main/CONTRIBUTING.md). Security issues: see [SECURITY.md](https://github.com/prasenjit-net/quorumfs/blob/main/SECURITY.md).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/prasenjit-net/quorumfs/blob/main/LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](https://github.com/prasenjit-net/quorumfs/blob/main/LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for
inclusion in the work by you, as defined in the Apache-2.0 license, shall be dual
licensed as above, without any additional terms or conditions.
