# Changelog

All notable changes to quorumfs are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Before 1.0, a minor version may break the
API. Every crate in the workspace shares one version.

Add a line under **Unreleased** in each pull request that changes behaviour or the
public API. The release process (`RELEASING.md`) turns the heading into the version.

## [Unreleased]

## [0.2.2] - 2026-12-10

### Added

- `notifications` feature: best-effort notifications between nodes, through
  `Cluster::notifications()`. A one-to-one notification goes to exactly one matching
  subscription, for handing out work. A one-to-many notification goes to every matching
  subscription, including later ones, until its TTL ends. Delivery is at most once, with
  attribute filters (`Filter`), TTLs up to an hour and payloads up to 64 KiB. Each node
  turns notifications on for itself with `ClusterBuilder::notification_memory`; they are
  not part of the profile. New `Error::Overloaded`, metrics `quorumfs_notifications_*`,
  and a `work-hints` example. The engine is the new `quorumfs-notify` crate.

### Changed

- The transport tells a request that was never fully sent (`TransportError::Unreachable`,
  now also when the deadline passes before it is sent) from one whose response was lost
  (the new `TransportError::Lost`), which notifications need. Both reach apps only inside
  `Error::Transport`.

### Fixed

- A QUIC request whose deadline passed while it was still being written is reset instead
  of finished, so the peer never handles a request cut short.

## [0.2.1] - 2026-12-07

### Added

- A deployment kit in `deploy/`: a Dockerfile, a Docker Compose file and a Kubernetes
  StatefulSet for a demo node (`quorumfs-demo`, not published) with `/healthz`, `/readyz`,
  `/metrics` and a KV API. CI builds the image and runs both setups.
- `certs` feature: `ClusterCa` makes a cluster CA, loads it back from PEM and issues node
  certificates with the shared server name, so clusters without a PKI need no other tools.
  The new `gen-certs` example writes a CA and node certificate files.
- Documentation for coding agents: `llms.txt` (an index for LLMs), `llms-full.txt` (the
  whole public API in one file, with patterns and pitfalls) and `AGENTS.md` (how to work on
  the repository). CI compiles the code in `llms-full.txt` (`ci/check-llms.sh`).

### Changed

- The examples use `ClusterCa` instead of the unpublished testkit, so they can be copied
  into apps; run them with the `certs` feature (see the README).
- The `k8s` and `mdns` features are documented as reserved: they add nothing yet.
- The facade pins its internal crates exactly (`=0.2.x`), so a `quorumfs` release always
  builds with the internal crates it was released with.

### Fixed

- A new KV namespace or volume could never form, or replace a lost replica, if the
  replica that started its Raft group stopped before reaching the others. Once the lost
  replica is being replaced, the next one starts the group instead.
- Two processes could hold the same lease at once:
  - a new control leader could serve a `lead` request before it had set up its lease
    table, judge the held lease expired, and grant it again at once;
  - a late `release()` of an old token (a retry whose first reply was lost) erased the
    current holder's renewals on the leader, which then granted the lease again a TTL
    after its grant even though its holder had kept renewing it.
- Building with any extension feature failed on Rust 1.99 ("queries overflow the depth
  limit"). The facade raises its recursion limit to 256.
- `quorumfs_raft_elections_total` missed a group's first election when the node was busy
  enough that the election finished before its metrics watcher first ran.

## [0.2.0] - 2026-12-05

### Added

- Metrics through the `metrics` crate: elections, lease renewals and losses, memory
  budget, reservations and use, under-replication and repair durations, rejected fenced
  writes, cache and near-cache hits and misses, evictions, failovers and in-sync shrinks.
  The `quorumfs::guide::metrics` page lists them.
- `Health` lists under-replicated namespaces and cache partitions.
- `quorumfs::guide`: pages on choosing extensions and on metrics.
- The `three-nodes` example: KV, volumes and a cache in one cluster.

### Changed

- Dependencies: postcard 1.2, hmac 0.13, sha2 0.11 and rcgen 0.14.

## [0.1.1] - 2026-12-05

### Added

- Membership and discovery: SWIM gossip with Foca, seeds from a static list or DNS, node
  tags and zones.
- Mutual-TLS transport over QUIC, plus a `dev-insecure` feature for local development.
- A self-repairing control group (Raft, three voters) with leases and fencing tokens:
  `Cluster::lead`.
- `kv` feature: replicated key-value namespaces with versions, compare-and-set,
  transactions, ranges, watches, lease-fenced writes and three read modes.
- `volumes` feature: replicated volumes with a small file API.
- `cache` feature: a partitioned in-memory cache with per-cache replicas, TTLs, eviction,
  compare-and-set and an optional near cache.
- Durability: snapshot sinks (`DirSink`) restore namespaces after a full restart;
  `force_recover` and `force_recover_control` recover from a lost majority.
- Rolling upgrades: the cluster switches to a newer protocol version only once every
  node speaks it.

<!-- next-url -->
[0.2.2]: https://github.com/prasenjit-net/quorumfs/releases/tag/v0.2.2
[0.2.1]: https://github.com/prasenjit-net/quorumfs/releases/tag/v0.2.1
[0.2.0]: https://github.com/prasenjit-net/quorumfs/releases/tag/v0.2.0
[0.1.1]: https://github.com/prasenjit-net/quorumfs/releases/tag/v0.1.1
