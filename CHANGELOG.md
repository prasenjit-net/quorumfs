# Changelog

All notable changes to quorumfs are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Before 1.0, a minor version may break the
API. Every crate in the workspace shares one version.

Add a line under **Unreleased** in each pull request that changes behaviour or the
public API. The release process (`RELEASING.md`) turns the heading into the version.

## [Unreleased]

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
[0.1.1]: https://github.com/prasenjit-net/quorumfs/releases/tag/v0.1.1
