Which parts of quorumfs an app needs, and how to switch them on.

Every node runs the **core**. Extensions add replicated data on top of it. Pick them per
cluster: every node of a cluster must run the same set, its **profile**.

# What each part is for

| You need | Use | Feature |
| --- | --- | --- |
| Membership events, a leader for a job, fencing tokens for external systems | the core: [`Cluster::lead`](crate::Cluster::lead), [`Cluster::events`](crate::Cluster::events) | none |
| Small, important state: config, feature flags, job queues, coordination | KV namespaces: [`Kv`](crate::Cluster::kv) | `kv` |
| Files: uploads, reports, append-only logs, blobs up to a few MiB per write | volumes: [`Volume`](crate::Cluster::volume) | `volumes` |
| Fast shared reads of data you can rebuild: sessions, computed results, rate limits | the cache: [`Cache`](crate::Cluster::cache) | `cache` |
| Telling other nodes something now: work for one of them, hints for all | notifications: [`Notifications`](crate::Cluster::notifications) | `notifications` |

A plain dependency builds the core only. A cluster can run any combination of the three
extensions. Notifications aren't an extension: they hold no replicated state, and each
node turns them on for itself with
[`notification_memory`](crate::ClusterBuilder::notification_memory).

# How they compare

| | KV namespaces | Volumes | Cache |
| --- | --- | --- | --- |
| Replication | Raft, per namespace | Raft, per volume | Primary copies to backups, per partition |
| Reads | Linearizable by default; also `Lease` and `Local` | Linearizable by default; also `Lease` and `Local` | From the primary, linearizable per key; also `Nearest`, and an optional near cache on every node |
| Acknowledged writes survive | Any minority of replicas failing | Any minority of replicas failing | Any copy but the last in-sync one failing |
| A full cluster restart | Loses the data, unless a snapshot sink is configured | Loses the data, unless a snapshot sink is configured | Loses the data: caches never touch disk |
| Conditional writes | Compare-and-set, transactions | `write_if` | `put_if` |
| Fenced writes (lease tokens) | Yes | Yes | No |
| Watches | Yes, by prefix | Yes, by path prefix | No; near caches are invalidated |
| Size | Whole namespace in memory on each replica | Whole volume in memory on each replica | Split into partitions across the nodes; entries evicted when full |
| Largest write | 1 MiB by default | 8 MiB by default | `max_entry_bytes` |

Rules of thumb:

- **If losing it would be an incident, use a namespace.** KV namespaces and volumes keep
  every acknowledged write while a majority of their replicas lives, and repair lost
  replicas on their own. Configure a [`SnapshotSink`](crate::SnapshotSink) if they
  must survive a restart of the whole cluster.
- **If it can be rebuilt, use the cache.** Writes are cheaper (no consensus round), and
  the cache evicts instead of refusing when full.
- **Keys or files?** Both live in the same store and share its memory budget. Use a
  volume for byte content read and written whole or appended to, and KV for structured
  values with versions, transactions and range scans.

# Watch or notification?

A KV or volume watch and a notification both tell other nodes about something. They
promise different things:

| | Watch | Notification |
| --- | --- | --- |
| Lost when | Never silently, while the namespace keeps a majority: a watcher that falls behind gets a `Resync` and re-reads | Its publisher stops before delivering it, its subscriber stops with it buffered, a response is lost, or its TTL ends |
| Delivered | To every watcher, in commit order | One-to-one: to exactly one matching subscription, at most once. One-to-many: to every matching subscription, at most once each, in publish order per publisher |
| Costs | A Raft write per change, replicated and kept | One message per subscriber, held only in the publisher's memory |
| Selects by | Key or path prefix | Name, and a filter on attributes |

Use a watch when the change itself is the state: config, a job queue that must not lose
a job. Use a notification when losing one now and then is fine and speed matters: cache
warm-up hints, work that is retried anyway, a nudge to re-read a namespace. A common
pattern keeps the state in a namespace and sends a notification to make others look
sooner.

# Switching them on

Two things are needed: the Cargo feature, which compiles the extension, and a
[`with`](crate::ClusterBuilder::with) call, which adds it to the node's profile.

```toml
[dependencies]
quorumfs = { version = "0.2", features = ["kv", "cache"] }
```

```rust,ignore
use quorumfs::{Cluster, Extension};

let cluster = Cluster::builder()
    // ... cluster id, keys, TLS, addresses, discovery ...
    .with(Extension::Kv)
    .with(Extension::Cache)
    .store_memory(4 << 30) // required with Kv or Volumes, shared by both
    .cache_memory(1 << 30) // required with Cache
    .join()
    .await?;
```

- **Features only make extensions available.** Cargo features are additive across a
  dependency graph, so another crate can turn one on. The profile changes only through
  `with`.
- **One profile per cluster.** A node whose profile differs from its cluster's can't
  join: [`join`](crate::ClusterBuilder::join) fails with
  [`Error::ProfileMismatch`](crate::Error::ProfileMismatch). Apps that need different
  profiles run separate clusters, each with its own `cluster_id`. A cluster's profile
  can't change in place: to add an extension, start a new cluster and move over
  (`DESIGN.md`, "Changing profile").
- **Calling an extension the cluster doesn't run** fails with
  [`Error::NotEnabled`](crate::Error::NotEnabled).

# Sizing memory

Each node sets aside a budget per store; placement never puts more on a node than it fits.

- **`store_memory`**: every replica a node holds reserves its namespace's `max_bytes`
  plus its log (`max_log_bytes`, by default a quarter of `max_bytes` and at least 16 MiB).
  Each node also keeps room to receive one snapshot of the largest namespace it holds.
  A three-replica, 64 MiB namespace thus takes 64 + 16 MiB on each of three nodes, plus
  the headroom.
- **`cache_memory`**: each copy of a partition reserves its share of every cache's
  `max_bytes`, and every node reserves room for each cache's near cache, if any.

Creating a namespace that too few nodes have room for fails with
[`Error::NotEnoughReplicas`](crate::Error::NotEnoughReplicas); a cache that some node
couldn't fit fails with [`Error::NotEnoughCapacity`](crate::Error::NotEnoughCapacity). The
`quorumfs_memory_bytes` [metric](crate::guide::metrics) shows each node's budget,
reservations and use.
