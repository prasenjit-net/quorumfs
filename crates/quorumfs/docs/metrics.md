The metrics quorumfs records, and how to export them.

quorumfs records through the [`metrics`](https://docs.rs/metrics) facade. It records
nothing until the app installs a recorder, for example the Prometheus exporter:

```rust,ignore
// metrics-exporter-prometheus: serve the metrics on http://0.0.0.0:9000/metrics.
metrics_exporter_prometheus::PrometheusBuilder::new()
    .with_http_listener(([0, 0, 0, 0], 9000))
    .install()?;
let cluster = quorumfs::Cluster::builder() /* ... */ .join().await?;
```

Install the recorder before starting the cluster: some counters are registered when a
node starts.

# Events

Counted where they happen, once per event across the cluster, so sums over nodes are
exact.

| Metric | Type | Labels | Counts |
| --- | --- | --- | --- |
| `quorumfs_raft_elections_total` | counter | `group`: `control` or `namespace` | Elections, by the node that stood. Steady growth means unstable leadership: overloaded nodes, a flaky network, or a runtime that starves quorumfs (see [`Runtime`](crate::Runtime)). |
| `quorumfs_lease_renewals_total` | counter | `lease`: `node` or `named`; `result`: `ok` or `failed` | Renewals of this node's node lease and of the leases it holds. Failures come before lost leases. |
| `quorumfs_leases_lost_total` | counter | | Leases a holder lost: they lapsed before a renewal, or the control leader refused one. |
| `quorumfs_fenced_writes_rejected_total` | counter | `kind`: `kv` or `volume` | Fenced writes refused because a newer holder of the lease had written. Each is a former leader acting late: a sign of pauses longer than the lease margin. |
| `quorumfs_cache_reads_total` | counter | `cache`; `result`: `hit` or `miss` | Reads of a cache's primary copies: whether the key was there. The hit ratio is `hit / (hit + miss)`. |
| `quorumfs_near_cache_reads_total` | counter | `cache`; `result`: `hit` or `miss` | Reads of a near cache: served locally (`hit`), or sent to the primary (`miss`, also counted in `quorumfs_cache_reads_total`). |
| `quorumfs_cache_evictions_total` | counter | `cache` | Entries a primary evicted to make room for a write. |
| `quorumfs_cache_failovers_total` | counter | | Partitions whose primary died, handed to an in-sync backup. |
| `quorumfs_cache_in_sync_shrinks_total` | counter | | Backups a primary dropped from a partition's in-sync set for falling behind (`backup_timeout`). |
| `quorumfs_notifications_published_total` | counter | `delivery`: `one_to_one` or `one_to_many` | Notifications published on this node. |
| `quorumfs_notifications_delivered_total` | counter | `delivery`; `result`: `accepted`, `refused`, `not_sent` or `unknown` | Offers of a notification to a subscription, by the publisher: taken into its buffer, refused (full, ended, or out of order), never sent, or sent with no answer (a lost response or a timeout). An `unknown` one-to-one notification is never offered again, so it may be lost. |
| `quorumfs_notifications_expired_total` | counter | `delivery` | Notifications whose TTL ended on their publisher: a one-to-one one that no subscription took, or a one-to-many one at the end of its life. |
| `quorumfs_notifications_dropped_total` | counter | `reason`: `full`, `ended` or `expired` | Notifications a subscriber's buffer dropped: the oldest one-to-many notification, for a newer one when full; everything buffered, when the subscription ended; or one whose TTL ended before `recv`. |

# Sampled every second

| Metric | Type | Labels | Value |
| --- | --- | --- | --- |
| `quorumfs_memory_bytes` | gauge | `pool`: `store` or `cache`; `kind`: `budget`, `reserved` or `used` | This node's memory: its budget, what placement reserved on it, and what its data uses. |
| `quorumfs_under_replicated` | gauge | `kind`: `namespace` or `partition` | Namespaces (KV and volumes) and cache partitions with fewer healthy copies than they need. |
| `quorumfs_under_replicated_seconds` | gauge | `kind` | How long the longest-standing one has been under-replicated. Alert when this stays up: repair isn't happening. |
| `quorumfs_repair_duration_seconds` | histogram | `kind` | How long each one was under-replicated, recorded when it is whole again. |
| `quorumfs_notifications_held_bytes` | gauge | | Bytes of notifications this node holds as a publisher, against its `notification_memory`. Publishing fails with `Overloaded` when it is full. |
| `quorumfs_notifications_subscriptions` | gauge | | Subscriptions open on this node. |

Only the control leader reports the under-replication metrics: every node sees the same
tables, so the others report zero. Sum or max over nodes; both work. After the control
leadership moves, the new leader times from its first sample. A repair is timed from the
first sample that finds the namespace or partition short to the first that finds it whole,
so one that starts and ends between two samples isn't recorded.

[`Cluster::health`](crate::Cluster::health) lists the under-replicated namespaces and
partitions by name, on every node.

# Labels

Label values are bounded: extension and pool names, results, and cache names. Namespace
names and notification names don't appear in labels.
