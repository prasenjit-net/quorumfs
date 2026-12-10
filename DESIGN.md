# quorumfs — Design Doc

Dec 9, 2026 · @PP · Revision 26 (see [Revision history](#revision-history))

## Overview

quorumfs is an embeddable Rust library built as a clustering core with optional extensions. Every app gets the core, and adds any combination of the extensions it needs:

- **Core (clustering):** an app's instances discover each other, track membership, and elect named leaders with fencing tokens. Always present.
- **Key-value store (`kv`):** replicated, RAM-backed key-value namespaces, with versions, compare-and-set, transactions, watches and fenced writes.
- **File system (`volumes`):** replicated, RAM-backed volumes with a small async file API.
- **Cache (`cache`):** distributed in-memory caches, partitioned across nodes, with configurable replicas, TTLs, eviction and an optional near cache on every node.
- **Notifications (`notifications`, since M12):** small, best-effort notifications sent to a name, one-to-one or one-to-many with a TTL, to subscriptions that filter on attributes. Unlike the three extensions, notifications are not part of the profile (see [Notifications](#notifications)).

The key-value store and the file system share one internal engine, the **store**: replicated namespaces, each one Raft group held whole on each of its replicas. A volume is a namespace with file semantics on top. The cache doesn't use the store: it splits keys into partitions spread across the cluster, and copies each write from a partition's primary to its backups without consensus per write.

A cluster's **profile** is its set of extensions, chosen when it is bootstrapped. There are eight possible profiles, from the core only to all three extensions. Every node in a cluster runs the same profile, and a node configured with a different profile is refused when it tries to join. Cargo features compile in only the extensions an app uses.

![The clustering core with three optional extensions, the store shared by kv and volumes, and example profiles](docs/diagrams/01-core-and-extensions.svg)

Nothing touches disk unless a snapshot sink is configured, and caches never do. Durability differs by extension:

- **Namespaces (KV stores and volumes)** keep every acknowledged write as long as a majority of their current voters stays alive at every moment.
  - **Repair window:** after a failure, the namespace runs one replica short until repair finishes. Repair takes `replace_after` plus the time to stream a snapshot to the new replica, and a second failure inside that window can stall a 3-replica namespace.
  - **Total loss:** losing every replica at once, for example in a full cluster restart, loses the data unless a snapshot sink is configured.
- **Caches** keep an acknowledged write as long as one in-sync copy of its partition stays alive, until the entry is overwritten, deleted, expired or evicted. A partition whose every copy is lost comes back empty.
- **Notifications** are not durable at all: each one lives only in its publisher's memory until it is delivered or its TTL ends, and is delivered at most once.

**Goals**

- Modular: the core works alone, each extension works without the others, and nothing is added to apps that don't use it.
- Embedded: a crate the app links, no external servers to run.
- Discovery: nodes find each other from seeds (static list, DNS; Kubernetes API and mDNS planned) and gossip.
- Leader election: named leases with fencing tokens that never go backwards, including across recovery.
- Key-value store: get, put, delete, ordered scans, compare-and-set, multi-key transactions, watches and lease-fenced writes, per namespace.
- File system: write, read, append, rename, delete, list, watch and conditional writes, per volume.
- Cache: get, put with TTL, compare-and-set and delete on caches partitioned across nodes, with per-cache replica count and an optional per-cache near cache.
- Notifications: publish to a name, one-to-one or one-to-many with a TTL; subscribe to a name with a filter on string attributes. Nodes with and without notifications share a cluster.
- Replicated namespaces: per-namespace replica count, write-availability floor, memory cap and read consistency, callable from any node.
- Recovery: a restarted node rejoins as a new member and receives snapshots from its peers. An operator can recover a namespace after majority loss without two copies of it accepting writes.
- Rolling upgrades between adjacent versions.

**Non-goals for v1**

- Nodes with different profiles in one cluster, or adding or removing an extension on a running cluster.
- A membership-only build without the control group: leader election needs it. Apps that only want gossip can use Foca directly.
- A public, stable plugin API for third-party extensions, replicated state machines or storage backends. The extension interfaces are internal in v1 (see [Open questions](#open-questions)).
- Namespaces larger than one node's memory: each namespace is one Raft group, held whole on each of its replicas. Data that is larger and may be lost fits a cache instead.
- Multi-version reads (reading a namespace as of an older revision), and scans that stay consistent across pages.
- Full POSIX (offset writes, locks, permissions). FUSE may come later as an adapter.
- Surviving loss of every replica at once without a snapshot sink.
- Persisting caches: no snapshot sink and no disk backup for caches.
- Read-through and write-through caching (see [Open questions](#open-questions)).
- Transactions across namespaces, or between namespaces and caches.
- Large objects: one write is at most `max_write_bytes`, and one cache entry at most `max_entry_bytes`.
- A message queue: notifications are never stored durably, acknowledged by the app or redelivered. A change feed that must not lose events is a KV or volume watch.
- Untrusted or Byzantine nodes.

**Assumptions**

- Nodes crash and restart; a restarted process has no state. Nodes are trusted.
- The network can drop, delay, duplicate and reorder messages, and partition.
- Timeouts use only monotonic clocks, whose rates differ between nodes by at most `max_clock_drift` (default 1%). Wall clocks are used only to pick incarnations and stamp gossip.
- **Safe under any process pause:** Raft commits, `Linearizable` reads, Raft ID allocation, fencing-token order, fenced writes into a namespace, retry de-duplication, and the order of cache partition epochs and versions.
- **Also assume no pause longer than `lease_margin`:** `Lease` reads, the rule that at most one node believes it holds a lease, node-lease fencing, and the rule that at most one cache primary serves each partition. Fencing tokens keep external systems and fenced namespace writes safe when this assumption breaks.

## Profiles and extensions

| | Core | `kv` | `volumes` | `cache` |
| --- | --- | --- | --- | --- |
| Cargo feature | always built | `kv` | `volumes` | `cache` |
| Builder | — | `.with(Kv)` | `.with(Volumes)` | `.with(Cache)` |
| Memory option | — | `.store_memory(bytes)` | `.store_memory(bytes)`, shared with `kv` | `.cache_memory(bytes)` |
| Handles | `Cluster`, `Lease` | `Kv` | `Volume` | `Cache` |
| Control extension | — | `Store` | `Store` | `Cache` |
| Extra crates | — | `quorumfs-store`, `quorumfs-kv`, `imbl` | `quorumfs-store`, `quorumfs-volume`, `imbl` | `quorumfs-cache`, `xxhash-rust` |

The core always includes discovery, gossip, `cluster.events()`, the control group, node leases and `cluster.lead()`.

**Choosing extensions.**

- **Selection is explicit, at run time:** each `.with(…)` call on the builder adds an extension to the node's profile. With no `.with(…)` call, the node runs the core only.
- **Features only make options available.** Cargo features are additive across the dependency graph, so another crate in the app's build may switch on `kv`, `volumes` or `cache`; the profile never changes because of that.
- **Compile only what you use:** default features are empty, so a plain dependency builds the core only. Turn on the features the profile needs, and no others. CI checks the dependency trees (see [Testing strategy](#testing-strategy)).
- **The store is shared, the APIs are not:** `kv` and `volumes` both use the store, and a node with both has one store memory budget for KV namespaces and volumes. Enabling `volumes` doesn't enable the KV API, and enabling `kv` doesn't enable volumes.

**Enforcing one profile per cluster.**

- The bootstrap node records the profile in the control group next to `cluster_id`.
- Every node advertises its profile in `NodeMeta` and in the TLS handshake of each QUIC connection, as part of its ALPN protocol ids.
- Gossip from a node with a different profile is dropped, as for a different `cluster_id`, and QUIC connections between profiles are refused. The receiver answers such gossip with a `ProfileReject` datagram, at most once a second per peer, so the sender learns why it can't join.
- `join()` returns `ProfileMismatch` when the seeds belong to a cluster with another profile. A `.bootstrap()` node that finds such a cluster also returns `ProfileMismatch` instead of joining it.
- No Raft or cache traffic ever crosses profiles.

Profiles must match exactly, not just overlap, for two reasons:

- Every node can serve every API its cluster offers.
- Every control voter applies every extension's control entries.

**Outside the profile: notifications.** Notifications are the one optional part that is not an extension, on purpose. They add nothing to the control group, and a node receives a notification only when it has registered a subscription, so a node without them never has a call it can't serve. Nodes with and without notifications therefore share a cluster: a node without them answers the notification service with `NoService`, and its peers ignore that. They can be turned on in a running cluster node by node, and `Extension::ALL` doesn't change. See [Notifications](#notifications).

**Feature flags** on the `quorumfs` facade crate:

| Feature | Default | Adds |
| --- | --- | --- |
| `kv` | off | `quorumfs-store` and `quorumfs-kv`: replicated namespaces, the KV API, snapshot sinks. |
| `volumes` | off | `quorumfs-store` and `quorumfs-volume`: replicated namespaces, the file API, snapshot sinks. |
| `cache` | off | `quorumfs-cache`: partitioned caches, near caches, the cache API. |
| `notifications` | off | `quorumfs-notify`: publish and subscribe. Not a profile extension: turned on per node with `notification_memory`. |
| `k8s` | off | Reserved: Kubernetes API discovery (`kube`). Not implemented yet; adds nothing. |
| `mdns` | off | Reserved: LAN discovery (`mdns-sd`). Not implemented yet; adds nothing. |
| `certs` | off | `ClusterCa`: a cluster CA that issues node certificates (`rcgen`). |
| `dev-insecure` | off | Self-signed TLS for local development. |

The store has no feature of its own: `kv` and `volumes` each pull it in.

## Architecture

![quorumfs node architecture: app, quorumfs API, control group with the store and cache extensions, openraft, QUIC transport and Foca](docs/diagrams/02-node-architecture.svg)

Every app instance runs the core stack, top to bottom: app → quorumfs API → control group → openraft → transport (QUIC), with Foca alongside. Each extension adds parts beside the control group:

- **Store (`kv` or `volumes`):** the namespace manager runs the Raft groups of the namespaces this node hosts, and the control leader places and repairs their replicas. The KV API and the file API are thin layers that turn calls into namespace operations.
- **Cache (`cache`):** the partition manager holds this node's copies of cache partitions, as primary or backup, and streams writes from primaries to backups over QUIC. The control leader owns the partition table. A near cache, when configured, sits in front of it on every node.

By default, quorumfs runs on its own tokio runtime (see [Runtime isolation](#runtime-isolation)).

The boundary between the core and each extension is one internal trait, `ControlExtension`. The control group holds a registry of the extensions in the cluster's profile:

- none for the core only;
- `Store` when `kv` or `volumes` is enabled;
- `Cache` when `cache` is enabled.

An extension adds its own state and entry types to the control state machine, receives membership notifications, and runs coordination duties on the control leader. The core never depends on extension code, and no extension depends on another.

**Notifications (`notifications`)** sit outside this boundary. The notification service uses only membership, to know which peers are alive, and the transport. It adds no control state, no Raft group and no `ControlExtension`.

**Write path** (KV namespaces and volumes)

1. The app calls a write, such as `kv.put(key, value)` or `vol.write(path, bytes)`, on any node. The handle turns it into a `Command { client, seq, acked, fence, op }` with a fresh sequence number.
2. If this node is not the namespace's Raft leader, the handle forwards the command to it. On a replica, the leader comes from local Raft metrics; elsewhere, from the namespace record. On a leader change or a timeout, the handle resends the same command (same `seq`) until the call's deadline.
3. The leader checks three things: it holds a valid node lease, at least `min_alive` voters have acknowledged replication within `election_timeout_max`, and the command's data is at most `max_write_bytes`. Then it appends the command and replicates it over QUIC.
4. Once a majority acknowledges, the entry commits and each replica's `NamespaceTree` applies it. Apply is deterministic. It returns the stored result for a retried command; otherwise it checks the fence, the comparisons and the quota, then applies the op.
5. The leader checks its node lease again and returns the result from apply. Watchers are notified as their replica applies the entry.

If the deadline passes without a result, the call returns `Timeout`. For writes, this means the outcome is unknown: the write may or may not have been applied.

![Write path: a command is forwarded to the namespace leader, checked, replicated over QUIC, committed by a majority and applied on every replica](docs/diagrams/03-write-path.svg)

Cache writes take a different path, without Raft: see [Cache](#cache).

## Public API sketch

The app sees these handles:

- Always: `Cluster` (membership, events, leases, operator calls) and `Lease` (leadership).
- With `kv`: `Kv` (key-value namespace).
- With `volumes`: `Volume` (files).
- With `cache`: `Cache` (partitioned cache).
- With `notifications`: `Notifications` (publish and subscribe) and `Subscription`.

Everything is async on tokio, and handles can be used from any runtime. Names below are a starting point, not final.

**Clustering** (always)

```rust
use quorumfs::{Cluster, Discovery, TlsConfig};

let cluster = Cluster::builder()
    .cluster_id("myapp")                           // gossip from other clusters is dropped
    .gossip_key(cluster_key)                       // HMAC key for gossip, ≥ 16 bytes
    .tls(TlsConfig::from_pem(cert, key, ca)?)      // mTLS for QUIC
    .gossip_bind("0.0.0.0:7946")                   // Foca over UDP
    .gossip_advertise(pod_ip_7946)                 // needed when binding 0.0.0.0
    .data_bind("0.0.0.0:7947")                     // Raft and cache traffic over QUIC
    .data_advertise(pod_ip_7947)
    .discovery(Discovery::Dns("myapp.svc.cluster.local".into()))
    .tag("zone", "us-west-2a")
    .join().await?;                                // a new cluster: .bootstrap() on exactly one node

let lease = cluster.lead("scheduler").await?;      // waits until acquired
external.put_fenced(lease.fencing_token(), job).await?;
lease.lost().await;                                // resolves if leadership is lost
lease.release().await?;

let mut members = cluster.events();                // NodeUp, NodeDown, Isolated, ...
let health = cluster.health().await;               // node lease held, control role
cluster.leave().await?;                            // hand off duties, then exit
cluster.leave_with(LeaveOptions { shrink: true }).await?; // or run a copy short if no node can take over
```

**Choosing extensions** (each behind its feature)

```rust
use quorumfs::{Cache, Kv, Volumes};

let cluster = Cluster::builder()
    // ... core options as above ...
    .with(Kv)                                      // each .with() adds an extension to the profile
    .with(Volumes)
    .with(Cache)
    .store_memory(4 << 30)                         // required with Kv or Volumes; shared by both
    .cache_memory(1 << 30)                         // required with Cache
    .join().await?;
```

**Key-value store** (feature `kv`)

```rust
use quorumfs::{Compare, KvConfig, Op, ReadMode};

let kv = cluster.kv("config",                      // open, or create if missing
    KvConfig::new(64 << 20)                        // max_bytes is required
        .replicas(3),
).await?;

let v1 = kv.put("feature/dark-mode", "on").await?;            // -> Version
let e = kv.get("feature/dark-mode").await?;                   // Option<KvEntry { value, version }>
kv.put_if("feature/dark-mode", Some(v1), "off").await?;       // Err(NamespaceVersionMismatch { current }) if changed
kv.put_if("lock/init", None, "node-a").await?;                // create only if absent
kv.delete("feature/old").await?;
let page = kv.scan("feature/", None, 100).await?;             // ordered prefix scan, paged by cursor

let r = kv.txn()                                              // atomic, multi-key, all-or-nothing
    .when(Compare::version("acct/a", v_a))
    .when(Compare::missing("acct/lock"))
    .then(Op::put("acct/a", new_a))
    .then(Op::delete("acct/pending"))
    .otherwise(Op::get("acct/a"))
    .commit().await?;                                         // TxnResult { succeeded, responses }

kv.put_fenced(&lease, "jobs/current", job).await?;            // Err(Fenced) if a newer holder wrote
let mut events = kv.watch("feature/").await?;                 // events.next().await: Option<Result<KvEvent>>
let mut resumed = kv.watch_from("feature/", last_revision);   // replays after last_revision first
let fresh = kv.get_with("feature/x", ReadMode::Local).await?;
```

**File system** (feature `volumes`)

```rust
use quorumfs::VolumeConfig;

let vol = cluster.volume("sessions",               // open, or create if missing
    VolumeConfig::new(512 << 20)                   // max_bytes is required
        .replicas(3)
        .min_alive(2),                             // below this, writes are rejected
).await?;

vol.write("users/42.json", bytes).await?;          // whole-file replace -> Version
vol.write_if("users/42.json", Some(ver), bytes).await?;  // conditional write
vol.append("log/today", line).await?;
vol.rename("tmp/x", "final/x").await?;             // atomic; replaces an existing target
vol.delete("tmp/y").await?;
let data = vol.read("users/42.json").await?;       // FileContent: cheap handle, impl Buf, .to_bytes()
let names = vol.list("users/").await?;             // every path under the prefix
let mut events = vol.watch("users/").await?;       // Stream<Item = FsEvent>
let fence = vol.leader().await?.fence;             // NamespaceFence, totally ordered
```

**Cache** (feature `cache`)

```rust
use std::time::Duration;
use quorumfs::{CacheConfig, CacheRead, NearCache};

let cache = cluster.cache("web-sessions",                      // open, or create if missing
    CacheConfig::new(512 << 20)                                // max_bytes, one copy, whole cluster: required
        .replicas(2)                                           // a primary and one backup
        .default_ttl(Duration::from_secs(900))
        .near_cache(NearCache::new(16 << 20)                   // a local copy on every node
            .max_staleness(Duration::from_secs(2))),
).await?;

let v = cache.put("session/42", bytes).await?;                         // -> CacheVersion
cache.put_with_ttl("otp/42", code, Duration::from_secs(60)).await?;
let hit = cache.get("session/42").await?;                             // Option<CacheEntry { value, version }>
cache.put_if("session/42", Some(v), new_bytes).await?;                // Err(VersionMismatch { current }) if changed
cache.put_if("lock/report", None, owner).await?;                      // create only if absent
cache.delete("session/42").await?;
let fresh = cache.get_with("session/42", CacheRead::Primary).await?;  // skip the near cache
```

**Notifications** (feature `notifications`)

```rust
use std::time::Duration;
use quorumfs::{Filter, Notification};

let cluster = Cluster::builder()
    // ... core options, and any extensions ...
    .notification_memory(64 << 20)                 // turns notifications on for this node
    .join().await?;

let n = cluster.notifications()?;                  // Err(NotEnabled) without notification_memory
n.publish("events", Notification::one_to_one(job)              // exactly one subscription gets it
    .attr("tenant", "42")
    .ttl(Duration::from_secs(30))).await?;                     // -> NotificationId, once held here
n.publish("events", Notification::one_to_many(hint)            // every matching subscription gets a copy
    .attr("kind", "warmup")
    .ttl(Duration::from_secs(5))).await?;

let mut work = n.subscribe("events", Filter::all().eq("tenant", "42")).await?;
let mut hints = n.subscribe("events", Filter::all().contains("kind", "warm").exists("region")).await?;
let r = work.recv().await?;                        // Received { id, delivery, attrs, payload }
drop(hints);                                       // dropping a subscription ends it
```

**Operator calls** (not part of normal app flow):

- Always: `cluster.force_recover_control(assert_dead)`.
- With the store: `cluster.force_recover(name)`, `cluster.restore_namespace(name)`, `cluster.restore_all()`, `cluster.delete_namespace(name)`. These work on KV namespaces and volumes alike. The sink is the node's, set with `ClusterBuilder::snapshot_sink`.
- With the cache: `cluster.delete_cache(name)`.

**Behavior and errors:**

- Methods and types for an extension exist only with its feature, so code that calls them without it doesn't compile.
- In a build with the feature, calling `cluster.kv()`, `cluster.volume()` or `cluster.cache()` on a cluster whose profile lacks that extension returns `NotEnabled`.
- `ClusterEvent` and `Error` are `#[non_exhaustive]`, so enabling a feature doesn't break matches written without it.
- Lease names starting with `quorumfs/` are reserved.
- KV namespaces and volumes share one name space per cluster, and caches have their own. Opening a name as the wrong kind, or with a different config, fails with `ConfigMismatch`. `cluster.volume()`, `cluster.kv()` and `cluster.cache()` open or create; `open_volume()`, `open_kv()` and `open_cache()` only open.
- Every namespace operation works from any node. A node that holds no replica forwards writes and `Linearizable`/`Lease` reads to the leader, sends `Local` reads to the closest replica (same zone first), and subscribes watches to a replica's stream.
- Every cache operation works from any node: the handle sends each key to its partition's primary (see [Cache](#cache)).
- Notifications are per node, not per cluster: `cluster.notifications()` returns `NotEnabled` on a node built without `notification_memory`, whatever the cluster's profile. `publish` returns once the notification is held on this node, not once it is delivered (see [Notifications](#notifications)).
- `ReadMode`: `Linearizable` (leader confirms with a quorum), `Lease` (leader lease, no round trip; relies on the timing assumptions), `Local` (this replica, or the closest one if this node holds none; may be stale). Each namespace has a `default_read`, and `*_with` methods override it per call.
- `CacheRead`: `Primary` (the partition's primary; never older than a completed write) and `Nearest` (the closest copy; may be stale). With a near cache, a plain `get` reads the near cache first.
- Errors are typed:
  - Always: `ProfileMismatch`, `NotEnabled`, `NoReplacementTarget`, `Timeout`, `Shutdown`.
  - Store and cache: `NotEnoughReplicas`, `TooLarge`, `NotFound`, `ConfigMismatch`, `InvalidKey`, and a version mismatch: `VersionMismatch { current }` for the cache, `NamespaceVersionMismatch { current }` for KV namespaces and volumes, since their versions differ.
  - Store: also `QuotaExceeded`, `Fenced`.
  - Volumes: also `InvalidPath`.
  - Cache: also `NotEnoughCapacity`.
  - Notifications: `Config` (an invalid name, TTL or filter), `TooLarge` (its `cfg` gate gains `notifications`), and a new `Overloaded`: `publish` found this node's `notification_memory` full, or `subscribe` found it holding 256 subscriptions.
  - `Timeout` on a write means the outcome is unknown.

## Membership with Foca

[Foca](https://docs.rs/foca) (SWIM with suspicion) answers one question: which nodes are alive. It is a state machine with no I/O; quorumfs owns the UDP socket, the timers and the event loop. Its view is eventually consistent, so it is a hint. Raft membership is the source of truth for group ownership, the partition table for cache ownership, and node leases for fencing. Membership is part of the core and behaves the same in every profile.

**Identity: address, incarnation, renewal.** When a node is declared down, Foca calls `renew()` so the node can rejoin at once, and reports the new identity as `Rename`. A real restart is also reported as `Rename`. quorumfs must tell these apart: a renewed node still has all its RAM, while a restarted one has none. So the identity carries two counters:

- `incarnation` changes only when the process starts. It is `max(now_unix_ms, seen + 1)`, where `seen` is the highest incarnation any reachable seed has recorded for this address, asked before the first announce. The query and its answer travel as authenticated gossip datagrams rather than over QUIC, because seeds are known only by their gossip addresses until their `NodeMeta` arrives. With no seed answering within 1 s, the node uses its wall clock alone. A wall clock that stepped backwards therefore can't make the new process look older than the old one.
- `renewal` starts at 0 and only `renew()` increments it.

```rust
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct NodeId { pub addr: SocketAddr, pub incarnation: u64, pub renewal: u32 }

/// One process lifetime. Raft IDs, leases and reservations are keyed by this.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProcessId { pub addr: SocketAddr, pub incarnation: u64 }

impl foca::Identity for NodeId {
    type Addr = SocketAddr;
    fn addr(&self) -> SocketAddr { self.addr }
    fn renew(&self) -> Option<Self> {
        Some(Self { renewal: self.renewal + 1, ..self.clone() })
    }
    fn win_addr_conflict(&self, other: &Self) -> bool {
        (self.incarnation, self.renewal) > (other.incarnation, other.renewal)
    }
}
```

A renewed identity always wins over the one it replaces, as Foca requires.

**Runtime wiring.** One task on quorumfs's runtime owns `Foca` and loops over three inputs: datagrams from the socket into `handle_data`, fired timers into `handle_timer`, and commands (announce, leave). After each call it drains the runtime: send datagrams, schedule timers on a `DelayQueue`, forward notifications. Foca tolerates late timers but not lost ones, so every scheduled timer must fire.

- Features: `std`, `tracing`, `postcard-codec`.
- Config: `Config::new_lan(cluster_size)`, re-applied with `set_config` as the cluster grows.
- Join: `announce` to each seed from `Discovery` every second until the `Active` notification, then every 30 s to heal partitions. Seeds are resolved again before each announce. A seed's identity isn't known yet, so the announce goes to a placeholder identity at its address (incarnation 0), which Foca accepts because it ignores a message's destination. Gossip from a node with a different `cluster_id` or profile is dropped.
- `cluster_id` is a builder setting that every node of a cluster shares; gossip carries an 8-byte hash of it.
- Gossip auth: Foca ships no authentication or encryption. Each datagram is sent as `(cluster_id, profile, sender, unix_ms, counter, payload, mac)`, where `mac` is HMAC-SHA256 over the other fields with the shared cluster key. Receivers check the MAC first, then drop a datagram from another cluster or profile, with a timestamp outside ±30 s, or with a `(sender, counter)` already seen in that window. Counters start at a random value, so a restarted process doesn't repeat its previous life's counters. Gossip carries no stored data, so integrity is enough. A node whose wall clock is more than 30 s off can't gossip at all.

**Node metadata broadcast.** Each node publishes a small `NodeMeta` via `add_broadcast`. Core fields: data (Raft) address, tags (including `zone`), profile, supported protocol range and a version counter; `cluster_id` is already in every datagram's envelope. Each extension adds a section: the store adds store memory in use and the number of hosted namespaces; the cache adds cache memory in use and the number of partition copies held. The `BroadcastHandler` keeps the newest `(incarnation, version)` per address. The encoded broadcast is capped at 512 bytes so it fits in a datagram. Foca disseminates a broadcast only a few times, so a node that joins later would never see older ones: every second, each node asks live peers whose metadata it lacks to send it directly. Placement reads memory reservations from the control group, not from `NodeMeta`; the usage figures are for observability.

The core handles each notification first, then passes it to each extension in the profile.

| Foca notification | Core action | Store action | Cache action |
| --- | --- | --- | --- |
| `MemberUp` | Mark the process alive; it becomes a candidate control voter. | Add to the replica candidate pool once it holds a node lease. | Add to the partition candidate pool; the control leader plans a rebalance. |
| `MemberDown` | Start the `replace_after` timer for a control voter on that process. | Nothing yet: its replicas are replaced once its node lease has been expired for `replace_after`. | Handles read its partitions from backups. Failover waits for its node lease to expire. |
| `Rename`, same incarnation | The same process renewed after a false suspicion. Cancel timers; replace nothing. | Nothing: a pause shorter than `replace_after` replaces nothing. | Nothing: its partitions moved only if its node lease expired. |
| `Rename`, new incarnation | The process restarted with empty RAM. Replace its control-voter seat now. | Its old process leaves the control group's id map: replace its replicas now, with no grace period. | Its copies are empty: fail its partitions over now. |
| `Idle` | No live peers visible. Emit `Isolated`. | Writes stop by themselves once a namespace loses Raft quorum or its leader loses the node lease. | Primaries stop serving once their node lease lapses. |
| `Active` / `Rejoin` | Joined, or rejoined under a renewed identity. Re-register with the control group. | — | — |
| `Defunct` | Declared down with no renewal available. Can't happen while `renew()` always returns `Some`; log it as a bug and restart the membership task. | — | — |

## Consensus with openraft

The control group is one [openraft](https://docs.rs/openraft/latest/openraft/docs/getting_started/index.html) instance in every profile, and with the store, each namespace is another. Caches don't use Raft for their data. openraft gives election, log replication, membership changes and snapshot transfer. quorumfs pins openraft `=0.10.2`, which has `RaftNetworkV2` and the `leader_id_adv` / `leader_id_std` modules. Its default features are off, and only `serde` and `tokio-rt` are on, because the defaults pull in `clap`. openraft types stay inside `quorumfs-raft`, so an upgrade touches one crate. Trait and method names below were checked against 0.10.2 in M0.

**Shared Raft plumbing** (`quorumfs-raft`, core): `MemLogStore`, the QUIC `RaftNetworkV2`, `GroupRouter`, snapshot transfer, and the node-ID rules. Every group shares one type config: commands and replies are opaque bytes that each state machine encodes itself. It is generic over the state machine; the control group and namespaces each supply their own.

**Log store (`RaftLogStorage`).** `MemLogStore` is a `BTreeMap<u64, Entry>` plus the vote, all in memory. It implements `get_log_reader`, `get_log_state`, `append`, `truncate_after`, `purge` and `save_vote`; callbacks fire right after the in-memory write. It tracks unpurged log bytes and triggers a snapshot (`raft.trigger().snapshot()`) at half its group's log cap. At the cap, new writes wait, up to their deadline, until the purge frees space. The control group's cap is fixed at 16 MiB; a namespace's is `max_log_bytes`.

**Network (`RaftNetworkV2`).** `append_entries`, `vote` and `full_snapshot` run over QUIC (quinn). Every message carries a `GroupId`: the control group, or a namespace id plus namespace epoch. One connection per peer pair serves all groups, and cache traffic too. A `GroupRouter` on the receiving side dispatches to the right `Raft` handle. It drops messages for any group, epoch or `RaftNodeId` that is not in this node's current assignment.

**Snapshots.** A state machine builds a snapshot as an in-memory handle with no serialization, so snapshotting often costs little. Serialization happens only when a snapshot is streamed to a peer or to a sink. The transport writes a header (format version, group, epoch, last log id, membership) and then the state machine's records, on one QUIC stream. The receiver rebuilds state as records arrive, so neither side holds a second serialized copy. In 0.10, the network implementation chooses the snapshot data type: quorumfs uses the handle and streams it in `full_snapshot`. A node installs at most one snapshot at a time.

> **Status (M2):** snapshots are still sent as one serialized message of up to 16 MiB, which covers the control group, whose log is capped at 16 MiB. Streaming, as described above, comes with namespaces in M6, whose snapshots can be far larger.

**Leader IDs.** Groups use openraft's default `leader_id_adv`, where a leader id is `(term, node_id)`. These ids are totally ordered, and a term can have more than one leader. A term alone therefore never identifies a leader. Anything used as a fence uses the full leader id (see [Namespace leaders](#namespace-leaders)).

**Node ID rules.** The [openraft FAQ](https://docs.rs/openraft/latest/openraft/docs/faq/index.html) is explicit: an ID must identify one node with one log for the cluster's lifetime, and lost logs mean undefined behavior.

- A Raft node ID is a `u64` allocated by the control group: `(cluster_epoch << 48) | index`, where `index` is the log index of an `AllocateId` entry. The cluster epoch is bumped whenever the control group is force-recovered. IDs therefore stay unique even though a recovered control group's log indexes start over. IDs are never reused.
- The control group keeps the map `ProcessId → RaftNodeId`. A renewal keeps its Raft ID, and a restart always gets a new one.
- A restarted node never rejoins a group under its old ID with an empty log; that could let it vote twice in one term.
- A voter removed from the control group keeps its replica, under the same ID and with the same log, so the leader may add it back later. Pre-vote keeps it from disrupting the group meanwhile: its peers refuse to vote while they hear from a leader. A removed namespace replica is told, and shuts its Raft instance down instead of campaigning with stale membership.

**Tuning starting points.** Groups span zones by default, so the defaults are safe across zones: `heartbeat_interval` 100 ms and `election_timeout_min/max` 500/1000 ms. Single-zone deployments may use 50 ms and 150/300 ms. Keep the heartbeat under half the minimum election timeout. Snapshots are triggered by log bytes, with `SnapshotPolicy::LogsSinceLast` as a backstop. Keep `max_in_snapshot_log_to_keep` small, and raise `install_snapshot_timeout` for large namespaces.

## Runtime isolation

quorumfs is linked into an app whose own load can stall a shared executor. A missed heartbeat window becomes an election, and with many groups, a storm of them. By default, `Cluster` starts its own multi-thread tokio runtime on dedicated threads (`Runtime::Dedicated { threads: 2 }`) for Foca, Raft, cache replication and the transport. The public API hands work to it over channels, so it can be called from any runtime. `Runtime::Shared(handle)` uses the app's runtime instead, for apps that can guarantee it is never blocked. This applies in every profile: core-only apps still need lease renewals and control heartbeats on time.

An in-process library can't prevent whole-process pauses: VM stalls, `SIGSTOP`, or GC in an FFI host. [Assumptions](#overview) lists what such pauses can break.

## Control group

A Raft group with 3 voters, spread across zones, in every profile. Its leader repairs its own voter set: when a voter's process is lost (after `replace_after`, or immediately on restart), the leader adds a learner on another live node and swaps it in, as described for namespaces below.

**State machine.** `ControlState` holds:

- the profile, `cluster_id` and `cluster_epoch`;
- `ProcessId → RaftNodeId`, and evicted processes;
- leases: `name → { holder: ProcessId, token: FencingToken, ttl }`;
- `active_proto` (see [Compatibility and upgrades](#compatibility-and-upgrades));
- one state section per extension in the profile, keyed by its `ExtId`.

Entries are `ControlEntry`: core entries such as `AllocateId`, `GrantLease`, `ReleaseLease`, `Evict`, `SetProto`, plus `Ext { id: ExtId, payload: Bytes }`. Each extension encodes and decodes its own payloads, so adding an extension never changes how the core's entries, or another extension's, are encoded.

- **Extension IDs:** fixed and never reused: `1 = Store`, `2 = Cache`.
- **Registry:** a node builds its registry from its profile at startup, and apply routes each `Ext` entry to its extension. Every node runs the same profile, so no node can propose an entry for an extension the profile lacks. Apply stops the node with an error if it ever meets one, because skipping it would let replicas diverge.
- **Snapshots:** the control snapshot holds the core state, then one section per extension: `(ExtId, format version, bytes)`.
- **Core only:** the registry is empty and no extension code is linked.

**Members and repair.** Every node runs a control replica under its own Raft ID, but only the voters, plus a learner while it is being promoted, are members of the group. Each node publishes its Raft ID in `NodeMeta.raft_id`, which is how nodes find control members to send requests to. The leader checks the voter set every 500 ms and makes at most one change per round. In order, it:

1. drops learners left over from an interrupted change;
2. replaces a voter that is leaving, whose process exited (its `ProcessId` no longer maps to that ID), or that gossip has reported down for `replace_after`;
3. grows the group to 3 voters;
4. moves a voter out of a zone that holds two, when a free zone has a live node.

A replacement is added as a learner, waits until it catches up, and is then swapped in by one membership change. A node that fails to catch up is passed over for 30 s.

Every node in a cluster runs the same profile, so every voter applies the same entries identically. Control logs from different profiles are not compatible, which is one reason profile mismatches are refused at join.

**`ControlExtension` (internal trait).** An extension supplies:

- its `ExtId`, state, entry type and deterministic apply;
- its snapshot section;
- handlers for membership notifications;
- the coordination work that the control leader runs;
- a `NodeMeta` section;
- a hook into `leave()`.

Extension entries carry their own preconditions, such as an expected record version, an expected partition epoch, or a budget check. Apply rejects any entry whose preconditions no longer hold. An entry proposed by a leader that has since been deposed can still commit under the next leader, and these checks keep such an entry from acting on stale decisions. `Store` and `Cache` are the only implementations in v1; the trait isn't public until the open question about plugins is settled.

**Bootstrap.** A new cluster starts when `.bootstrap()` is called on exactly one node, which also fixes the cluster's profile. That node first listens to gossip for 3 s for peers that publish a Raft ID:

- If an existing cluster with the same profile is visible, the node joins it.
- If an existing cluster with another profile is visible, the node returns `ProfileMismatch`.
- Otherwise, it generates a `cluster_id`, records the profile, sets `cluster_epoch = 1`, and takes Raft ID `1 << 48` (later IDs use log indexes above 0). It then initializes a one-voter control group and grows it to 3 voters as nodes join.

Nodes without `.bootstrap()` never initialize a group; they wait for the control group to assign them an ID, and `join()` returns once it has. An ID request is an RPC to the control leader, which writes `AllocateId`. A process asking again gets the same ID. A newer incarnation at the same address gets a new ID, and the older process's entry is dropped. Deriving the bootstrapper automatically was rejected: two nodes partitioned at startup could both pick themselves.

**Recovering the control group.** If the control group loses its majority, an operator calls `cluster.force_recover_control(assert_dead)` on a surviving control voter, naming the lost voters' `ProcessId`s. The call fails if any of them is visible in gossip. Otherwise, it starts a new one-voter control group from the survivor's state with `cluster_epoch + 1` and grows it back to 3. IDs, tokens and partition epochs carry the cluster epoch in their top bits, so nothing allocated after recovery can collide with, or sort below, anything allocated before. The new leader waits a full node-lease and lease TTL before treating any lease as expired. Entries committed only on the lost majority, such as a lease grant, may be gone, and the result says so. Each extension then reconciles its state with what nodes actually hold: namespace records (see [Namespace coordination](#namespace-coordination)) and the cache partition table (see [Failover and rebalancing](#failover-and-rebalancing)).

As built (M10):

- The survivor applies every entry in its log, committed or not, as namespace recovery does, then seeds a new group at that index under Raft id `(cluster_epoch + 1) << 48`. Recovery is refused unless the cluster speaks protocol 2, and unless the voters not named in `assert_dead`, with the survivor, are fewer than a majority. The lost processes are evicted, and the recovery is recorded in the core state.
- Other nodes see a control member of a newer epoch in gossip, ask its leader for an id (an id from an older epoch is replaced, not returned), and start a new replica under it. Until then they keep their old ids, so their node leases renew as before. Voter repair only promotes ids of the current epoch.
- The survivor grants no lease for one node-lease TTL: a lease never outlives its holder's node lease, so by then every holder the lost leader knew of has seen its lease end.
- Store: the table's generation jumps to `cluster_epoch << 48`, so nodes adopt it at once. A node whose previous view held a record the new table lacks, or holds at a lower version, reports it (`Adopt`); the leader takes it unless the namespace was deleted (deletes leave a tombstone from protocol 2 on) or its record changed since the recovery. Replicas of a reported record keep running until the leader answers. Limitation: a record changed on both sides of the recovery keeps the survivor's version, and its group's voters may then disagree with the record until an operator recovers the namespace.
- Cache: the lost voters may have moved partitions the survivor doesn't know of, so every assigned partition starts a new lineage under the new epoch, empty, with its primary as the only in-sync copy; failover then replaces lost primaries. Cached data is dropped rather than risk serving a stale copy.

> **Operator responsibility:** only call this when the named voters are known to be gone, for example because their processes were terminated. If they are merely partitioned, two control groups will exist.

## Leadership and fencing

Core, every profile.

### Node leases

Every node holds a node lease from the control group, renewed every `node_lease_ttl / 3`.

- **Validity:** a node treats its lease as valid until `ttl − lease_margin` after it sent the last renewal that succeeded.
- **Renewals are RPCs to the control leader, not log writes.** Control RPCs (ID allocation, renewals, `leave()`) use their own transport service; any member answers a request it can't serve with the leader's address. The leader batches the renewals that arrive in a round, and confirms it is still leader with one `ensure_linearizable(ReadPolicy::ReadIndex)` per batch. Then it acknowledges them and records the receive time in volatile memory.
- **Leader changes:** a new control leader treats every lease as renewed at the moment it became leader, so it never judges a lease expired before its holder would.
  - The leader's volatile state belongs to one replica and term. It is rebuilt, with that moment set, the first time it is read in a new term, from Raft's own view of leadership. A watcher can run late, so a request served before it ran would find no state; and a watch shows only the latest value, so losing and regaining leadership between two looks would keep renewal times from the earlier term.
  - A request that finds no leader state (this node doesn't lead) is answered with a retry, never judged.
- **Lapses are final:** a renewal sent after the node lease ran out starts a new node-lease epoch. Leases taken under the old epoch stay lost even though the node lease is valid again.
- **Eviction:** an evicted process's lease is never renewed again, and it must restart to rejoin.

What depends on the node lease:

- Every lease the node holds: losing the node lease ends them.
- With the store, namespace leaders: they serve writes and `Linearizable` reads only while holding a valid node lease, which lets `force_recover` fence voters it can't reach. The cost is that namespace writes depend on reaching the control group at least once per `ttl`.
- With the cache, partition primaries: they serve writes and `Primary` reads only while holding a valid node lease, which lets the control leader fail a partition over once that lease has expired. Cache writes have the same dependency on the control group.

### Leases

App-level leaders are leases in the control group, and each grant carries a fencing token that only ever increases. The token is what makes leadership safe: a paused old leader can still wake up and act, but anything that checks tokens rejects its stale one.

- **State:** `name → { holder: ProcessId, token: FencingToken, ttl }`. Replicated state holds no expiry times. Expiry is tracked in the leader's volatile memory, as for node leases, so apply stays deterministic.
- **`lead(name)`, or `lead_with(name, ttl)`** (default TTL 10 s): the control leader checks its volatile table. If the lease is free, or its holder hasn't renewed for a full TTL by the leader's monotonic clock, the leader proposes `GrantLease { name, holder, ttl, expected: Option<FencingToken> }`.
  - Apply grants only if the current token equals `expected` (compare-and-set), so neither racing grants nor a deposed leader's proposal can grant twice.
  - The token is `(cluster_epoch << 48) | index`, where `index` is the log index of the grant.
  - Every `lead` returns a new grant with a new token. A process that leads a name it already holds loses its old handle before the request is sent, and the leader replaces the grant at once.
  - The leader records when it proposes each grant, and a lease expires no earlier than a full TTL after that. This covers the moment between the grant applying and its holder's first renewal being recorded.
  - Before proposing a takeover, the leader revokes the expired token: it never renews that token again, even while the new grant is still committing.
  - The TTL must be longer than `lease_margin`.
- **Names:** 1 to 256 bytes. Names starting with `quorumfs/` are reserved for quorumfs itself.
- **Renewal:** every `ttl / 3`, by RPC, batched and leader-confirmed like node leases. After confirming, the leader checks that the token is still current and not revoked.
- **When the holder treats the lease as lost:** at `ttl − lease_margin` after sending its last successful renewal, or when it loses its node lease. Loss is final: the handle never counts as held again, and the holder calls `lead` for a new grant.
- **New control leader:** waits a full TTL from its election before granting any lease that wasn't released.
- **`lease.lost()`** resolves on a failed renewal past the margin, loss of the node lease, `leave()`, or removal of this node.
- **`lease.release()`** frees it immediately with a `ReleaseLease { name, token }` write. `leave()` releases the node's leases the same way.
  - The leader then forgets the renewal it recorded for that token, and only that token. A release can arrive late, for example a retry whose first reply was lost, after the lease was granted again; it must not erase the new holder's renewals.
- **Health:** `cluster.health()` reports whether the node has joined, holds its node lease, and leads or votes in the control group, and lists the under-replicated namespaces and cache partitions (see [Metrics](#metrics)). `Health::is_ready()` is the node lease alone, so a lone bootstrap node is ready too.

**Using the token.**

- **External systems:** pass `lease.fencing_token()` with every write, and have the system reject any token lower than the highest it has seen. `FencingToken` is a `u64`, so most stores can compare it natively.
- **quorumfs namespaces:** with the store, quorumfs does this check itself. `kv.put_fenced(&lease, …)`, `Op`s in a fenced transaction, and `vol.write_fenced(&lease, …)` are rejected with `Fenced` once a newer holder of the same lease has written to that namespace (see [Fenced writes](#fenced-writes)). Caches don't check tokens in v1.
- **Across recovery:** tokens strictly increase across grants and across control-group recovery.

![Fencing token layout (cluster epoch and log index), and a timeline in which a paused holder's stale write is rejected as Fenced](docs/diagrams/05-leases-and-fencing.svg)

## Replicated namespaces

Everything from here to [Cache](#cache) applies only with the store, that is, with `kv` or `volumes`. A **namespace** is one Raft group holding an ordered map from keys to values. Each KV store is a namespace of kind `Kv`, and each volume is a namespace of kind `Volume`. Both run the same state machine; the kind only changes the key rules and which API can open it.

![Example 6-node cluster across 3 zones: control group voters, KV and volume replicas, and cache partitions, with a write forwarded to a namespace leader](docs/diagrams/04-cluster-topology.svg)

### Namespace state machine

**Commands.** Commands are the log entries. `bytes::Bytes` lets the log entry and the stored value share one refcounted buffer, so a write is not held twice in RAM before the log is purged.

```rust
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Command {
    pub client: ClientId,                          // (originating node's RaftNodeId, handle id)
    pub seq: u64,                                  // per client, increasing; resent unchanged on retry
    pub acked: u64,                                // highest seq whose result the client has received
    pub fence: Option<(LeaseName, FencingToken)>,  // see Fenced writes
    pub op: StoreOp,
}

// Variants are append-only: postcard encodes the variant index, so never reorder or remove.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum StoreOp {
    Put    { key: Key, value: Bytes },
    Append { key: Key, data: Bytes },
    Delete { key: Key },
    Move   { from: Key, to: Key },                 // atomic; replaces an existing target
    Txn    { compare: Vec<Compare>, success: Vec<TxnOp>, failure: Vec<TxnOp> },
    ForgetClients { node: RaftNodeId },            // proposed after a node leaves the cluster
}

pub enum Compare {
    Version { key: Key, cmp: Cmp, version: Version },  // Version(0) = absent
    Value   { key: Key, cmp: Cmp, value: Bytes },      // fails if the key is absent
}
pub enum Cmp { Equal, NotEqual, Less, Greater }

pub enum TxnOp {
    Get { key: Key }, Put { key: Key, value: Bytes }, Delete { key: Key }, Append { key: Key, data: Bytes },
    Version { key: Key },                          // the version alone: what put_if reports on a mismatch
}
// + impl Display for Command

openraft::declare_raft_types!(
    pub NamespaceRaft:
        D = Command,
        R = StoreResult,
        NodeId = RaftNodeId,
);
```

**Versions and revisions.** A namespace's revision is the log index of the last applied entry. Every key stores the revision that last modified it as its version, and `Version(0)` means absent. `put_if`, `write_if` and `Compare::Version` compare against it. A write returns the key's new version.

**Retries apply once.** `NamespaceTree` keeps a session table: for each client, the results of commands with `seq > acked`. If the table already holds a result for a command's `seq`, apply returns it without applying the op again. So a resent `Append` doesn't duplicate data, a resent `Move` doesn't fail with `NotFound`, and a resent `put_if` doesn't report a version mismatch against its own earlier write. Each command's `acked` lets the table drop older results. When a node leaves the cluster, the control leader has each namespace propose `ForgetClients { node }`. Because that is a log entry, every replica drops those sessions at the same point.

<a id="fenced-writes"></a>**Fenced writes.** Each namespace keeps a fence table: `lease name → highest token seen`. A command with `fence = (name, token)` is checked against it:

- If `token` is lower than the entry, apply rejects the command with `Fenced` and changes nothing.
- Otherwise, apply applies the op, and records `token` unless the op was refused (for example with `QuotaExceeded`): a refused command changes nothing, the fence table included.

The table is replicated state, so the check holds under any pause: a holder that wakes up after its lease passed to someone else can't overwrite the new holder's writes. Fence entries live as long as the namespace; their count is bounded by the number of distinct lease names used against it.

**Determinism.** Apply depends only on the entry and the current state: no clocks, no randomness, no node-local config. Key rules, quota and size checks happen in apply against the namespace record's kind and `max_bytes`, both fixed when the namespace is created. Every replica therefore returns the same result. The testkit compares state hashes at equal applied indexes.

**State machine (`RaftStateMachine`).** `NamespaceTree` holds:

- `imbl::OrdMap<Key, Value>`;
- the session table and the fence table;
- `last_applied` and the last membership.

```rust
pub struct Value { chunks: imbl::Vector<Bytes>, len: u64, version: Version }
```

`Put` stores the entry's `Bytes` as a single chunk. `Append` pushes a chunk, so it costs O(appended bytes), not O(value size). When a value passes 64 chunks, the replica merges small chunks. That merge only changes the local representation, never a result. Reads return a cheap clone of the chunk list that implements `Buf`. A snapshot handle is a clone of the persistent map plus both tables, and is streamed as records.

**Streamed snapshots.** A state machine's snapshot type is its own cheap handle (`SnapshotData`), not bytes. To send one, the leader opens one transport stream to the follower. The first frame is a header (group, target, vote, snapshot meta). Each record after it is encoded only as it is sent, with backpressure. The follower rebuilds the snapshot record by record (`SnapshotBuilder`), so neither side holds a second encoded copy of the state. A namespace snapshot's records are:

- a header (format, revision, bytes used);
- one record per key, carrying the first 1 MiB of the value and sharing the stored buffers;
- one more record per further MiB;
- the sessions, then the fences.

A stream that breaks off before its end marker installs nothing. The control group's snapshot stays one encoded blob, sent in 1 MiB records.

**Quota.** `max_bytes` caps the sum of key and value sizes. A write that would pass it fails with `QuotaExceeded`. In a transaction, the size after all ops is what counts.

**Reads.**

- `Linearizable`: `ensure_linearizable(ReadPolicy::ReadIndex)` on the leader, or `get_read_log_id(ReadPolicy::ReadIndex)` from the leader plus wait-for-apply on a follower. Either way, the leader must hold a valid node lease.
- `Lease`: `ReadPolicy::LeaseRead`. This is only safe under the timing assumptions, so prefer `Linearizable` unless latency demands otherwise.
- `Local`: read the local `NamespaceTree`, which may be stale.

Each read result carries the revision it was served at.

**Large values.** A reply must fit in one transport message (16 MiB), but a value grown by appends may not. Reads therefore fetch a value in pieces of up to 4 MiB, each a separate read with the same mode, and keep them only if every piece has the same version; if the value changes midway, the read starts over. Scan pages stop early once they carry 4 MiB of values. `list` returns keys with their versions and lengths but no values.

**Watches.** Each replica keeps a history of recent changes, recorded as it applies them: each change's revision, key and what happened (`Put { value }`, `Append { data }`, `Delete`, or `Move { from }` on the new key with a `Delete` on the old one). The history is local to the replica, not replicated state, and is capped at `max_log_bytes / 2`, dropping whole revisions from the front. A snapshot install empties it, since the changes it covers never passed through the replica.

- **Serving:** a watch is a sequence of long polls to the closest replica, as for `Local` reads: "changes under this prefix after revision r". The replica answers once it has some, or after 2 s with none and the revision it has reached, so a quiet watch still moves forward. One answer carries whole revisions, up to a quarter of the transport's message limit.
- **Resync:** if the replica no longer holds every change after r, it answers `Resync` with its revision. The caller should re-read the prefix and carry on after that revision. A watch also resyncs when the namespace's epoch changes, since a recovered group's revisions don't continue the old changes.
- **Failover:** if the replica fails or is replaced, the next poll goes to another one and resumes after the last revision delivered. A replica that is behind the caller holds the poll until it catches up.

### Namespace coordination

The control leader runs placement, repair, `leave()` hand-offs, `force_recover`, `ForgetClients` and reconciliation for every namespace, whatever its kind.

**Store state in the control group** (`Store::State`):

- Namespace records: `name → { kind: Kv | Volume, config, epoch, voters, state: Active | Recovering | Deleted, version }`.
- Per-node budgets and reservations: `RaftNodeId → { budget, reserved }`.

**Store entries** (`Store::Entry`), each applied only if its preconditions still hold:

- `Budget { process, bytes }`, `Forget { process }`: a node's `store_memory`, recorded when it starts and dropped once it has exited holding no replica.
- `CreateNamespace { name, kind, spec, placement }`: creates the record and reserves memory on every placed node in one entry. If the name exists with the same kind and settings, it opens it instead. It is refused if the name exists otherwise (`ConfigMismatch`) or if the profile lacks the kind's extension (a `Kv` namespace without `kv`, or a `Volume` without `volumes`). It is also refused if the placement no longer fits: a node has no budget or no room left, or the placement doesn't name `replicas` distinct nodes. Each replica gets a Raft node id `(cluster_epoch << 48) | n` from a counter in the store state, never reused.
- `DeleteNamespace`: removes the record, which releases its reservations; each replica's node stops its group when it sees the record gone.
- Repair entries, each applied only if the record is still at the version it was planned against:
  - `BeginChange { name, version, add, remove }`: starts a change of voters (add a replica, remove one, or replace one with another), one at a time per namespace. It allocates the new replica's Raft id and reserves its memory, if it fits.
  - `AbandonChange { name, version }`: gives up on the replica being added, because its node died or is leaving.
  - `FinishChange { name, version, voters }`: the namespace's leader reports its group's voters once the change has committed. They become the record's voters, and the change ends.
  - `Drain { process, shrink, draining }`: marks a node as leaving, or clears the mark.
  - `Recover { name, version, survivor }`: starts the namespace again under a new epoch (see [Recovering a stalled namespace](#namespace-config-and-failure-semantics)).
- **Reservations follow the records:** a node's reserved memory is computed from the records that name it, as a voter or as the replica being added. A finished, abandoned or recovered change releases memory by changing the record, so no separate release entry exists and none can be missed.

**Placement.** The control leader plans each new namespace:

- **Candidates:** nodes with a budget, a live process, a valid node lease and known tags.
- **Order:** it takes one node per `spread_by` zone first, then any node with room, least reserved first.
- **Serial:** it plans one namespace at a time, so namespaces created together spread out instead of piling onto the same least-loaded nodes.
- **Retry:** apply checks the placement again. If it no longer fits, which only happens after a control-leader change, the leader plans again.

**Starting a group.** Each node pulls the store table from the control leader, as cache nodes do, and starts a replica for every record that names it. The voter with the lowest Raft id initializes the group with every voter, once it knows their addresses; the others wait for the leader to reach them.

- **Initializer lost:** if that voter stops before reaching the others, they hold no membership and can't elect a leader, so nothing could carry out the change that replaces it. Once the record holds such a change, the lowest remaining voter initializes the group instead, with the same voters. The replaced voter's address may be gone from gossip by then; its gossip address stands in, since it is being removed.
- **Safety:** both initializers name the same voters, so the quorums are the same and only one leader can win. A voter the first initializer did reach has a log, and openraft refuses to initialize it again, so it just follows.
- **Limit:** a voter that voted for the lost initializer but got no log from it counts as initialized too. If that happens to the lowest remaining voter, the namespace stays stuck until `force_recover`. The window is one round trip.

**Routing.** Each node's store service runs on transport service 5.

- **Writes and `Linearizable` reads:** a node that holds no replica, or a follower, sends them to the namespace's leader. It tries its last known leader, then the replicas, and follows `NotLeader` hints.
- **`Local` reads:** they try this node's own replica, then replicas in its zone.
- **Lease check:** a leader serves writes and linearizable reads only while it holds a node lease.
- **Retries:** a call retries for up to `request_timeout` (30 s), resending the same command, which applies once.
- **`acked`:** each node's store handle is one client. A command's `acked` is one below its oldest outstanding seq, so the session table keeps only results the client may still ask for.

**Leader changes.** A new control leader rebuilds its working state from scratch:

- It reads the store state.
- It restarts grace timers from now for any process that is still down. This may replace a replica later than strictly needed, but never earlier.
- It resumes any repair from the group's actual Raft membership.

**Namespace records vs Raft membership.** Each namespace's Raft membership is the truth about who holds its data. The record is the coordinator's copy, updated after every change. After a control-group recovery, every node reports the groups it hosts with their memberships, and the control leader reconciles records to them before resuming repairs.

**Replacing a dead replica.** The control leader plans each change and records it; the namespace's leader makes it in the Raft group.

1. Trigger: a voter's process has exited (a restart allocates a new id, and the old process leaves the control group's id map), or the control leader has seen its node lease expired for the namespace's `replace_after`. A pause shorter than that replaces nothing.
2. The control leader picks a target node that isn't already a replica and fits `spread_by` and unreserved memory: a zone the remaining voters don't cover first, then the least reserved. It commits `BeginChange`, which reserves the target's memory, so two placements can't both take the last free space. Placements and repairs are planned one at a time.
3. The target node sees the change in the table and starts an empty replica. The namespace's leader calls `add_learner(new_id, node, blocking = true)`; the snapshot streams first, then the log tail.
4. Once the learner has caught up, one `change_membership` call promotes it and removes the dead ID. openraft uses joint consensus internally.
5. The leader reports the group's voters with `FinishChange`. The removed node stops its replica as soon as its table no longer names it; a node never restarts a replica id it has stopped, since that replica's state is gone.
6. Each group runs one membership change at a time, from its leader, and only while its membership is settled (not joint, and applied). If the namespace leader or the control leader changes mid-repair, the next leader carries on from the group's actual membership. A learner left from an abandoned change is removed; a change the record missed is reported. If the target dies or starts leaving, the control leader abandons the change, and the leader drops the learner unless it is already a voter.

If no target exists, the namespace stays under-replicated and the control leader retries every round (every 500 ms). A namespace short of `replicas` voters, after a shrinking leave or a recovery, grows back the same way, with no voter removed.

![Replacing a lost replica in five stages, and the repair window during which the namespace runs one replica short](docs/diagrams/06-replica-repair.svg)

### Namespace config and failure semantics

Every write is Raft-committed, so a namespace accepts writes only while a majority of its voters is alive. `min_alive` adds a stricter policy on top of that. `KvConfig` and `VolumeConfig` share these fields; only some defaults differ.

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `max_bytes` | `u64` | required (`KvConfig::new` / `VolumeConfig::new`) | Cap on keys plus values, checked in apply. Writes past it fail with `QuotaExceeded`. Fixed at creation. |
| `replicas` | `u8` | 3 | Voters in the namespace's Raft group. Odd numbers recommended. Creation fails with `NotEnoughReplicas` if fewer nodes can take a replica. |
| `min_alive` | `u8` | majority | The leader rejects writes with `NotEnoughReplicas` when fewer voters, counting itself, have acknowledged replication within `election_timeout_max`. Must be at least a majority and at most `replicas`. |
| `max_write_bytes` | `u64` | KV 1 MiB, volume 8 MiB | Largest data in one command (a put, append or whole transaction); larger ones fail with `TooLarge`. |
| `max_log_bytes` | `u64` | `max_bytes / 4`, min 16 MiB | Cap on the unpurged log. A snapshot is triggered at half; writes wait at the cap. |
| `default_read` | `ReadMode` | `Linearizable` | Read mode when the caller does not pass one. |
| `spread_by` | `Option<String>` | `Some("zone")` | Node tag replicas are spread across when possible. |
| `replace_after` | `Duration` | 30 s | How long a replica's node may go without a node lease before the replica is replaced. Restarts are replaced immediately. |
| `snapshot_sink` | node setting | `None` | Periodic export of every namespace's snapshot, with its kind and settings, to a `SnapshotSink` (`DirSink`, or a custom store). Set per node on the builder, with `snapshot_every` (30 s); every node needs the same sink. |

`NamespaceDegraded` fires when fewer than `replicas` voters are live, and clears when repair finishes.

**What survives what**

| Event | Outcome |
| --- | --- |
| One replica dies | Writes continue, and no acknowledged write is lost. Replacement starts after `replace_after`, or at once for a restart; the namespace is under-replicated until the snapshot transfer finishes. |
| A minority dies at once | Same as above, repaired in parallel. Each target node installs one snapshot at a time. |
| A second replica of a 3-replica namespace dies before repair finishes | A majority is lost: see the next row. |
| A majority dies at once | Group stalls: no commits, no membership changes. Survivors serve `Local` reads only. Recover with `force_recover`. |
| Every replica dies | Data is gone unless `snapshot_sink` is set; restore with `restore_namespace`, losing writes since the last sink snapshot. |
| The control leader changes | Writes are unaffected; repairs pause until a new leader is elected, then resume. |
| Full cluster restart (every pod replaced at once) | Every namespace and the control group are lost. With a sink, bootstrap a new cluster and restore the namespace records, then the namespaces. |
| Control group loses its majority | Namespace writes continue until node leases expire (`node_lease_ttl`), then stop cluster-wide until `force_recover_control`. No namespace creation or repair meanwhile. |
| Rolling restart with `leave()`, at least `replicas + 1` nodes | Safe: each node hands off its replicas before exiting. |
| Rolling restart with `leave()`, exactly `replicas` nodes | No spare node. `leave()` fails with `NoReplacementTarget` after `leave_timeout` unless called with `LeaveOptions { shrink: true }`. With shrink, namespaces run one voter short until the node returns, and one more failure stalls them. |

**Recovering a stalled namespace.** `cluster.force_recover(name)` is an explicit operator call. The control leader runs it, and it requires a control-group quorum.

1. The control leader classifies each voter. A voter is lost if its process has exited or its node lease has expired, and alive if its node still holds one. If the alive voters form a majority, the call is refused with `RecoveryRefused`: the group isn't lost, the caller's side is just partitioned from it. It is refused too if no voter is alive.
2. It evicts the lost processes (`ControlEntry::Evict`). Their node leases are never renewed again, and they must restart, under a new incarnation, to rejoin.
3. It waits `node_lease_ttl × 1.1` (10% clock drift). By then, any lost voter that is still running has stopped acknowledging writes and `Linearizable` reads.
4. It asks each surviving replica how far its log goes, picks the one with the highest last log index, and commits `Recover`. The record moves to a new epoch, with that survivor as its only voter under a new Raft id. Repair then adds replicas back.
5. The survivor builds the new group's starting state from its old replica: the applied state, plus every command still in its log, committed or not. It starts the new group with `install_full_snapshot()` at that index, so revisions carry on from it, then elects itself.
6. The result (`Recovery { epoch, revision, committed }`) gives the revision the namespace starts again from, and the last revision the survivor knew to be committed. Writes acknowledged up to `committed` are kept; later ones may be gone.

Survivors shut down their old Raft instances, and `GroupRouter` drops traffic for the old epoch, since the epoch is part of the group's id. Handles follow the record to the new epoch. A lost voter that pauses between its lease check and sending an acknowledgement (see [Assumptions](#overview)) can still acknowledge a write that the new group doesn't have.

![force_recover in five steps, when it is refused, and the namespace before and after recovery](docs/diagrams/07-force-recover.svg)

**Memory budget.** Each node's store budget comes from `store_memory`, and is shared by all namespaces the node hosts, of either kind. It is separate from the cache budget, so a cache never evicts to make room for a namespace, or the other way round.

- **Per replica:** at placement, the control leader reserves `max_bytes + max_log_bytes` against the target's budget.
- **Snapshot headroom:** each node also keeps headroom equal to its largest hosted `max_bytes`, for its one in-flight snapshot install. A lagging follower briefly holds both its old map and the incoming one.
- **Placement:** fails if reservations plus headroom would exceed the budget.
- **Not reserved:** session tables, fence tables, watch histories (up to `max_log_bytes / 2` per replica, mostly sharing buffers with the stored values) and QUIC buffers are bounded by config but not counted, so set the budget below the process memory limit.

### Namespace leaders

`kv.leader()` and `vol.leader()` expose the namespace's current Raft leader and a `NamespaceFence { epoch, term, leader: RaftNodeId }`, compared lexicographically. Apps can use it to pin work to where a namespace's writes land, and as a fencing token for that namespace.

The fence is totally ordered because:

- leader ids `(term, node_id)` are totally ordered and only grow;
- the epoch grows on `force_recover`.

The term alone is not a fence, because `leader_id_adv` allows more than one leader per term, and a recovered group's terms start over.

## Key-value store

Feature `kv`. The `Kv` handle (crate `quorumfs-kv`) turns calls into namespace commands.

**Keys and values.**

- A key is 1 to 1,024 arbitrary bytes, anything `AsRef<[u8]>`; other lengths are `InvalidKey`. Keys sort bytewise.
- A value is any bytes up to `max_write_bytes`. `get` returns `KvEntry { value, version }`, where `value` is a cheap handle that implements `Buf`.

**Operations.**

| Call | Effect |
| --- | --- |
| `get(key)`, `get_with(key, mode)` | The entry, or `None`. |
| `put(key, value)` | Replace or create; returns the new version. |
| `put_if(key, expected, value)` | Write only if the version equals `expected` (`None` = absent); otherwise `NamespaceVersionMismatch { current }`. A transaction underneath: `when(version == expected).then(put).otherwise(version)`. |
| `append(key, data)` | Append to the value, creating it if absent. |
| `delete(key)`, `delete_if(key, expected)` | Remove; deleting an absent key succeeds and returns `Version(0)`. `delete_if` fails with `NamespaceVersionMismatch { current }` unless the key is at `expected`. |
| `scan(prefix, cursor, limit)`, `range(start..end, cursor, limit)` | Ordered keys and entries, one page at a time; each page is consistent at its revision, but pages may see different revisions. |
| `txn()` | `when(Compare…)` conditions, then `then(Op…)` or `otherwise(Op…)`; all-or-nothing in one log entry, returning `TxnResult { succeeded, responses, revision }`. Ops run in order and see each other's writes. The keys and data of the whole transaction count against `max_write_bytes`, and so do the values it reads (`TooLarge`); the quota is checked after the last op. Nested transactions aren't allowed. |
| `put_fenced(&lease, key, value)`, `txn().fenced(&lease)` | As above, plus the namespace's fence check for that lease. |
| `watch(prefix)`, `watch_from(prefix, revision)` | A `KvWatch` whose `next()` gives `KvEvent::Put { revision, key, value }`, `Append { revision, key, data }`, `Delete { revision, key }` or `Resync { revision }`. A key's version after a put or append is `Version(revision)`. Appends carry the appended data, not the whole value, so an event stays as small as the write. |

**Guarantees.**

- **Single-namespace consistency:** linearizable reads and writes; transactions are atomic and isolated, because each is a single log entry.
- **Ordering:** watches deliver each replica's events in revision order, with no gaps except an explicit `Resync`.
- **Not provided:** no ordering or atomicity across namespaces.

**Typical uses:**

- Small shared config.
- Leader-held job state written with `put_fenced`.
- Membership-adjacent registries.
- Locks with `put_if(key, None, …)` combined with a lease.

## File system (volumes)

Feature `volumes`. A volume is a namespace of kind `Volume`. `quorumfs-volume` is a thin layer over the store that checks paths and turns file calls into namespace commands. It doesn't depend on `quorumfs-kv`.

| File call | Namespace command |
| --- | --- |
| `write(path, bytes)` | `Put` |
| `write_if(path, expected, bytes)` | `Txn` comparing the version, then `Put` |
| `write_fenced(&lease, path, bytes)` | `Put` with `fence` |
| `append(path, bytes)` | `Append` |
| `rename(from, to)` | `Move` |
| `delete(path)` | `Delete` |
| `read(path)` | a read in pieces, returning `FileContent`: a cheap handle on the pieces that implements `Buf`, with `version()`, `len()` and `to_bytes()` |
| `list(prefix)` | a prefix scan of keys only, all pages, returning the paths |
| `watch(prefix)`, `watch_from(prefix, revision)` | namespace watch, mapped to `FsEvent::Written { revision, path }` (a put, an append, or a rename's target), `FsEvent::Deleted { revision, path }` (a delete, or a rename's source) and `FsEvent::Resync { revision }` |

**Paths.** A path is UTF-8 and `/`-separated, with no leading `/`, no empty segments, no `.` or `..` segments, and at most 1,024 bytes; anything else is `InvalidPath`. A `list` or `watch` prefix is empty, a path, or a path followed by `/`. The rules are checked in the volume API and again in apply for `Volume` namespaces, so no client version can store an invalid path. The namespace is flat: directories are implicit prefixes, `list(prefix)` returns every path that starts with `prefix`, and `rename` moves one file.

**What volumes add over a KV namespace.**

- **Path rules:** a volume accepts only valid paths.
- **Larger writes:** the default `max_write_bytes` is larger.
- **File-shaped results and events:** results and events use file types.

Everything else is shared with KV namespaces through the store: replication, repair, recovery, quotas, read modes, conditional and fenced writes.

## Cache

Feature `cache`. A cache is a named, in-memory map from keys to values, partitioned across the cluster. Unlike a namespace, a cache isn't one Raft group held whole on each replica: its keys are split into partitions, each partition has copies on a few nodes, and writes are copied from a partition's primary to its backups without consensus. A cache can therefore grow with the cluster. In exchange, an entry may expire, be evicted, or vanish when every copy of its partition is lost.

Keys follow the KV rules: 1 to 1,024 arbitrary bytes, otherwise `InvalidKey`.

![Cache partitions: keys hash to partitions, the control group's partition table names each partition's primary and backups, and near caches sit on every node](docs/diagrams/10-cache-partitions.svg)

### Partitions and the partition table

- **Partitions:** every cache in a cluster uses the same `cache_partitions` partitions (default 256, fixed at bootstrap). A key's partition is `xxh3_64(key) mod cache_partitions`. The hash and its seed are part of the protocol, so every node and every version maps keys the same way.
- **Partition table:** the control group holds one table for all caches: `partition → { epoch, copies: [ProcessId], in_sync: [ProcessId] }`. `copies[0]` is the primary. A cache with `replicas = r` uses the first `r` copies, and the table keeps as many copies as the largest `replicas` of any cache.
- **One stream per partition:** a primary streams a partition's writes, for every cache, to the partition's backups. A backup in position `i` receives only the caches whose `replicas` is above `i`.
- **Epochs:** every table change for a partition increments its epoch. Epochs carry `cluster_epoch` in their top bits, like tokens, so they never go backwards, including across control-group recovery.
- **Placement:** the control leader assigns primaries and backups evenly across nodes, spreads a partition's copies across `spread_by` values (zones) when possible, and keeps every node within its cache budget.
- **Distribution:** every node pulls the table from the control leader every 200 ms, sending the generation it has, and at once when a request finds it stale. A request sent with a stale table reaches a node that isn't the primary, which answers `NotOwner { epoch }`; the handle refreshes its table and resends.

### Writes and reads

1. The handle hashes the key, finds the partition's primary in its table, and sends the command there, or handles it locally if this node is the primary. Cache commands carry `(client, seq)` like namespace commands.
2. The primary checks that it holds a valid node lease and the partition's current epoch, and that the key and value fit `max_entry_bytes`. It applies the command to its copy, assigns the next version, and streams the change to the partition's in-sync backups.
3. Once every in-sync backup has acknowledged, the write becomes visible to reads and the call returns its `CacheVersion`. The primary then sends invalidations to the near caches that hold the key.

- **Retries apply once:** the session table of recent results per client is part of the partition's replicated state, so a resent `put_if` or `delete` takes effect once, even across a failover.
- **Versions:** a `CacheVersion` is `(partition epoch, sequence)`, compared lexicographically, and the sequence restarts with each new epoch. A key's versions therefore only grow, across failovers too. `put_if(key, None, value)` creates only if absent.
- **Slow backups:** if a backup doesn't acknowledge within `backup_timeout`, the primary proposes `ShrinkInSync { partition, epoch, process }` and waits for it to commit before acknowledging writes without that backup. Only in-sync copies can be promoted, so dropping a backup can never lose an acknowledged write. A backup that catches up rejoins with `ExpandInSync`.
- **Reads:** `CacheRead::Primary` reads the primary, and is linearizable per key within the timing assumptions. While a partition's primary is unreachable, primary reads wait for failover: a backup may hold a write the primary never applied, or, once dropped from the in-sync set, miss one, so reading it could go back in time. `CacheRead::Nearest` reads the closest in-sync copy (this node's own first), which may be stale, and stays available meanwhile.
- **Primary tenures:** a primary serves a partition only within a tenure, started on a table freshly fetched from the control leader and tied to the epoch of its node lease. Any lapse of the node lease, even one renewed later, ends the tenure, so a primary that was paused past failover serves nothing until it has learned the new table.
- **TTL and eviction:** the primary decides both, and streams expiries and evictions to backups like deletes. TTLs travel as remaining durations, so no wall clock is involved. Each copy of a partition holds at most its share of the cache's `max_bytes` (`max_bytes / cache_partitions`), and the primary evicts approximately least-recently-used entries to stay under it. A full cache evicts; it never fails a write with `QuotaExceeded`.

![Cache write path through the primary and in-sync backups, near-cache invalidation, and failover when a primary's node lease expires](docs/diagrams/11-cache-write-and-failover.svg)

### Near cache

A cache created with `near_cache(NearCache::new(max_bytes).max_staleness(d))` keeps a local copy of recently read entries on every node, so repeat reads skip the network. Whether a cache has a near cache, and its size and staleness, are fixed when the cache is created.

- **Filling:** a `get` that misses the near cache reads the primary and keeps the result locally.
- **Invalidation:** a near read subscribes the node to the partition's primary for `max_staleness`. Each primary sends key invalidations, on their own transport service, after it acknowledges writes and deletes, and after expiries and evictions. A node drops all near entries of a partition when the partition's epoch changes, and drops a read's result if an invalidation for the partition arrived while the read was in flight.
- **Bounded staleness:** invalidations are best-effort, so every near entry also expires `max_staleness` after it was read from the primary. A near read is never older than that.
- **Own writes:** a node's own write or delete updates or drops its near entry before the call returns, so a node always reads its own writes.
- **Bypass:** `get_with(key, CacheRead::Primary)` skips the near cache.
- **Memory:** every node reserves the near cache's `max_bytes` from its cache budget when the cache is created.

### Failover and rebalancing

The control leader runs these. Every table change is a control-group entry whose precondition is the partition's expected epoch, so a deposed leader's stale change can't apply.

- **Primary lost:** when the primary's process restarts (`Rename` with a new incarnation), or the control leader judges its node lease expired and then waits `node_lease_ttl × max_clock_drift` more, the leader promotes an in-sync backup, bumps the epoch and commits the new table. By then the old primary has stopped serving, because its node lease has lapsed. The leader prefers the backup with the highest version, which may also hold writes that were never acknowledged. Writes and primary reads to the partition wait, up to their deadline, until the promotion; `Nearest` reads are served from backups meanwhile.
- **Backup lost:** the primary drops it from the in-sync set, as for a slow backup. The control leader then assigns a new backup, which copies the partition from the primary, follows its live writes, and joins the in-sync set.
- **No copy left:** with `replicas = 1`, or when no in-sync backup survives, the control leader assigns a new, empty primary. The partition's entries are lost, in every cache.
- **Node joins:** the control leader moves partitions to it, up to `max_moves` (16) at a time, until copies per node differ by at most one, never putting two copies in one zone where there weren't before. A moving partition gets the new node as its joining copy (`Join`), which holds the position of the copy it replaces: it copies the partition from the primary, follows its live writes, and joins the in-sync set. The primary then swaps it in with one table change. When the primary hands off its own copy, it stops serving the partition at that epoch first, for good, so the old and new primaries never serve at once.
- **`leave()`:** the node is marked draining (`Drain`), takes no new copies, and hands each of its copies off the same way before it leaves, so no partition runs a copy short. If no copy moves for 10 s, or every other node already holds a copy of each of its partitions, `leave()` fails with `NoReplacementTarget`, unless `shrink` lets it go anyway.
- **Control-group recovery:** every node reports the partitions it holds with their epochs and versions, and the new control leader rebuilds the table from the highest epoch per partition before it makes any other change.

### Cache config and failure semantics

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `max_bytes` | `u64` | required (`CacheConfig::new`) | Cap on keys plus values for one copy of the cache, across the cluster. Each copy of a partition holds at most `max_bytes / cache_partitions` and evicts to stay under it. Fixed at creation. |
| `replicas` | `u8` | 2 | Copies of each partition: a primary plus `replicas − 1` backups. `1` means no backup. Creation fails with `NotEnoughReplicas` if fewer nodes can hold a copy. |
| `default_ttl` | `Option<Duration>` | `None` | TTL for puts that don't set one. `None` keeps entries until they are deleted or evicted. |
| `max_entry_bytes` | `u64` | 1 MiB | Largest key plus value; larger ones fail with `TooLarge`. |
| `near_cache` | `Option<NearCache>` | `None` | A local copy on every node, with its own `max_bytes` and `max_staleness`. Fixed at creation. |
| `default_read` | `CacheRead` | `Primary` | Read mode when the caller doesn't pass one. |
| `spread_by` | `Option<String>` | `Some("zone")` | Node tag that a partition's copies are spread across when possible. |
| `backup_timeout` | `Duration` | 1 s | How long a primary waits for a backup before removing it from the in-sync set. |

**Memory budget.** Each node's cache budget comes from `cache_memory`, and is shared by all caches. When a cache is created, the control leader reserves on every node the near cache's `max_bytes`, plus `max_bytes / cache_partitions` for each partition copy the node holds for that cache. Creation fails with `NotEnoughCapacity` if any node's reservations would pass its budget. Rebalancing moves reservations along with the copies, and never moves a copy to a node it wouldn't fit.

**Guarantees.**

- **Durability:** an acknowledged write survives the loss of all but one in-sync copy of its partition, until it is overwritten, deleted, expired or evicted.
- **Primary reads:** linearizable per key, within the timing assumptions.
- **Other reads:** `Nearest` reads may be stale; near-cache reads are never older than `max_staleness`.
- **Not provided:** no transactions, scans, watches or fenced writes on caches in v1. Caches never go to disk.

**What survives what**

| Event | Outcome |
| --- | --- |
| A backup dies | Writes to its partitions pause for up to `backup_timeout`, then continue on the remaining copies. A new backup is filled from the primary. |
| A primary dies | Writes to its partitions wait until its node lease expires (about `node_lease_ttl`), then an in-sync backup is promoted. `Nearest` reads are served from backups meanwhile; primary reads wait. A restart fails over at once. |
| Every copy of a partition dies | That partition's entries are lost, in every cache. A new, empty primary is assigned. |
| A node leaves with `leave()` | Its partition copies are handed off first; nothing is lost. |
| A network partition | Primaries on the side without the control group lose their node leases and stop serving; the side with it promotes backups. |
| Control group loses its majority | Caches keep serving until node leases expire, then stop cluster-wide until `force_recover_control`. No failover or rebalancing meanwhile. |
| Full cluster restart | Every cache is lost with the control group. Bootstrap a new cluster; `cluster.cache()` recreates each cache, empty. |

## Notifications

Feature `notifications`, built in [M12](#milestones). Nodes send each other small, unimportant notifications: cache warm-ups, nudges, work hints. Delivery is best-effort, in memory and at most once. This is not a message queue: nothing is stored durably, acknowledged by the app or redelivered, and a notification can be lost.

| Need | Use |
| --- | --- |
| A change feed that must not lose events: ordered, resumable from a revision | A KV or volume watch (`kv.watch`, `vol.watch`) |
| A hint to whichever nodes are listening now, where losing one is fine | Notifications |

![Notifications: a subscriber registers its subscriptions with every peer; a one-to-one notification goes to one matching subscription and is gone, a one-to-many notification is held until its TTL ends and reaches late subscribers too](docs/diagrams/12-notifications.svg)

### The model

- **There are no queues to create.** A notification is sent to a name, such as `events`. The name is only an address: nothing is created, configured, owned or deleted, and nothing about it is in the control group.
- **Each notification carries its own rules:** its delivery (one-to-one or one-to-many), its TTL, string attributes and an opaque payload. Notifications with different deliveries and TTLs can share a name.
- **Any node can subscribe to a name, with a filter on the attributes.** A notification goes only to subscriptions whose name matches and whose filter matches its attributes. One node can hold several subscriptions, to the same name or to others.
- **One-to-one:** exactly one matching subscription receives the notification, at most once. Once received, it is gone. If no subscription matches, it waits until one does or until its TTL ends.
- **One-to-many:** every matching subscription receives its own copy, at most once, until the TTL ends. This includes subscriptions made after the notification was published. Once the TTL ends the notification is gone, and a subscription made later never receives it.

### Names, attributes and filters

- **Names:** 1 to 255 bytes of UTF-8, compared exactly and case-sensitively. There are no wildcards.
- **Attributes:** string keys and values; at most 32 per notification, 4 KiB in all.
- **Filters:** a conjunction of at most 16 conditions, with at most 4 KiB of keys and values in all, so a registration stays small. An empty filter (`Filter::all()`) matches every notification.
  - `eq(k, v)`: the attribute `k` is present and equal to `v`.
  - `contains(k, s)`: the attribute `k` is present and its value contains the substring `s`.
  - `exists(k)`: the attribute `k` is present, with any value.
- **Matching** is case-sensitive and byte-wise. There are no numeric comparisons and no regular expressions.

**Limits.** These are fixed constants, the same on every node, so publishers and receivers agree on them:

| Limit | Value |
| --- | --- |
| Payload | 64 KiB |
| Attributes | 32, 4 KiB in all |
| TTL | more than zero, at most 1 hour; default 30 s |
| Subscriptions per node | 256 |
| Buffer per subscription | 1,024 notifications or 4 MiB, whichever comes first |

An invalid name, TTL or filter fails with `Config`; a payload or attributes over their limits fail with `TooLarge`; a subscription past the 256th on a node fails with `Overloaded`.

### Delivery

**One-to-one.**

- The publisher offers the notification to one matching subscription at a time, rotating among them.
- The outcome of an offer decides what happens next:

  | Outcome of the offer | Next step |
  | --- | --- |
  | Accepted | The notification is gone. |
  | Not sent (the connection failed before the request was fully written) | Offer it to the next subscription. |
  | Refused (the buffer is full, the subscription has ended, or the request came late; see [How it works](#how-it-works)) | Offer it to the next subscription. |
  | Unknown (the reply was lost, or the deadline passed after sending) | Count it as delivered. The notification is gone. |

- So a one-to-one notification reaches at most one subscription: sometimes none, never two.
- If no subscription matches, or every one refuses, the notification waits. It is offered again when a matching subscription registers, or after a short backoff, until its TTL ends.

**One-to-many.**

- The publisher sends a copy to each matching subscription. When several subscriptions on one node match, one request carries the notification and each subscription gets its own copy.
- The publisher remembers which subscriptions already have the notification, and an unknown outcome counts as delivered, so each subscription receives it at most once.
- A subscription whose registration reaches the publisher before the TTL ends receives the notification then.
- A full buffer drops its oldest one-to-many notification to make room: one-to-many is for the latest news. One-to-one notifications in the buffer were promised to it alone, so they stay; a buffer full of them refuses the new copy.

**Order.** One publisher's one-to-many notifications reach one subscription in the order they were published, with gaps where some were lost: a subscription refuses one older than the newest it took. One-to-one notifications follow publish order too, except one offered again: after a refusal or an offer that wasn't sent, it may reach a subscription after newer ones. Holding it to order would make it useless to every subscription that took a newer one, so a full buffer could never pass its notifications on. There is no order between publishers.

**Clocks.** A TTL runs on the publisher's monotonic clock, from the moment of publishing. No wall clock is read. The receiver still has to know when a notification expires, without reading the publisher's clock:

- The publisher sends a notification only with at least 10 ms left, and gives the request a deadline of at most half the time left (and at most the RPC timeout, 1 s). A request that wasn't fully written by its deadline is never handled (QUIC resets it), and the simulated transport drops any request at its deadline. Over QUIC, a request fully written can still arrive after its deadline if the network holds it longer, as a retransmission might: the bound below assumes it doesn't, like the other timing assumptions, and a notification in such a request may be received up to that delay late.
- Each notification in the request carries its *window*: the time it has left less the request's deadline. On arrival, the receiver shrinks the window by three times `max_clock_drift` (its clock may run slow, the publisher's fast, and the deadline ran on the publisher's runtime) and keeps the notification until then, on its own clock.
- `recv()` skips a buffered notification past that point. So, within the timing assumptions, no subscription receives a notification after its TTL ends on the publisher's clock.
- A notification near its expiry gets a short deadline, so it travels in a request of its own rather than shortening the deadline of others.

### How it works

Each notification stays in the memory of the node that published it until it is delivered or expires. There is no owner node, no catalog and no Raft: only membership (who is alive) and the transport.

**Registrations are soft state.**

- Each node sends its whole set of subscriptions, each with its id, name and filter, to every live peer: at once when the set changes, and every 2 s as a renewal.
- A publisher keeps a node's registration until it misses three renewals (7 s without one), SWIM reports the node down, or a newer set replaces it. Each set carries a version that grows with every change, so a set that arrives late never replaces a newer one, and an empty set takes the registration back.
- A node's own subscriptions are registered locally too, so a publisher delivers to itself without the network.
- Registrations are keyed by `ProcessId`. A process restarted at the same address starts with no subscriptions, and a receiver refuses a delivery addressed to another process, so nothing meant for the old process reaches the new one.

**Sending.**

- Each publisher keeps one ordered sending task per subscriber process, which is what keeps per-publisher order. The task batches what queued up behind a request: up to 64 notifications or 4 MiB in one request.
- A `Deliver` request names its target process, its own number, and per notification: the notification's sequence number, delivery, window, attributes, payload, and the subscription ids it is for.
- The receiver checks the target process and that each subscription is still live, puts the notification in each subscription's buffer, and answers per subscription: `Accepted`, `Repeat` (it took this one-to-many notification already), or `Refused(reason)`.
- **Requests are numbered.** A publisher numbers its delivery requests in the order it sends them, and a receiver remembers the last request it took from each publisher and its answer. A repeat of that request (a duplicate on the network) gets the same answer and takes nothing twice; an older request (a late copy, sent before one already taken) is refused whole as `Late`, so nothing in it was taken and its notifications may be offered again. This is what keeps one-to-one at most once when the network duplicates a request.
- One-to-one notifications that no subscription took wait 250 ms before they are offered again to the subscriptions that refused them, unless a matching subscription registers first.
- **Telling "not sent" from "unknown".** One-to-one must know whether a failed request may have reached the receiver, so the transport splits its failures:
  - `Unreachable`: the request was never fully written (`send.finish()` hadn't returned), including a deadline that passed before then. A QUIC receiver dispatches a request only once it has read it to the end of its stream, so the handler never saw it.
  - `Lost`: the request was fully written, then the connection failed before the response arrived. The handler may have run.
  - `Timeout`: the deadline passed after the request was fully written. The handler may have run.

  `TransportError` is `#[non_exhaustive]`, and every existing caller (control calls, Raft, the store, the cache) handles `Lost` as it handles `Unreachable`. The simulated transport makes the same distinction when a request's deadline passes: `Unreachable` if no copy of the request reached a handler, `Lost` if the response was lost, `Timeout` if the handler hadn't answered. A duplicated request may reach a handler even when its first copy is lost, so it is never `Unreachable`.

**Routing.** The notification service runs on transport service 6. A node without notifications has no handler there and answers `NoService`. A subscriber ignores that answer to a registration, and a publisher never sends to a node that hasn't registered.

**Partitions.** A subscriber cut off from a publisher stops renewing its registration, and the publisher drops it. A one-to-one notification then goes to another matching subscription. A one-to-many notification is still held: if the partition heals before its TTL ends, the subscriber registers again and receives its copy then.

**Memory.**

- `notification_memory` bounds what a node has published and still holds: payloads, attributes, the name and a per-entry overhead of 256 bytes. A publish that wouldn't fit returns `Overloaded`; nothing already held is dropped for it.
- Receive buffers are bounded by the per-subscription limits and the subscriptions-per-node limit.
- Registrations from peers are bounded by the same limits, which the receiver enforces.

**Leaving.** `leave()` sends an empty registration to every peer, ends local subscriptions with `Shutdown`, and drops held notifications.

### Notification guarantees and losses

**Guarantees.**

- **At most once:** a one-to-one notification is received by at most one subscription; a one-to-many notification is received at most once by each subscription.
- **Expiry:** no subscription receives a notification after its TTL ends, measured on the publisher's clock.
- **Order:** per publisher and per subscription, in publish order, with gaps, for one-to-many; one-to-one too, except a notification offered again after a failed offer (see [Delivery](#delivery)).
- **Identity:** a restarted process never receives what was meant for its previous life.
- **Not provided:** durability, acknowledgement by the app, redelivery, order across publishers, and delivery to nodes that aren't subscribed when the TTL ends.

**What is lost, by design**

| Event | Outcome |
| --- | --- |
| The publisher crashes, restarts or leaves | Every notification it still holds is lost. |
| A one-to-one offer's outcome is unknown | The notification counts as delivered, and may have reached no one. |
| A subscription ends, or its process stops | The notifications in its buffer are lost. |
| A subscription's buffer is full | One-to-many drops its oldest notification; one-to-one is refused and offered elsewhere. |
| The TTL ends before delivery | The notification is gone, for every subscription. |
| The app crashes after `recv()` returns | The notification is gone; nothing redelivers it. |
| A network partition | Subscribers out of reach are dropped after three missed renewals. One-to-one goes to another subscription; one-to-many reaches them if the partition heals before the TTL ends. |
| Control group loses its majority, or `force_recover_control` | No effect: notifications don't use the control group. |

## Cluster config and operations

| Field | Applies | Default | Meaning |
| --- | --- | --- | --- |
| `node_lease_ttl` | always | 10 s | Node lease length; renewed every `ttl / 3`. |
| `lease_margin` | always | 2 s | Safety margin for node leases and leases. Must be at least `2 × ttl × max_clock_drift` plus the longest pause to tolerate. |
| `max_clock_drift` | always | 1% | Assumed bound on monotonic clock-rate difference. |
| `leave_timeout` | always | 5 min | How long `leave()` waits for a replacement target. |
| `runtime` | always | `Dedicated { threads: 2 }` | See [Runtime isolation](#runtime-isolation). |
| `store_memory` | `kv` or `volumes` | required | Bytes this node may reserve for namespace replicas. |
| `cache_memory` | `cache` | required | Bytes this node may reserve for cache partitions and near caches. |
| `cache_partitions` | `cache` | 256 | Partitions shared by every cache. Fixed at bootstrap. |
| `notification_memory` | `notifications` | unset | Bytes this node may hold for notifications it has published and not yet delivered. Setting it turns notifications on for this node; unset, `cluster.notifications()` returns `NotEnabled`. Per node, not per cluster. |

**`cluster.leave()`** runs these steps:

1. If this node is a control voter, the control leader adds a replacement voter and removes this node. If this node is the control leader, it transfers leadership first.
2. With the store, for each hosted namespace:
   1. If this node is the leader, transfer leadership.
   2. Ask the control leader for a replacement. The namespace leader adds it as a learner, then promotes it and removes this node.
   3. Wait until the full replica count is restored.
3. With the cache, for each partition copy this node holds: the control leader assigns a replacement, which copies the partition and joins the in-sync set; then a table change removes this node, moving the primary role first if this node holds it.
4. With notifications, send an empty registration to every peer, end local subscriptions and drop held notifications. Nothing is handed off.
5. Release held leases and the node lease, then leave Foca.

Each wait is bounded by `leave_timeout`, after which `leave()` fails with `NoReplacementTarget` unless `LeaveOptions { shrink: true }` is set. With shrink, namespaces and partitions run one copy short until the node returns.

**Correlated failures are the main risk.** Deploys, node pools and power events kill many nodes at once. Kubernetes guidance, for every profile:

- Use a `preStop` hook that calls `leave()`. Because `leave()` blocks until hand-off finishes, the rollout can't move on while this node's duties are still being transferred.
- Set `terminationGracePeriodSeconds` above the time `leave()` needs: seconds for the core only, or the time to stream this node's largest namespaces and its cache partitions. If the grace period kills `leave()`, the exit counts as a crash.
- Make the readiness probe `cluster.health()`: ready once joined and holding a node lease, so the next `leave()` has a target. With only `replicas` pods, so that a leaving pod shrinks, also require that nothing is under-replicated, so a rollout restarts the next pod only once the last one holds its copies again. The deployment kit (`deploy/`) does this; it leaves on SIGTERM rather than in a `preStop` hook.
- Use a PodDisruptionBudget with `maxUnavailable: 1`.
- With the store or the cache, run at least `replicas + 1` pods for the largest `replicas` in use, or use `maxSurge: 1` so the rollout adds a spare. `health()` also reports the cluster's under-replicated namespaces and partitions for alerts and rollout tooling.
- Spread pods across zones, so control voters, `spread_by` replicas and partition copies land in different zones.
- Every pod in one cluster must use the same profile. Apps that need different profiles run separate clusters, each with its own `cluster_id`, seeds and ports.

**Core failure summary.**

| Event | Outcome |
| --- | --- |
| A minority of control voters dies | Leases and renewals continue; the control leader replaces the voters. |
| Control group loses its majority | No grants or renewals. Held leases are lost after `ttl − lease_margin`, so `lost()` resolves on every holder. Membership events continue. Recover with `force_recover_control`. |
| A lease holder dies or pauses | The lease is granted elsewhere after its TTL, with a higher token. |
| Full cluster restart | The control group is rebuilt by bootstrap; leases start over under a new cluster. |

### Metrics

quorumfs records through the `metrics` facade and exports nothing itself: the app installs a recorder, such as the Prometheus exporter. The facade's `guide::metrics` page is the reference for names, types and labels.

- **Events** are counted where they happen, once per event across the cluster, so sums over nodes are exact:
  - Raft elections per group kind (`control`, `namespace`), by the node that stood: its term rose in a vote for itself.
  - Node-lease and lease renewals (succeeded or failed), and leases lost.
  - Fenced writes refused, by the node that wrote.
  - Cache reads and near-cache reads (hit or miss), evictions on the primary, failovers by the control leader (applied table changes that replace a dead primary), and in-sync shrinks by the primary.
  - Notifications, by the publisher: published (`quorumfs_notifications_published_total{delivery}`), offers by result (`quorumfs_notifications_delivered_total{delivery, result}`, where `result` is `accepted`, `refused`, `not_sent` or `unknown`) and expiries (`quorumfs_notifications_expired_total{delivery}`). By the receiver: notifications dropped from a buffer (`quorumfs_notifications_dropped_total{reason}`: `full`, `ended` or `expired`).
- **Samples** are taken every second on each node's runtime:
  - Memory per pool (`store`, `cache`): budget, reserved and used.
  - Notifications: bytes held against `notification_memory` (`quorumfs_notifications_held_bytes`) and local subscriptions (`quorumfs_notifications_subscriptions`).
  - Under-replication: the number of namespaces and partitions short of copies, how long the oldest has been short, and a histogram of repair durations. Only the control leader reports these, so a repair isn't counted once per node; a new leader times from its first sample.
- **Under-replicated** means, from the tables every node holds and the processes gossip sees: a namespace with fewer voters on live processes than `replicas`; a partition with fewer in-sync copies on live processes than its caches' largest `replicas`. `health()` uses the same test, on every node.
- Labels are bounded: group kinds, pools, results, deliveries, reasons and cache names. Namespace names, notification names, attributes and payloads aren't labels.

## Compatibility and upgrades

Wire and log encodings use postcard, which is not self-describing, so compatibility is explicit:

- **Version negotiation:** every node advertises a supported range `[min_proto, max_proto]` and its profile in `NodeMeta`. On QUIC it offers one ALPN id per version, `quorumfs/{version}/{profile}/{cluster tag}`, newest first. Peers with no overlapping version, another profile or another cluster share no id, so the TLS handshake itself fails (`no_application_protocol`) and no request is ever sent.
- **Activating new versions:** the control group records `active_proto`. It is raised by a Raft write only after every member supports the new version. No node proposes a `StoreOp` variant, `Compare` variant, control or extension entry, cache message, or other message newer than `active_proto`.
- **Encoding rules:** enum variants are append-only. Never add fields to an existing message or entry; add a new variant or message instead. Extension entries are tagged by their fixed `ExtId`, so each extension evolves its own encoding independently.
- **Partition hash:** the key-to-partition hash and its seed never change within a major version; changing them would move every cache key.
- **Snapshot formats:** snapshot streams and sink snapshots start with a format version, and readers support the current and previous formats. Control snapshots version each extension section separately.
- **Supported upgrades:** rolling upgrades between adjacent minor versions (N ↔ N+1) within a profile. Features new in N+1 activate only once no N node remains.
- **Tested against the last release:** CI builds the last release from crates.io next to the current tree (`compat/`, a workspace of its own) and upgrades a three-node cluster of it one node at a time, over real QUIC, with a KV namespace, a cache and a named lease. After every step the data is all there, the cluster is fully replicated, the lease has one holder and its fencing tokens rise.

As built (M10): protocol 2 is the first raise. It brings forced control recovery, sink restores (`Restore` and `Adopt` store entries), store deletion tombstones, control snapshot format 2 (the core records recoveries) and store section format 2. The control leader raises `active_proto` to the highest version every gossip member speaks, and refuses a Raft id to a node whose range doesn't include the active version. A new cluster starts at the newest version its bootstrap node speaks, so a cluster that must admit older nodes is bootstrapped by one of them. `ApplyContext` carries `active_proto`, so apply behavior that older nodes lack (tombstones) waits for it; `ControlExtension::snapshot_format(proto)` and `snapshot(proto)` write a section every node speaking `proto` can read. Sink blobs start with a magic and a format version (1).

**Notifications.** They need no `active_proto` raise to start: they add nothing to the control group, its log or its snapshots, and a node without them answers transport service 6 with `NoService`, which its peers ignore. So they can be turned on in a running cluster node by node, and can ship in a patch release. Their requests and replies are new postcard enums, append-only like every other encoding; a later change that older nodes can't decode is gated on `active_proto`, as for other services.

**Changing profile.** A cluster's profile can't change in place. To add or remove an extension, bootstrap a new cluster with the new profile, a new `cluster_id` and new ports, and move the app over. Lease tokens start over there, so external systems that check tokens must accept the new cluster's tokens; resetting their high-water mark is the app's decision. To keep KV data or volumes, export them with a snapshot sink and restore them into the new cluster with `restore_namespace`. Caches start empty in the new cluster.

## Security

- **Transport:** QUIC uses mutual TLS 1.3 (rustls with aws-lc-rs). Each node presents a certificate signed by the cluster CA from `TlsConfig`, and peers reject anything else. Peers are dialled by IP address, so certificates are checked against one shared DNS name, `quorumfs` by default (`TlsConfig::server_name` changes it): every node certificate carries it as a subject alternative name. A self-signed mode exists only behind the `dev-insecure` feature. For clusters without a PKI, the `certs` feature adds `ClusterCa`: a CA whose certificate and key the operator keeps, which issues node certificates with the shared name. Its subject is fixed, so a CA loaded back from PEM signs exactly as the one generated; loading checks that a probe certificate verifies against the CA certificate.
- **Gossip:** authenticated with HMAC and replay protection, as described under Foca. `cluster_id` and profile keep clusters that share a network apart.
- **Operator calls:** `force_recover*`, `restore_namespace`, `delete_namespace` and `delete_cache` are Rust calls inside the app. quorumfs exposes no remote admin endpoint, so access control is the app's job.
- **Data access:** any node in the cluster can read and write every namespace and every cache; there is no per-namespace or per-cache access control in v1. Likewise, any node can publish to and subscribe to any notification name.

## Crate layout and dependencies

A Cargo workspace with one public facade crate and internal crates per part, so each can be tested alone. Extensions depend on the core and never on each other:

- `quorumfs-kv` → `quorumfs-store` → `quorumfs-control`
- `quorumfs-volume` → `quorumfs-store` → `quorumfs-control`
- `quorumfs-cache` → `quorumfs-control`
- `quorumfs-notify` → `quorumfs-membership` and `quorumfs-transport` (no control group)

Nothing depends on a crate above it, and the facade pulls in each extension crate, and `quorumfs-notify`, only with its feature.

```text
quorumfs/
├── Cargo.toml                 # workspace
├── crates/
│   ├── quorumfs/              # public facade: Cluster, Lease, errors, runtime; Kv behind `kv`,
│   │                          #   Volume behind `volumes`, Cache behind `cache`
│   ├── quorumfs-membership/   # Foca runtime, NodeId, NodeMeta, gossip auth, discovery providers
│   ├── quorumfs-transport/    # Transport trait; QUIC pool, framing, version/profile handshake, routing;
│   │                          #   DatagramSocket and Clock, so tests can swap the network and time
│   ├── quorumfs-raft/         # MemLogStore, RaftNetworkV2, GroupRouter, Group, snapshots (generic)
│   ├── quorumfs-control/      # ControlState, extension registry, ControlExtension, IDs, node leases, leases
│   ├── quorumfs-store/        # Store extension, NamespaceTree, sessions, fences, namespace manager,
│   │                          #   placement/repair/recovery, forwarding, watches, sinks
│   ├── quorumfs-kv/           # KV API over store namespaces: keys, transactions, KvEvent
│   ├── quorumfs-volume/       # file API over store namespaces: path rules, FileContent, FsEvent
│   ├── quorumfs-cache/        # Cache extension, partition table, partition manager, in-sync replication,
│   │                          #   failover, rebalancing, eviction, near cache, Cache API
│   ├── quorumfs-notify/       # registrations, filters, held notifications, delivery tasks
│   └── quorumfs-testkit/      # simulated cluster, network and clocks, fault injection, history checkers
└── examples/
    ├── leader-job.rs          # core only (default features)
    ├── session-cache.rs       # cache (--features cache)
    ├── config-store.rs        # kv (--features kv)
    └── three-nodes.rs         # kv + volumes + cache (--all-features)
```

![Crate dependency graph: the core crates, the store shared by quorumfs-kv and quorumfs-volume, and quorumfs-cache directly on the core](docs/diagrams/08-crates-and-features.svg)

| Dependency | Needed by | Used for |
| --- | --- | --- |
| `tokio` | core | Runtime, timers, channels |
| `foca` `=2.0.0` (default features off; `std`, `tracing`, `postcard-codec`) | core | SWIM membership |
| `openraft` `=0.10.2` (default features off; `serde`, `tokio-rt`) | core | Raft for the control group and namespaces |
| `quinn` + `rustls` (aws-lc-rs provider) | core | QUIC transport with mutual TLS |
| `serde` + `postcard` | core | Wire and snapshot encoding |
| `hmac` + `sha2` | core | Gossip authentication |
| `bytes` | core | Shared buffers |
| `tokio-util` (`time`) | core | `DelayQueue` for Foca's timers |
| `rand` 0.10 | core | Foca's random choices (Foca 2.0 takes a rand 0.10 generator) |
| `tracing`, `metrics` | core | Observability |
| `thiserror` | core | Error types |
| `imbl` (the maintained fork of `im`) | `kv`, `volumes` | Persistent maps and chunk vectors for cheap snapshots |
| `xxhash-rust` | `cache` | Key-to-partition hash |
| `kube` | `k8s` feature (planned) | Kubernetes discovery |
| `mdns-sd` | `mdns` feature (planned) | LAN discovery |
| `rcgen` | `certs` and `dev-insecure` features, testkit | Cluster CA, self-signed and test certificates |
| `proptest` | dev | Property tests |

DNS discovery uses the system resolver (`tokio::net::lookup_host`) instead of `hickory-resolver`: a headless service's records are all it needs.

The workspace uses edition 2024 and an MSRV of Rust 1.88, the minimum both foca 2.0 and openraft 0.10 require. CI checks the MSRV.

## Milestones

Thirteen phases, each ending in a test that proves it before the next one starts. Each part is complete before work on the next begins:

- the core after M3;
- the cache after M5;
- the key-value store after M8;
- volumes after M9;
- notifications after M12.

Hand Claude Code one milestone at a time, with this doc in the repo.

![Milestones M0 to M11 with their exit tests, and where the core and each extension are complete](docs/diagrams/09-milestones.svg)

**M0 — Workspace skeleton**

- [x] Create the workspace and crate stubs from the layout above; MSRV and edition pinned; `kv`, `volumes`, `cache`, `k8s`, `mdns`, `dev-insecure` features declared, with empty default features.
- [x] CI: `cargo fmt --check`, `clippy -D warnings`, and `cargo test` for five feature sets: none, `--features cache`, `--features kv`, `--features volumes`, and `--all-features`.
- [x] Pin exact `foca` and `openraft` versions; check every trait and method name in this doc against them and update the doc. (`foca =2.0.0`, `openraft =0.10.2`.)
- [x] Check that the crate name is available; publish it with 0.1.0, not as a placeholder. (All ten names were free on Dec 3, 2026. The first version published was 0.1.1, on Dec 5, 2026, dual MIT/Apache-2.0.)

* Exit: CI green on an empty workspace in all five feature sets.

**M1 — Testkit and membership**

- [x] `Transport` trait with a QUIC implementation and a seeded in-memory simulation (drop, delay, duplicate, reorder, partition); controllable clocks with drift and pauses; history recorder.
- [x] Dedicated runtime and channel-based API plumbing.
- [x] `NodeId` with incarnation and renewal, seed query for `seen`, Foca runtime task over UDP, `DelayQueue` timers, gossip HMAC with replay window.
- [x] Static and DNS discovery; periodic re-announce to seeds.
- [x] `NodeMeta` broadcast with profile, and the `cluster.events()` stream.

* Exit: 5 simulated nodes converge; a killed node is reported down; a restarted node produces `Rename` with a new incarnation, even after its wall clock steps backwards; a node paused past suspicion produces `Rename` with the same incarnation.

**M2 — Control group**

- [x] `quorumfs-raft`: `MemLogStore` (passes openraft's storage test suite), QUIC `RaftNetworkV2`, `GroupRouter`; snapshots in one message for now (streaming moves to M6).
- [x] `ControlState` with the extension registry: `Ext { id, payload }` entries and per-extension snapshot sections; explicit bootstrap recording `cluster_id`, profile and `cluster_epoch`; Raft ID allocation; `ProcessId → RaftNodeId` map.
- [x] Profile and version checks in gossip and the QUIC handshake; `ProfileMismatch` from `join()` and `.bootstrap()`.
- [x] Control-voter self-repair; control part of `leave()`; node leases.

* Exit:
  - The control group bootstraps on one node and grows to 3 voters across zones.
  - Under random kills, one node at a time, Raft IDs stay unique and the voter set repairs itself.
  - Node leases survive control-leader changes.
  - A second `.bootstrap()` node started into an existing cluster joins it.
  - Nodes with different profiles refuse each other, with no Raft traffic exchanged.
  - Two test extensions registered together apply and snapshot their entries, and neither changes the encoding of the core's entries or the other's.

**M3 — Leases and fencing (core complete)**

- [x] `lead()`, compare-and-set grants, batched leader-confirmed renewal, `lost()`, `release()`, epoch-prefixed tokens, reserved `quorumfs/` names.
- [x] `health()`; the `leader-job` example.

* Exit:
  - Under partitions and control-leader changes, tokens strictly increase and no two grants share a token.
  - With drift and pauses within the assumptions, no holder believes it holds a lease after the control leader would grant it to someone else.
  - `leader-job` runs with default features, and the dependency tree contains no `quorumfs-store`, `quorumfs-kv`, `quorumfs-volume`, `quorumfs-cache` or `imbl`.

**M4 — Cache partitions and replication**

- [x] The `Cache` control extension: cache records and lifecycle (open or create, `ConfigMismatch`, `delete_cache`), the partition table with epochs, placement with zone spread, cache memory reservations.
- [x] Key hashing, routing with `NotOwner` refresh, sending commands from any node.
- [x] Primary-to-backup streaming with in-sync sets, `ShrinkInSync` and `ExpandInSync`, versions, retries applied once.
- [x] Failover on restart or node-lease expiry; TTLs and approximate-LRU eviction decided by the primary.
- [x] Cache API: `get`, `put`, `put_with_ttl`, `put_if`, `delete`, read modes.

* Exit:
  - 256 partitions are spread evenly, and no two copies of a partition share a zone when zones allow.
  - With `replicas = 2`, killing primaries one at a time while clients write and retry loses no acknowledged write and applies no command twice.
  - A paused former primary never serves a write after its partition has failed over.
  - A slow backup leaves the in-sync set and is never promoted while out of sync.
  - No copy holds more than its share of `max_bytes`, and no node reserves more than its cache budget.

**M5 — Cache complete**

- [x] Rebalancing when nodes join; partition hand-off in `leave()`.
- [x] Near cache: invalidation subscriptions, `max_staleness`, own-write handling.
- [x] The `session-cache` example.

* Exit:
  - Adding nodes moves partitions until placement is even, with writes continuing and none lost.
  - A rolling restart with `leave()` loses no acknowledged write.
  - Primary reads pass a per-key linearizability check under faults.
  - Near reads are never older than `max_staleness`, even with invalidations dropped, and a node always reads its own writes.
  - `session-cache` runs with `--features cache`, and the dependency tree contains no `quorumfs-store`, `quorumfs-kv`, `quorumfs-volume` or `imbl`.

**M6 — One replicated namespace**

- [x] `Command`, `StoreOp` (`Put`, `Append`, `Delete`, `Move`), session table, versions, `NamespaceTree` with chunked values and O(1) snapshots.
- [x] Streamed snapshots in `quorumfs-raft`: a header, then records on one QUIC stream, with no second serialized copy (moved from M2).
- [x] The `Store` control extension: namespace records and lifecycle (open or create, `ConfigMismatch`, `delete_namespace`), memory reservations with preconditions, placement with zone spread.
- [x] `.with(Kv)` and `store_memory`; basic `Kv` API (`get`, `put`, `delete`, `scan`, and `append`); forwarding from nodes that hold no replica.

* Exit:
  - A 3-replica namespace is placed on 3 distinct nodes across zones.
  - Linearizable put and get work.
  - Killing the leader mid-write while clients retry loses no acknowledged write and duplicates no append.
  - Replica state hashes match.
  - Concurrent placements never exceed a budget.
  - Every node can read and write every namespace.

**M7 — Repair, leave and recovery**

- [x] Node lease expiry → grace timer, or immediate on restart → add learner → promote and remove.
- [x] Namespace part of `leave()`, with `leave_timeout` and `shrink`.
- [x] `force_recover()` with fencing; reconciliation after control-leader changes.

* Exit:
  - 1,000 random kill/restart rounds, never more than one node down at a time: zero acknowledged writes lost.
  - False-suspicion rounds shorter than `replace_after` replace nothing.
  - Changing the control leader mid-repair leaves no leaked reservation.
  - `force_recover` is refused for a partitioned minority while the majority is alive.
  - After real majority loss, old voters stop acknowledging before the new group accepts writes.

**M8 — Key-value store complete**

- [x] `put_if`, `delete_if`, `append`, `range`, `txn` with `Compare`, fence table with `put_fenced` and fenced transactions, `watch`/`watch_from` with `Resync`, read modes, quotas, size limits, key rules, typed errors.
- [x] The `config-store` example.

* Exit:
  - A proptest of random command sequences, including transactions and retries, matches a model.
  - The linearizability checker passes on KV histories under faults.
  - A paused former lease holder's fenced writes are rejected after a new holder writes.
  - `config-store` runs with `--features kv`, and the dependency tree contains no `quorumfs-volume` or `quorumfs-cache`.

**M9 — File system (volumes complete)**

- [x] `.with(Volumes)`; `Volume` namespaces with path rules checked in apply; `write`, `write_if`, `write_fenced`, `append`, `rename`, `delete`, `read`, `list`, `watch`; `FileContent`, `FsEvent`.

* Exit:
  - A proptest of random file operations matches a model `BTreeMap`.
  - The linearizability checker passes on whole-volume histories under faults.
  - A cluster without `volumes` rejects volume creation, and one without `kv` rejects KV namespaces.
  - KV namespaces and volumes coexist in one cluster with both, sharing one store budget.
  - A `--features volumes` build contains no `quorumfs-kv` or `quorumfs-cache`.

**M10 — Durability, upgrades and security**

- [x] Snapshot sink trait with a directory implementation, covering namespaces and namespace records; `restore_namespace`; restore after bootstrap.
- [x] `force_recover_control()` with namespace-record and partition-table reconciliation.
- [x] Protocol ranges, `active_proto`, versioned snapshot formats and extension sections.
- [x] Mutual TLS on QUIC (done early, in M1: QUIC needs TLS anyway).

* Exit:
  - A full cluster restart restores namespaces from the sink, losing only writes after the last snapshot.
  - Control-group majority loss is recovered with no reuse of Raft IDs, tokens or partition epochs, in every tested profile.
  - A mixed N / N+1 cluster passes the chaos suite in every tested profile.

**M11 — Hardening and 0.1.0**

- [x] `metrics`: under-replicated seconds, repair duration, elections, lease renewals, memory reserved vs used, rejected fenced writes, cache hit ratio, near-cache hit ratio, evictions, failovers, in-sync shrinks.
- [x] Election stability with the dedicated runtime while the app's runtime is saturated.
- [x] Rustdoc for the public API, with a "choosing extensions" page; four examples; README.

* Exit: chaos suite green in every tested profile; publish 0.1.0.

**M12 — Notifications**

- [x] Transport first, as its own pull request: split `TransportError::Unreachable` (failure before the request is fully written) from a new `Lost` (failure after), in QUIC and in the simulated transport; existing callers handle `Lost` as `Unreachable`.
- [x] `quorumfs-notify` on membership and transport only: names, attributes, filters and limits; registrations keyed by `ProcessId` with renewal and expiry; held notifications bounded by `notification_memory`; one ordered sending task per subscriber node; one-to-one offers with rotation and outcomes; one-to-many copies with per-subscription tracking; receive buffers; transport service 6.
- [x] Facade: the `notifications` feature, `ClusterBuilder::notification_memory`, `Cluster::notifications`, `Notifications`, `Notification`, `Filter`, `Subscription`, `Received`, `Delivery`, `NotificationId`; `Error::Overloaded`; `TooLarge` gated on `notifications` too; the part of `leave()` for notifications; metrics.
- [x] Testkit: `ClusterOptions { notifications: Some(..), notifications_off }` and a history of publishes and receipts (`NotifyLog`) with its checkers.
- [x] CI: a sixth feature set (`notifications`) in the clippy and test matrix and in `ci/check-deps.sh`.
- [x] Docs: CHANGELOG, `llms-full.txt`, `llms.txt`, README, the metrics guide, a "watch or notification?" section in the choosing-extensions guide, and a runnable example.

* Exit:
  - Under lost replies, pauses, partitions and restarts, each one-to-one notification is received at most once across all subscriptions, and each one-to-many notification at most once per subscription.
  - With no faults, every matching subscription that registers before the TTL ends receives a one-to-many notification, including subscriptions made after it was published and subscribers back from a healed partition.
  - With clock drift on, no subscription receives a notification after its TTL ends on the publisher's clock.
  - A restarted process receives nothing meant for its previous life, and a crashed publisher's notifications are never delivered later.
  - A cluster mixing nodes with and without notifications works, over real QUIC.
  - A `--features notifications` build contains no `quorumfs-store`, `quorumfs-kv`, `quorumfs-volume`, `quorumfs-cache` or `imbl`, and a core build no `quorumfs-notify`.

## Testing strategy

Correctness is proven by invariants checked over recorded histories in a simulated, fault-injected cluster, not by happy-path tests alone. With three independent extensions there are eight profiles; the **tested profiles** are the core alone, each extension alone, and all three together. Every part is tested in every tested profile that includes it.

**Layers**

- Unit and property:
  - `NodeId` conflict ordering.
  - Control-entry apply, including lease compare-and-set and extension preconditions, against a model.
  - The extension registry: each extension's entries round-trip, and adding an extension leaves the core's and other extensions' encodings unchanged.
  - `NamespaceTree::apply` against a model ordered map with proptest, covering every `StoreOp`, transactions, fences, quotas, resent commands, and key and path rules.
  - A cache partition copy against a model map with proptest, covering every cache command, TTLs, eviction, resent commands and version order.
  - The notification filter matcher against a model with proptest.
  - The key-to-partition hash against pinned test vectors.
- Storage conformance: openraft's storage test suite on `MemLogStore` with `ControlState` holding no extension, `Store`, `Cache`, and both, and with `NamespaceTree`.
- Determinism: control and namespace state hashes are compared at equal applied indexes throughout every simulation run.
- Simulation: `quorumfs-testkit` runs N nodes in one process, all with the same profile. All traffic goes through seeded simulations of the `Transport` and `DatagramSocket` traits, and every node reads time through its own `SimClock` (drift, wall-clock steps, pauses). Tests run under tokio's paused time, so minutes of simulated time take milliseconds. QUIC itself is covered by a smaller set of real-network integration tests on localhost, as is the public `Cluster` API.
- Random seeds: CI runs every simulation with its fixed seed. A nightly job reruns the simulation and model tests for 45 minutes on four runners, each round with a random `QUORUMFS_SEED` that every simulation seed is mixed with, and reports the seed of a failing round so it can be rerun.
- History checking: every client op is logged with start time, end time and result.
  - Lease histories are checked for token order and overlap.
  - Namespace histories, both KV and volumes, are checked for linearizability over the whole namespace as one map, covering every operation, transactions included. The model applies each resent command once.
  - Cache histories are checked per key: primary reads and acknowledged writes for linearizability, and near-cache reads for staleness of at most `max_staleness`. The model allows entries to disappear only through expiry, eviction, or the loss of every copy of their partition.
  - Notification histories record each publish and each receipt, with the publisher's clock at the moment of receipt, and are checked for at-most-once delivery, expiry on the publisher's clock, and per-publisher order of one-to-many notifications.
- Build checks: CI asserts that the core build has no `quorumfs-store`, `quorumfs-kv`, `quorumfs-volume`, `quorumfs-cache` or `imbl`; the cache build has no `quorumfs-store`, `quorumfs-kv`, `quorumfs-volume` or `imbl`; the KV build has no `quorumfs-volume` or `quorumfs-cache`; and the volumes build has no `quorumfs-kv` or `quorumfs-cache`. With M12, the notifications build has no `quorumfs-store`, `quorumfs-kv`, `quorumfs-volume`, `quorumfs-cache` or `imbl`, and the core build no `quorumfs-notify`.

**Fault scenarios**

- Every tested profile:
  - Start a node with each other tested profile against a running cluster, and a `.bootstrap()` node next to a cluster with another profile (expect `ProfileMismatch` and no Raft traffic).
  - Restart a node on the same address (expect `Rename` with a new incarnation), including with its wall clock stepped backwards.
  - Pause a node past Foca's suspicion timeout (expect `Rename` with the same incarnation, and no replacement or failover before its timers or node lease run out).
  - Kill or pause the lease holder; partition it away; kill the control leader during a grant.
  - Control group majority loss, then `force_recover_control()`.
  - Rolling restart of every node with `leave()`.
  - Saturate the app's runtime.
  - Mixed-version cluster during a rolling upgrade.
- With the store:
  - Kill the leader mid-write and mid-transaction while clients retry.
  - Partition a minority; partition the leader away from a majority.
  - Pause a lease holder, grant the lease elsewhere, then let the old holder issue fenced writes (expect `Fenced`).
  - Kill the control leader mid-repair.
  - Rolling restart with `replicas + 1` nodes and with exactly `replicas`.
  - Majority loss, then `force_recover()`; and a partitioned minority calling `force_recover()` while the majority is alive (expect refusal).
  - Full cluster restart with a snapshot sink.
  - Fill a namespace to `max_bytes`; exceed `max_log_bytes` with a slow follower.
  - Slow snapshot transfer while writes continue.
  - Watches across leader changes and replica replacement (expect no gaps except `Resync`).
- With the cache:
  - Kill a primary mid-write while clients retry; kill a backup; restart a node holding primaries.
  - Pause a primary past its node lease, let its partitions fail over, then wake it (expect it to serve nothing).
  - Slow a backup past `backup_timeout` (expect `ShrinkInSync`, then `ExpandInSync` once it catches up).
  - Partition a minority holding primaries away from the control group.
  - Add nodes, and remove them with `leave()`, under load.
  - Fill a cache past `max_bytes` (expect eviction, never `QuotaExceeded`); TTLs across a failover.
  - Drop invalidation messages (expect near reads still within `max_staleness`).
  - Kill the control leader mid-rebalance.
- With notifications:
  - Drop replies to one-to-one offers (expect at most one receipt, and sometimes none).
  - Restart a subscriber on the same address while notifications are in flight (expect nothing for the old process to reach the new one).
  - Partition subscribers away and heal before and after a one-to-many TTL ends.
  - Kill a publisher holding notifications (expect none delivered later).
  - Fill `notification_memory` (expect `Overloaded`) and a subscription's buffer (expect one-to-one moved elsewhere, one-to-many oldest dropped).
  - Mix one-to-one and one-to-many notifications on one name, and nodes with and without notifications in one cluster.

**Invariants**

- A cluster never contains nodes with different profiles, and no Raft or cache message crosses profiles.
- A Raft node ID is never assigned twice, including across control-group recovery.
- Lease tokens strictly increase, including across control-group recovery, and no two grants share one.
- Replicas with the same applied index have identical state, in every group and every profile.
- With the store:
  - No acknowledged write is lost while a majority of a namespace's voters stays alive.
  - `Linearizable` reads never return a value older than a completed write.
  - A resent command takes effect at most once.
  - Transactions are all-or-nothing.
  - A fenced write with a token lower than one already recorded never applies.
  - A node's reservations never exceed its memory budget.
  - After `force_recover` completes, the old group acknowledges no further writes (within the timing assumptions).
- With the cache:
  - Partition epochs strictly increase, including across control-group recovery.
  - At most one node serves writes for a partition at a time (within the timing assumptions).
  - An acknowledged write is on every in-sync copy of its partition, and only an in-sync copy is ever promoted.
  - A key's versions strictly increase, and a resent cache command takes effect at most once.
  - A node's cache reservations never exceed its cache budget, and no copy holds more than its share of `max_bytes`.
  - A near read is never older than `max_staleness`.
- With notifications:
  - A one-to-one notification is received by at most one subscription.
  - A one-to-many notification is received at most once by each subscription.
  - No notification is received after its TTL ends on the publisher's clock.
  - One publisher's one-to-many notifications reach a subscription in publish order.
  - No notification addressed to a process reaches a later process at the same address.

## Open questions

- [ ] Plugins: stabilize `ControlExtension` and the extension registry, so apps can supply their own extensions next to KV, volumes and cache?
- [ ] Enable an extension on a running cluster: record it with a control entry once every node supports it, the way `active_proto` is raised, instead of moving to a new cluster?
- [ ] Read-through and write-through caches: a cache API that loads misses from, and writes changes through to, a KV namespace or an app-supplied loader and writer, set per cache.
- [ ] Pluggable storage backends for namespaces (for example, a disk-backed engine for KV), behind a `NamespaceStorage` trait?
- [ ] Large KV namespaces: split a namespace into key ranges across several Raft groups, to go beyond one node's memory?
- [ ] Keys bound to a lease (removed when the lease is lost), for service registries?
- [ ] Multi-version reads and consistent multi-page scans?
- [ ] Per-namespace and per-cache access control?
- [ ] A per-node opt-out of hosting namespace replicas or cache partitions, for nodes short on memory?
- [ ] Cache: fenced writes with lease tokens, as namespaces have?
- [ ] Cache: watches, or invalidation by key prefix? Keys are hashed, so prefix operations touch every partition.
- [ ] Cache: eviction policies beyond approximate LRU, such as W-TinyLFU?
- [ ] Cache: changing `cache_partitions` on a running cluster?
- [ ] Control group size: fixed 3, or 5 once the cluster has 5+ nodes in 3+ zones?
- [ ] Large files: chunk a value across several log entries to lift `max_write_bytes`?
- [ ] An async replication mode for higher write throughput, accepting loss of recent writes?
- [ ] Many namespaces: when per-group heartbeats get too costly, coalesce them per node pair, or move to an engine built for multi-raft?
- [ ] Live reconfiguration: changing `replicas` or `max_bytes` on an existing namespace or cache, as a control entry so apply stays deterministic.
- [ ] Let a namespace opt out of node leases, so it keeps accepting writes while the control group is down, at the price of no `force_recover`?
- [ ] Automatic bootstrap (for example `bootstrap_expect(n)`) as a convenience over explicit `.bootstrap()`, and how to make it partition-safe.
- [ ] Snapshot sink targets beyond a local directory (S3 and others) and their format.
- [ ] FUSE adapter: worth it, and which subset of POSIX it would promise.
- [ ] Notifications: when `notification_memory` is full, refuse the new notification (the plan) or drop the oldest held one?
- [ ] Notifications: one-to-one fairness by subscription (the plan) or by node first, so a node with many subscriptions doesn't take most of the work?
- [ ] Notifications: a `publish_and_wait` that reports a one-to-one outcome (accepted, unknown or expired)?
- [ ] Notifications: are 2 s renewals and three misses right for clusters of tens of nodes, or should a version counter in `NodeMeta` replace the periodic full renewal?

## Revision history

**Revision 26: notifications in the facade (M12 done)**

- **Facade:** the `notifications` feature, `ClusterBuilder::notification_memory`, `Cluster::notifications`, `Notifications`, `Subscription` and the re-exported types, `Error::Overloaded`, the notification step of `leave()` (after the control group's hand-over, before gossip stops), and the two sampled gauges (see [Notifications](#notifications)).
- **CI:** a sixth feature set, `notifications`, in the clippy and test matrix and in `ci/check-deps.sh`; the `work-hints` example runs in CI; a real-QUIC facade test mixes nodes with and without notifications.
- **Docs:** README, CHANGELOG, `llms-full.txt`, `llms.txt`, the metrics guide and a "watch or notification?" section in the choosing-extensions guide.
- **Invariant:** publish order is stated for one-to-many notifications only, as revision 25 settled.

**Revision 25: `quorumfs-notify` built**

- **Crate:** `quorumfs-notify` on membership and transport, with testkit support (`ClusterOptions::notifications`, `NotifyLog`) and the M12 simulations; the facade comes next. As built, it settles what the plan left open (see [Notifications](#notifications)):
  - **Duplicates:** delivery requests are numbered per publisher, and a receiver answers a repeat of the last one as before and refuses an older one whole. A simulation found the need: with a duplicated request, the copy took a one-to-one notification first, the original was refused as already taken, and the publisher offered it to a second subscription.
  - **Order:** a one-to-one notification offered again after a refusal may arrive after newer ones. Strict order made every subscription that took a newer one refuse it, so a full buffer's notifications waited out their TTL instead of moving on.
  - **TTL across clocks:** each delivery carries a window, the time left less the request's deadline, which the receiver shrinks by three times the drift bound.
  - **Buffers:** a full buffer drops its oldest one-to-many notification and keeps one-to-one ones.
  - **Limits:** a filter's keys and values are at most 4 KiB in all; a 257th subscription fails with `Overloaded`; `dropped_total` also counts notifications that expired in a buffer.

**Revision 24: the transport tells lost requests from lost responses**

- **Transport:** `TransportError::Lost` is built, in QUIC and the simulated transport (see [How it works](#how-it-works)): a failure after the request was fully written is `Lost`, one before it `Unreachable`. A deadline that passes before the request is fully written is `Unreachable` too, not `Timeout`, since the handler can't have seen it. In simulations, a request whose deadline passes now fails with the error QUIC would give instead of always `Timeout`. Callers treat every transport error alike, so nothing else changes.
- **Fix:** a QUIC request dropped before it was fully written (its deadline passed mid-write) is now reset. quinn finishes a dropped stream, so the peer could have handled a request cut short as if it were whole.

**Revision 23: notifications (planned)**

- **New part:** best-effort, in-memory notifications sent to a name, one-to-one or one-to-many with a TTL, to subscriptions that filter on string attributes (see [Notifications](#notifications)). Planned as M12; nothing is built yet.
- **Outside the profile:** notifications are not an extension and add nothing to the control group, so nodes with and without them share a cluster and `Extension::ALL` doesn't change (see [Profiles and extensions](#profiles-and-extensions)).
- **Transport:** `TransportError::Lost` will separate a request lost after it was fully written from one never sent, so one-to-one delivery stays at most once.
- **Plan:** feature `notifications`, crate `quorumfs-notify` on membership and transport, transport service 6, the `notification_memory` setting, `Error::Overloaded`, and notification metrics, tests and open questions.

**Revision 22: namespace groups form without their first voter**

- **Starting a group:** when a new namespace's initializing voter stops before reaching the others, the lowest remaining voter initializes the group once a change replaces the lost one (see [Replicated namespaces](#replicated-namespaces)). Before, the group never formed, so no leader could carry out the change, and the namespace stayed stuck. The nightly random-seed run found this. Having every voter initialize instead was tried and rejected: each writes its own first log entry, and the groups churned through elections.

**Revision 21: lease safety fixes**

- **Leader state:** keyed by replica and term, and rebuilt on first use in each term, instead of by a leadership watcher (see [Node leases](#node-leases)). A request served by a new leader before its watcher ran found no state, judged every lease expired, and granted a held lease to another process.
- **Release:** clears the leader's renewal record only for the token it names (see [Leases](#leases)). A late release of an old token erased the current holder's renewals, so the leader judged the lease expired a TTL after its grant rather than after its last renewal.
- **Tests:** both were found by the drift and pause simulation, 4 times in 180 runs and once in 300.

**Revision 20: deployment kit**

- **Operations:** `deploy/` holds a Dockerfile, a Docker Compose file and a Kubernetes StatefulSet for a demo app (`quorumfs-demo`), and CI runs them. The Kubernetes guidance adds readiness for clusters with only `replicas` pods (see [Cluster config and operations](#cluster-config-and-operations)).

**Revision 19: testing beyond the fixed seeds**

- **Random seeds:** a nightly job runs the simulation and model tests with random seeds (see [Testing strategy](#testing-strategy)).
- **Upgrades:** CI tests a rolling upgrade from the last release (see [Compatibility and upgrades](#compatibility-and-upgrades)).

**Revision 18: certificates and discovery features**

- **TLS:** a `certs` feature adds `ClusterCa` and `NodeCert` (see [Security](#security)), so a deployment without a PKI, and every example, can make certificates without the unpublished testkit. The testkit's `TestCa` wraps it.
- **Features:** `k8s` and `mdns` are marked reserved: they were declared in M0 and still add nothing. DNS discovery covers Kubernetes through a headless service.
- **Plan:** M0's publishing item is ticked: 0.1.1, the first version published, went to crates.io on Dec 5, 2026.

**Revision 17: M11 hardening**

- **Metrics:** as described under [Metrics](#metrics). Besides the listed ones: `quorumfs_leases_lost_total`, failed renewals, and a gauge of how many namespaces and partitions are under-replicated. Repair duration is measured from the first sample that finds a namespace or partition short to the first that finds it whole, on the control leader.
- **Health:** lists under-replicated namespaces and partitions, as `health()` was meant to (see [Cluster config and operations](#cluster-config-and-operations)). Liveness comes from gossip, which every node has; node leases are known only to the control leader.
- **Runtime isolation:** a facade test blocks every app worker thread for 12 s, longer than the node lease TTL. With the dedicated runtime there is no election, no leadership change and no lost lease; with `Runtime::Shared` the lease is lost, so the test tells the two apart.
- **Docs:** the facade gains `guide::choosing_extensions` and `guide::metrics`; the fourth example is `three-nodes` (every extension, `--all-features`).
- **Release:** 0.1.1 was published to crates.io before M11, from M10; the M11 work goes out in the next release.

**Revision 16: M10 durability, upgrades and recovery**

- **Snapshot sink:** a `SnapshotSink` trait (`put`, `get`, `remove`, `list`) and `DirSink`, set per node with `ClusterBuilder::snapshot_sink` and `snapshot_every`, not per namespace. Each namespace's leader copies its snapshot with the namespace's name, kind and settings, which stand in for its record. `restore_namespace(name)` takes no sink or snapshot id: the node's sink holds one snapshot per name. A restore places one replica, which seeds the group from the sink; repair adds the rest. `bootstrap()` of a new cluster with a sink restores every namespace in it. Deleting a namespace removes its snapshot.
- **Control recovery:** `force_recover_control(assert_dead)` as described under [Control group](#control-group), with the store's and cache's reconciliation. The result reports the new cluster epoch and the index the group starts at, not which entries were lost: the survivor can't know.
- **Upgrades:** `ProtoRange::CURRENT` is `1..=2`. See [Compatibility and upgrades](#compatibility-and-upgrades) for what protocol 2 brings and how it is raised.
- **Tests:** the mixed N / N+1 test stands in for an N build with nodes capped at protocol 1, so it tests the negotiation and the gating, not old code. It runs the KV chaos suite; the negotiation alone runs in the core, cache and store profiles.

**Revision 15: M9 file system (volumes complete)**

- **Facade:** `.with(Extension::Volumes)` with the `volumes` feature; `cluster.volume()` and `open_volume()`; `Volume`, `VolumeConfig`, `FileContent`, `FsEvent` and `FsWatch`. `store_memory` is required with either store extension, and one budget serves both kinds.
- **Errors:** the KV version-mismatch error is renamed `NamespaceVersionMismatch { current }`, since volumes' `write_if` reports it too. Volumes add `InvalidPath`.
- **Reads:** values are read in pieces of one version, so a file larger than one transport message can be read (see [Namespace state machine](#namespace-state-machine)). `list` sends keys without values.
- **Watches:** KV and volume watches share one change stream in the store. A rename shows as `Deleted` on its source and `Written` on its target.
- **Not yet:** `min_alive` and `leader()`/`NamespaceFence`, for volumes and KV alike.

**Revision 14: M8 key-value store complete**

- **Conditional writes:** `put_if` and `delete_if` are transactions underneath, with a new `TxnOp::Version` (the facade's `Op::version`) reporting the current version on a mismatch. The facade's error is `KvVersionMismatch { current: Option<Version> }`, because the cache's `VersionMismatch` carries a `CacheVersion`.
- **Transactions:** compares are `Version` or `Value` with `Cmp::{Equal, NotEqual, Less, Greater}`; a value compare fails on an absent key. A transaction that reads more than `max_write_bytes` of values is refused with `TooLarge`, so its reply always fits in one message.
- **Fences:** a refused command no longer records its token.
- **Watches:** served from each replica's bounded in-memory history by long polls, not replayed from the unpurged log (see [Namespace state machine](#namespace-state-machine)). Events carry what changed (`Append` carries the appended data), and a watch resyncs on an epoch change. `KvWatch::next()` returns `Option<Result<KvEvent>>`, ending with `NotFound` once the namespace is deleted.
- **Reads:** `Lease` reads use openraft's `LeaseRead`, falling back to a quorum round trip once the leader lease has lapsed. Follower reads with `get_read_log_id` are still not used: `Linearizable` reads go to the leader.
- **Ranges:** `range` takes any `RangeBounds` of keys; an inclusive end or exclusive start becomes the key with a zero byte appended.
- **Tests:** a proptest drives random commands, with transactions, fences and retries, against a plain model, including the watch history and a snapshot round trip. The linearizability checker orders a whole namespace's history by revision.

**Revision 13: M7 repair, leave and recovery**

- **Repair entries:** `BeginChange`, `AbandonChange` and `FinishChange` replace `Reserve`, `SetVoters` and `Release`. Reservations are computed from the records, so a change that finishes, is abandoned or is overtaken by recovery releases its memory with the record. `Recover` replaces `FenceNamespace`; the eviction is a core `Evict` entry.
- **Who does what:** the control leader plans; each namespace's leader makes the membership change and reports the result. The group's membership is the truth, and the record follows it.
- **Trigger:** a replica is replaced once its process has exited, or once its node lease has been expired for the namespace's `replace_after` (new in `NamespaceSpec` and `KvConfig`, default 30 s), rather than on Foca's `MemberDown`: the lease is what decides whether a node may serve.
- **Leaving:** `leave()` drains the node's replicas after its cache partitions and before the control group's part. A drain that stalls for 10 s fails with `NoReplacementTarget`; with `shrink`, a replica no node can take is removed instead, and the namespace grows back when a node returns.
- **Recovery:** the survivor is the replica with the highest last log index, and the new group starts from its state with its unapplied log tail applied. It starts with the survivor as its only voter; repair adds the others.
- **Control leadership:** the store treats a node as control leader only while it also holds a node lease. An evicted or cut-off leader may go on believing it leads, and must not serve its stale table.
- **Not yet:** the `NamespaceDegraded` event, `ForgetClients` after a node leaves, and the one-snapshot-install-at-a-time limit per node. The exit test runs 8 kill/restart rounds in CI; `QUORUMFS_REPAIR_ROUNDS=1000` runs the full criterion.

**Revision 12: M6 one replicated namespace**

- **Persistent maps:** `imbl`, the maintained fork of `im` with the same API, replaces `im`, which has had no release since 2022.
- **Transport streams:** `Transport` gains `stream`/`serve_streams`: ordered frames with backpressure, then one response. On QUIC that is one bidirectional stream of length-prefixed frames. In the simulation, frames arrive in order but stall for good if the hosts are cut off. A handler can tell a finished stream from one that broke off.
- **Snapshots:** `StateMachine` snapshots are the state machine's own handles, streamed as records (see [Namespace state machine](#namespace-state-machine)). Raft messages carry at most half the transport's limit in entries: `GroupSettings::max_entry_bytes` sets `max_payload_entries`.
- **Store entries:** creating a namespace reserves its replicas' memory in the same entry (`CreateNamespace { placement }`), so the separate `Reserve` waits for repair in M7. The control leader plans placements one at a time.
- **Sessions:** a client is one node's store handle, `ClientId { node, handle }`. A command resent after its result was dropped is refused as `Stale` rather than applied again.
- **Reads:** `Linearizable` reads go to the leader, which confirms leadership with `ensure_linearizable(ReadIndex)`. Follower reads with `get_read_log_id` wait for M8, and so does `Lease`, which is served as `Linearizable` until then.
- **Results:** `delete` returns the delete's revision, or `Version(0)` for an absent key. `scan` pages carry a cursor and the revision they were read at.
- **Not yet:** a namespace's leaving node isn't handed off in `leave()`, and a lost replica isn't replaced. Both come with repair in M7; until then, those namespaces run one replica short.

**Revision 11: M5 cache complete**

- **Moves:** a partition's table entry gains a joining copy, added by `Join` and swapped in by the primary with `Assign`. A primary handing off its own copy fences itself at the current epoch first. Draining nodes are listed in the table (`Drain`).
- **Primary reads:** no longer fall back to backups while the primary is unreachable, so they are linearizable; `Nearest` reads stay available. Primary tenures start on a table fetched from the control leader and end at any lapse of the node lease (`Control::node_lease_epoch`).
- **Versions:** a primary's sequence numbers carry across its tenures within one epoch.
- **Near cache:** invalidations use their own transport service (4) and are best-effort; subscriptions last `max_staleness`; an invalidation arriving while a read is in flight keeps the read's result out. `get` uses the near cache; `get_with` bypasses it.
- **Leaving:** a drain that stalls fails `leave()` with `NoReplacementTarget` instead of waiting out `leave_timeout`.
- **Zones:** a node whose metadata (and so its zone) hasn't reached the control leader yet takes no new copies. Rebalancing also moves a copy that shares a zone with another copy of its partition, whenever a node in a free zone can take it.
- **Moved:** rebuilding the partition table after control-group recovery stays with `force_recover_control` in M10, which doesn't exist yet.

**Revision 10: M4 cache partitions and replication**

- **Builder:** extensions are enabled with `.with(Extension::Cache)`; `Extension` is re-exported from the facade. `.cache_partitions(n)` sets the partition count on the bootstrap node. A cache node's `join()` and `bootstrap()` also wait until the control group has recorded its `cache_memory`. Cache calls on a cluster without the extension fail with `NotEnabled`.
- **Control entries:** table changes are one batched `Table` entry of per-partition operations (`Assign`, `Shrink`, `Expand`), each a compare-and-set on the partition's epoch. A new epoch is the entry's unique id (`cluster_epoch << 48 | index`). `Setup` fixes the partition count, `Budget` records a node's `cache_memory`, and `Forget` drops an exited process that holds no copies.
- **Distribution:** nodes pull the table from the control leader instead of the leader pushing it. A node that isn't a control voter finds the leader through a hint, then gossip, following `NotLeader { leader }` answers.
- **Capacity check:** creation is refused unless the cluster has at least `replicas` cache nodes, and unless every node can take `ceil(cache_partitions / nodes) × replicas` copy shares on top of what it already reserves. Reservations are then counted from the table, by each copy's position.
- **Zones:** placement spreads by the `spread_by` tag of the first cache created; per-cache spreading tags would need one table per tag.
- **Replication:** a primary serialises writes per partition. Each primary's term on a partition is a per-process tenure, and backups follow it by sequence number; a backup that misses one, or a new tenure, gets a snapshot of the copy before it follows. Each copy records the lineage (the epoch it was reset at), so a copy left over from a lost partition is emptied before it rejoins.
- **Failed shrink:** if `ShrinkInSync` can't commit, the primary stops serving the partition and re-syncs every backup before it serves again.
- **Sessions:** each partition keeps the last result of up to 8,192 clients.
- **Hash:** the partition seed is `0x7175_6f72_756d_6673` (`"quorumfs"`).
- **Not yet:** rebalancing on join, hand-off in `leave()`, control-group recovery of the table, and the near cache move with the rest of the cache to M5.

**Revision 9: M3 leases and fencing**

- **Grants:** every `lead` is a new compare-and-set grant with a new token, including from the current holder, whose old handle is lost first. The leader revokes an expired token before proposing its takeover, and counts a lease's TTL from no earlier than its last proposed grant.
- **Holder safety:** leases end with the node lease, and a renewal sent after the node lease lapsed starts a new node-lease epoch, so a lapse ends the node's leases for good.
- **API:** `FencingToken` is a newtype over `u64`. `Health` has `joined`, `node_lease`, `control_leader` and `control_voter`, and `is_ready()` is the node lease alone. Lease names are 1 to 256 bytes, and the `quorumfs/` prefix is reserved.
- **Snapshots:** the control snapshot's core section gained the lease table.
- **Clocks:** control timing uses the injected `Clock`, so the simulation applies drift and pauses to leases. A paused simulated host now loses messages it sends as well as messages sent to it.
- **Metadata:** gossip broadcasts of node metadata are best-effort, and a small cluster could miss an update for good. Each node now also pushes its metadata to three peers in turn every `meta_pull_interval`.
- **Leaving:** the last control voter may leave with `shrink: true`, which ends the control group.

**Revision 8: M2 control group**

- **Profile checks:** gossip from another profile is answered with a rate-limited `ProfileReject`, which a node that hasn't joined yet turns into `ProfileMismatch`. On QUIC, the cluster, profile and protocol range are ALPN ids, so a mismatch fails the TLS handshake (`TransportError::Refused`) instead of being checked in a first frame.
- **Control members:** every node runs a control replica and publishes its Raft ID in a new `NodeMeta.raft_id` field, but only the voters are members. A removed control voter keeps its replica instead of shutting it down, so it can be added back under the same ID and log.
- **Repair rules:** the leader drops leftover learners and makes one voter change per round. A node that fails to catch up as a learner is skipped for 30 s.
- **Leaving:** `leave()` withdraws the node's Raft ID from gossip before its replica stops. `LeaveOptions { shrink: true }` is reached through `leave_with`.
- **Snapshots:** sent as one message for now; streaming moves to M6 with namespaces.
- **Builder:** `node_lease_ttl`, `lease_margin` and `leave_timeout` are builder settings.

**Revision 7: M1 membership**

- **Builder:** `cluster_id` is a required setting, and `gossip_advertise` / `data_advertise` give the addresses peers use when a node binds `0.0.0.0`.
- **Seen query:** travels as authenticated gossip datagrams, not QUIC, since seeds are known only by gossip address.
- **NodeMeta:** carries tags instead of a single zone, drops the redundant `cluster_id`, is capped at 512 bytes, and is also pulled directly by nodes that missed its broadcast.
- **TLS:** mutual TLS is implemented now (aws-lc-rs), with certificates checked against a shared server name.
- **Testing and dependencies:** the testkit simulates both datagrams and requests itself, so `turmoil` is gone; DNS discovery uses the system resolver, so `hickory-resolver` is gone.

**Revision 6: M0 version pins**

- **Pinned:** `foca =2.0.0` and `openraft =0.10.2`, both with default features off; edition 2024 and MSRV 1.88.
- **API names checked against the pins:** Foca's `ProbeFailed` notification exists only behind its `unstable-notifications` feature, which quorumfs doesn't enable, so its row is gone. `ensure_linearizable` and `get_read_log_id` (formerly `read_log_id`) take a read policy. The log store methods are named.

**Revision 5: cache extension and composable profiles**

- **Profiles replace modes:** the clustering core is always present, and `kv`, `volumes` and `cache` are independent extensions added with `.with(…)` in any combination. A cluster's profile is fixed at bootstrap; nodes with a different profile get `ProfileMismatch` (formerly `ModeMismatch`), and calling an API whose extension isn't in the profile returns `NotEnabled`.
- **Cache extension:** partitioned in-memory caches with one partition table in the control group, primary-to-backup replication with in-sync sets, configurable replicas, TTLs, approximate-LRU eviction, failover on node-lease expiry, and an optional near cache per cache with bounded staleness. Caches never go to disk.
- **Extension registry:** the control group holds one state and snapshot section per extension, and extension entries are tagged with a fixed `ExtId`, so extensions compose without changing each other's encodings.
- **Crates and features:** `quorumfs-kv` is split out of `quorumfs-store`, so `volumes` no longer brings in the KV API, and `quorumfs-cache` is new. Default features are now empty (core only). Memory is set with `store_memory` and `cache_memory` instead of `StoreOptions`.
- **Milestones:** now twelve, with the core complete at M3, the cache at M5, KV at M8 and volumes at M9. CI checks five feature sets.
- **Open questions:** read-through and write-through caching, enabling an extension on a running cluster, and several cache follow-ups.

**Revision 4: key-value store layer**

- **Three modes:** clustering, KV, and KV + volumes, each fixed per cluster at bootstrap. They are chosen with `.store(StoreOptions::kv(…))` or `.store(StoreOptions::kv_and_volumes(…))`. The `kv` and `volumes` Cargo features compile in only the layers needed, and `volumes` implies `kv`.
- **Replicated namespaces:** a new shared layer. Each KV store or volume is one Raft group running the same `NamespaceTree` state machine. Placement, repair, recovery, retries applied once, quotas and memory budgets are now generic over namespaces.
- **KV API:** `get`, `put`, `put_if`, `delete`, `append`, `scan`, `range`, multi-key transactions, watches with revisions, and lease-fenced writes, which the namespace checks itself through a replicated fence table.
- **Volumes:** a thin file API over `Volume` namespaces. Path rules are checked in apply, and volumes gain `write_if` and `write_fenced`, which settles the earlier open question about conditional writes.
- **Renames:** the `Volumes` control extension became `Store`, `FileTree` became `NamespaceTree`, `FsOp` became `StoreOp`, `VolumeFence` became `NamespaceFence`, and volume operator calls became namespace calls.
- **Milestones:** now ten, with clustering complete at M3, KV at M6 and volumes at M7. CI checks three feature sets.

**Revision 3: clustering mode and volumes mode**

- **One mode per cluster:** a cluster runs either clustering mode or volumes mode, fixed at bootstrap and checked in gossip and the QUIC handshake. A node in the other mode gets `ModeMismatch`.
- **Generic control group:** its state machine is generic over an internal `ControlExtension`, and extension entries carry preconditions.
- **Volume coordination:** stays on the control leader.
- **`leave()`:** split into a control part and a volume part.
- **API, docs, milestones and tests:** split by mode, with volume-only items feature-gated.

**Revision 2: review fixes**

- **Correctness fixes:**
  - Lease expiry moved out of replicated state, so apply is deterministic; grants are compare-and-set.
  - Node identity split into incarnation and renewal, so a falsely suspected node is no longer treated as restarted.
  - Retried commands are de-duplicated through a session table, and `Timeout` is documented as an unknown outcome.
  - `force_recover` now fences the old group with node leases and an epoch, and refuses when the majority is alive.
  - A full fence replaces the term, which `leader_id_adv` doesn't make unique.
- **Recovery:**
  - Control-group recovery added.
  - The cluster epoch is part of Raft IDs and fencing tokens, so neither is reused after recovery.
- **Memory:** appends are O(appended bytes); snapshots stream without a serialized copy; placement reserves memory instead of reading free memory; log size is capped in bytes.
- **Operations:**
  - Dedicated runtime by default.
  - Cross-zone timeout defaults.
  - Protocol versioning for rolling upgrades.
  - Gossip replay protection and mutual TLS.
  - `leave()` timeout and shrink option, and corrected Kubernetes guidance.
- **API:**
  - Config constructors that take the required `max_bytes`.
  - Open-or-create semantics, path rules, delete and restore.
  - Resumable watches; behavior on nodes that hold no replica.
- **Plan:**
  - Testkit moved to M1; QUIC tested outside turmoil.
  - Whole-namespace linearizability checking.
  - Version pinning in M0; no unverified release dates; no crates.io placeholder.
  - The bootstrap open question is decided (explicit bootstrap).

[Foca docs](https://docs.rs/foca) · [openraft getting started](https://docs.rs/openraft/latest/openraft/docs/getting_started/index.html) · [openraft FAQ](https://docs.rs/openraft/latest/openraft/docs/faq/index.html)
