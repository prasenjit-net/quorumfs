# quorumfs — Design Doc

Dec 1, 2026 · @PP · Revision 4 (see [Revision history](#revision-history))

## Overview

quorumfs is an embeddable Rust library made of three layers. Each layer builds on the one before it:

1. **Clustering:** an app's instances discover each other, track membership, and elect named leaders with fencing tokens.
2. **Key-value store:** replicated, RAM-backed key-value namespaces, with versions, compare-and-set, transactions, watches and fenced writes.
3. **File system:** replicated, RAM-backed volumes with a small async file API. A volume is a namespace with file semantics on top of the same replicated state machine as the key-value store.

A cluster runs in exactly one mode, chosen when it is bootstrapped:

| Mode | Layers |
| --- | --- |
| **Clustering** | 1 |
| **KV** | 1 + 2 |
| **KV + volumes** | 1 + 2 + 3 |

Every node in a cluster runs the same mode, and a node configured for a different mode is refused when it tries to join. Cargo features compile in only the layers an app needs.

![Three layers and three modes: which layers each mode compiles in, with its Cargo features, builder call and handles](docs/diagrams/01-layers-and-modes.svg)

Nothing touches disk unless a snapshot sink is configured. A namespace (a KV store or a volume) keeps every acknowledged write as long as a majority of its current voters stays alive at every moment.

- **Repair window:** after a failure, the namespace runs one replica short until repair finishes. Repair takes `replace_after` plus the time to stream a snapshot to the new replica, and a second failure inside that window can stall a 3-replica namespace.
- **Total loss:** losing every replica at once, for example in a full cluster restart, loses the data unless a snapshot sink is configured.

**Goals**

- Modular: each layer works without the ones above it and adds nothing to apps that don't use it.
- Embedded: a crate the app links, no external servers to run.
- Discovery: nodes find each other from seeds (static list, DNS, Kubernetes API, mDNS) and gossip.
- Leader election: named leases with fencing tokens that never go backwards, including across recovery.
- Key-value store: get, put, delete, ordered scans, compare-and-set, multi-key transactions, watches and lease-fenced writes, per namespace.
- File system: write, read, append, rename, delete, list, watch and conditional writes, per volume.
- Replicated namespaces: per-namespace replica count, write-availability floor, memory cap and read consistency, callable from any node.
- Recovery: a restarted node rejoins as a new member and receives snapshots from its peers. An operator can recover a namespace after majority loss without two copies of it accepting writes.
- Rolling upgrades between adjacent versions.

**Non-goals for v1**

- Mixing modes in one cluster, or switching a running cluster from one mode to another.
- A membership-only mode without the control group: leader election needs it. Apps that only want gossip can use Foca directly.
- A public, stable plugin API for third-party replicated state machines or storage backends. The extension interfaces the store uses are internal in v1 (see [Open questions](#open-questions)).
- Namespaces larger than one node's memory: each namespace is one Raft group, held whole on each of its replicas.
- Multi-version reads (reading a namespace as of an older revision), and scans that stay consistent across pages.
- Full POSIX (offset writes, locks, permissions). FUSE may come later as an adapter.
- Surviving loss of every replica at once without a snapshot sink.
- Transactions across namespaces.
- Large objects: one write is at most `max_write_bytes`.
- Untrusted or Byzantine nodes.

**Assumptions**

- Nodes crash and restart; a restarted process has no state. Nodes are trusted.
- The network can drop, delay, duplicate and reorder messages, and partition.
- Timeouts use only monotonic clocks, whose rates differ between nodes by at most `max_clock_drift` (default 1%). Wall clocks are used only to pick incarnations and stamp gossip.
- **Safe under any process pause:** Raft commits, `Linearizable` reads, Raft ID allocation, fencing-token order, fenced writes into a namespace, and retry de-duplication.
- **Also assume no pause longer than `lease_margin`:** `Lease` reads, the rule that at most one node believes it holds a lease, and node-lease fencing. Fencing tokens keep external systems and fenced namespace writes safe when this assumption breaks.

## Modes

| | Clustering | KV | KV + volumes |
| --- | --- | --- | --- |
| Cargo | `default-features = false` | `default-features = false, features = ["kv"]` | default (`volumes`, which implies `kv`) |
| Builder | no `.store(…)` call | `.store(StoreOptions::kv(budget))` | `.store(StoreOptions::kv_and_volumes(budget))` |
| Discovery, gossip, `cluster.events()` | ✓ | ✓ | ✓ |
| Control group, node leases, `cluster.lead()` | ✓ | ✓ | ✓ |
| `cluster.kv()`, KV API, snapshot sink | — | ✓ | ✓ |
| `cluster.volume()`, file API | — | — | ✓ |
| Extra crates and dependencies | — | `quorumfs-store`, `im` | `quorumfs-store`, `quorumfs-volume`, `im` |

**Choosing the mode.**

- **Selection is explicit, at run time:** the `.store(…)` call on the builder picks the mode, and omitting it means clustering mode.
- **Features only make options available.** Cargo features are additive across the dependency graph, so another crate in the app's build may switch on `kv` or `volumes`; the mode never changes because of that.
- **Compile only what you use:** build with only the features the mode needs, so that unused layers aren't compiled at all. CI checks the dependency trees (see [Testing strategy](#testing-strategy)).

**Enforcing one mode per cluster.**

- The bootstrap node records the mode in the control group next to `cluster_id`.
- Every node advertises its mode in `NodeMeta` and in the first frame on each QUIC connection.
- Gossip from a node in a different mode is dropped, as for a different `cluster_id`, and QUIC connections between modes are refused.
- `join()` returns `ModeMismatch` when the seeds belong to a cluster in another mode. A `.bootstrap()` node that finds such a cluster also returns `ModeMismatch` instead of joining it.
- No Raft traffic ever crosses modes.

KV mode and KV + volumes mode share the same namespace state machine. They are still separate modes, for two reasons:

- Every node can serve every API its cluster offers.
- A KV-mode cluster can never acquire volumes.

**Feature flags** on the `quorumfs` facade crate:

| Feature | Default | Adds |
| --- | --- | --- |
| `kv` | on (via `volumes`) | `quorumfs-store`: replicated namespaces, the KV API, `StoreOptions::kv`, snapshot sinks. |
| `volumes` | on | `kv`, plus `quorumfs-volume`: the file API and `StoreOptions::kv_and_volumes`. |
| `k8s` | off | Kubernetes API discovery (`kube`). |
| `mdns` | off | LAN discovery (`mdns-sd`). |
| `dev-insecure` | off | Self-signed TLS for local development. |

## Architecture

![quorumfs node architecture: app, quorumfs API, file API, control group, namespace manager, openraft, QUIC transport and Foca](docs/diagrams/02-node-architecture.svg)

Every app instance runs the core stack, top to bottom: app → quorumfs API → control group → openraft → transport (QUIC), with Foca alongside. The store modes add layers beside the control group:

- **KV mode:** the namespace manager runs the Raft groups of the namespaces this node hosts, and the control leader places and repairs their replicas. The KV API talks to namespaces directly.
- **KV + volumes mode:** the file API sits on top as a thin layer that turns file operations into namespace operations.

By default, quorumfs runs on its own tokio runtime (see [Runtime isolation](#runtime-isolation)).

The boundary between the core and the store is one internal trait, `ControlExtension`. The control group is generic over it:

- `NoExtension` in clustering mode.
- `Store` in both store modes.

An extension adds its own state and entry types to the control state machine, receives membership notifications, and runs coordination duties on the control leader. The core never depends on store code, and the store never depends on volume code.

**Write path** (store modes)

1. The app calls a write, such as `kv.put(key, value)` or `vol.write(path, bytes)`, on any node. The handle turns it into a `Command { client, seq, acked, fence, op }` with a fresh sequence number.
2. If this node is not the namespace's Raft leader, the handle forwards the command to it. On a replica, the leader comes from local Raft metrics; elsewhere, from the namespace record. On a leader change or a timeout, the handle resends the same command (same `seq`) until the call's deadline.
3. The leader checks three things: it holds a valid node lease, at least `min_alive` voters have acknowledged replication within `election_timeout_max`, and the command's data is at most `max_write_bytes`. Then it appends the command and replicates it over QUIC.
4. Once a majority acknowledges, the entry commits and each replica's `NamespaceTree` applies it. Apply is deterministic. It returns the stored result for a retried command; otherwise it checks the fence, the comparisons and the quota, then applies the op.
5. The leader checks its node lease again and returns the result from apply. Watchers are notified as their replica applies the entry.

If the deadline passes without a result, the call returns `Timeout`. For writes, this means the outcome is unknown: the write may or may not have been applied.

![Write path: a command is forwarded to the namespace leader, checked, replicated over QUIC, committed by a majority and applied on every replica](docs/diagrams/03-write-path.svg)

## Public API sketch

The app sees these handles:

- In every mode: `Cluster` (membership, events, leases, operator calls) and `Lease` (leadership).
- In store modes: `Kv` (key-value namespace).
- In KV + volumes mode: `Volume` (files).

Everything is async on tokio, and handles can be used from any runtime. Names below are a starting point, not final.

**Clustering** (every mode)

```rust
use quorumfs::{Cluster, Discovery, TlsConfig};

let cluster = Cluster::builder()
    .gossip_key(cluster_key)                       // HMAC key for gossip
    .tls(TlsConfig::from_pem(cert, key, ca)?)      // mTLS for QUIC
    .gossip_bind("0.0.0.0:7946")                   // Foca over UDP
    .data_bind("0.0.0.0:7947")                     // Raft over QUIC
    .discovery(Discovery::Dns("myapp.svc.cluster.local"))
    .tag("zone", "us-west-2a")
    .join().await?;                                // a new cluster: .bootstrap() on exactly one node

let lease = cluster.lead("scheduler").await?;      // waits until acquired
external.put_fenced(lease.fencing_token(), job).await?;
lease.lost().await;                                // resolves if leadership is lost
lease.release().await?;

let mut members = cluster.events();                // NodeUp, NodeDown, Isolated, ...
let health = cluster.health().await;               // joined, node lease held
cluster.leave().await?;                            // hand off duties, then exit
```

**Key-value store** (KV and KV + volumes modes; feature `kv`)

```rust
use quorumfs::{Compare, KvConfig, Op, ReadMode, StoreOptions};

let cluster = Cluster::builder()
    // ... as above ...
    .store(StoreOptions::kv(4 << 30))              // KV mode; memory budget for replicas
    .join().await?;

let kv = cluster.kv("config",                      // open, or create if missing
    KvConfig::new(64 << 20)                        // max_bytes is required
        .replicas(3),
).await?;

let v1 = kv.put("feature/dark-mode", "on").await?;            // -> Version
let e = kv.get("feature/dark-mode").await?;                   // Option<KvEntry { value, version }>
kv.put_if("feature/dark-mode", Some(v1), "off").await?;       // Err(VersionMismatch { current }) if changed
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
let mut events = kv.watch("feature/").await?;                 // Stream<Item = KvEvent>, each with a revision
let mut resumed = kv.watch_from("feature/", last_revision).await?;
let fresh = kv.get_with("feature/x", ReadMode::Local).await?;
```

**File system** (KV + volumes mode; feature `volumes`)

```rust
use quorumfs::{StoreOptions, VolumeConfig};

let cluster = Cluster::builder()
    // ... as above ...
    .store(StoreOptions::kv_and_volumes(4 << 30))  // KV + volumes mode; cluster.kv() works too
    .join().await?;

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

**Operator calls** (not part of normal app flow):

- Every mode: `cluster.force_recover_control(assert_dead)`.
- Store modes: `cluster.force_recover(name)`, `cluster.restore_namespace(name, sink, snapshot_id)`, `cluster.delete_namespace(name)`. These work on KV namespaces and volumes alike.

**Behavior and errors:**

- Methods and types for a layer exist only with its feature, so code that calls them without it doesn't compile.
- In a build with the feature, calling `cluster.kv()` on a clustering-mode cluster, or `cluster.volume()` on a KV-mode cluster, returns `ModeMismatch`.
- `ClusterEvent` and `Error` are `#[non_exhaustive]`, so enabling a feature doesn't break matches written without it.
- Lease names starting with `quorumfs/` are reserved.
- KV namespaces and volumes share one name space per cluster. Opening a name as the wrong kind, or with a different config, fails with `ConfigMismatch`. `cluster.volume()` and `cluster.kv()` open or create; `open_volume()` and `open_kv()` only open.
- Every namespace operation works from any node. A node that holds no replica forwards writes and `Linearizable`/`Lease` reads to the leader, sends `Local` reads to the closest replica (same zone first), and subscribes watches to a replica's stream.
- `ReadMode`: `Linearizable` (leader confirms with a quorum), `Lease` (leader lease, no round trip; relies on the timing assumptions), `Local` (this replica, or the closest one if this node holds none; may be stale). Each namespace has a `default_read`, and `*_with` methods override it per call.
- Errors are typed:
  - Every mode: `ModeMismatch`, `NoReplacementTarget`, `Timeout`, `Shutdown`.
  - Store modes: `NotEnoughReplicas`, `QuotaExceeded`, `TooLarge`, `NotFound`, `ConfigMismatch`, `VersionMismatch { current }`, `Fenced`, `InvalidKey`.
  - Volumes: also `InvalidPath`.
  - `Timeout` on a write means the outcome is unknown.

## Membership with Foca

[Foca](https://docs.rs/foca) (SWIM with suspicion) answers one question: which nodes are alive. It is a state machine with no I/O; quorumfs owns the UDP socket, the timers and the event loop. Its view is eventually consistent, so it is a hint. Raft membership is the source of truth for group ownership, and node leases are the source of truth for fencing. Membership is part of the core and behaves the same in every mode.

**Identity: address, incarnation, renewal.** When a node is declared down, Foca calls `renew()` so the node can rejoin at once, and reports the new identity as `Rename`. A real restart is also reported as `Rename`. quorumfs must tell these apart: a renewed node still has all its RAM, while a restarted one has none. So the identity carries two counters:

- `incarnation` changes only when the process starts. It is `max(now_unix_ms, seen + 1)`, where `seen` is the highest incarnation any reachable seed has recorded for this address, asked over QUIC before the first announce. A wall clock that stepped backwards therefore can't make the new process look older than the old one.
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
- Join: `announce` to each seed from `Discovery` until the `Active` notification, then re-announce to seeds every 30 s to heal partitions. Gossip from a node with a different `cluster_id` or mode is dropped.
- Gossip auth: Foca ships no authentication or encryption. Each datagram is sent as `(cluster_id, mode, sender, unix_ms, counter, payload, mac)`, where `mac` is HMAC-SHA256 over the other fields with the shared cluster key. Receivers drop a datagram with a bad MAC, a timestamp outside ±30 s, or a `(sender, counter)` already seen in that window. Gossip carries no stored data, so integrity is enough.

**Node metadata broadcast.** Each node publishes a small `NodeMeta` via `add_broadcast`. Core fields: Raft address, zone tag, `cluster_id`, mode, supported protocol range and a version counter. In store modes, it also carries memory in use and the number of hosted namespaces. The `BroadcastHandler` keeps the newest version per node. Keep it under a few hundred bytes so it fits in a datagram. Placement reads memory reservations from the control group, not from `NodeMeta`; the usage figure is for observability.

The core handles each notification first, then passes it to the extension. The last column applies only in store modes.

| Foca notification | Core action | Store modes action |
| --- | --- | --- |
| `MemberUp` | Mark the process alive; it becomes a candidate control voter. | Add to the replica candidate pool. If its `ProcessId` was waiting out a grace timer, cancel it. |
| `MemberDown` | Start the `replace_after` timer for a control voter on that process. | Start the `replace_after` grace timer for its replicas. |
| `Rename`, same incarnation | The same process renewed after a false suspicion. Cancel timers; replace nothing. | Same: cancel grace timers. |
| `Rename`, new incarnation | The process restarted with empty RAM. Replace its control-voter seat now. | Treat its replicas as lost now; no grace period. |
| `Idle` | No live peers visible. Emit `Isolated`. | Writes stop by themselves once a namespace loses Raft quorum or its leader loses the node lease. |
| `Active` / `Rejoin` | Joined, or rejoined under a renewed identity. Re-register with the control group. | — |
| `Defunct` | Declared down with no renewal available. Can't happen while `renew()` always returns `Some`; log it as a bug and restart the membership task. | — |
| `ProbeFailed` | Metrics only; suspicion handles the rest. | — |

## Consensus with openraft

The control group is one [openraft](https://docs.rs/openraft/latest/openraft/docs/getting_started/index.html) instance in every mode, and in store modes, each namespace is another. openraft gives election, log replication, membership changes and snapshot transfer. quorumfs targets the openraft 0.10 line, which introduces `RaftNetworkV2` and the `leader_id_adv` / `leader_id_std` modules. Pin the exact version in M0. If 0.10 is still in alpha then, expect API churn and keep openraft types inside `quorumfs-raft`. Trait and method names below follow 0.10; check them against the pinned version.

**Shared Raft plumbing** (`quorumfs-raft`, every mode): `MemLogStore`, the QUIC `RaftNetworkV2`, `GroupRouter`, snapshot streaming, and the node-ID rules. It is generic over the state machine; the control group and namespaces each supply their own.

**Log store (`RaftLogStorage`).** `MemLogStore` is a `BTreeMap<u64, Entry>` plus the vote, all in memory. It implements the log reader, log state, append, truncate, purge and save-vote methods; callbacks fire right after the in-memory write. It tracks unpurged log bytes and triggers a snapshot (`raft.trigger().snapshot()`) at half its group's log cap. At the cap, new writes wait, up to their deadline, until the purge frees space. The control group's cap is fixed at 16 MiB; a namespace's is `max_log_bytes`.

**Network (`RaftNetworkV2`).** `append_entries`, `vote` and `full_snapshot` run over QUIC (quinn). Every message carries a `GroupId`: the control group, or a namespace id plus namespace epoch. One connection per peer pair serves all groups. A `GroupRouter` on the receiving side dispatches to the right `Raft` handle. It drops messages for any group, epoch or `RaftNodeId` that is not in this node's current assignment.

**Snapshots.** A state machine builds a snapshot as an in-memory handle with no serialization, so snapshotting often costs little. Serialization happens only when a snapshot is streamed to a peer or to a sink. The transport writes a header (format version, group, epoch, last log id, membership) and then the state machine's records, on one QUIC stream. The receiver rebuilds state as records arrive, so neither side holds a second serialized copy. In 0.10, the network implementation chooses the snapshot data type: quorumfs uses the handle and streams it in `full_snapshot`. A node installs at most one snapshot at a time.

**Leader IDs.** Groups use openraft's default `leader_id_adv`, where a leader id is `(term, node_id)`. These ids are totally ordered, and a term can have more than one leader. A term alone therefore never identifies a leader. Anything used as a fence uses the full leader id (see [Namespace leaders](#namespace-leaders)).

**Node ID rules.** The [openraft FAQ](https://docs.rs/openraft/latest/openraft/docs/faq/index.html) is explicit: an ID must identify one node with one log for the cluster's lifetime, and lost logs mean undefined behavior.

- A Raft node ID is a `u64` allocated by the control group: `(cluster_epoch << 48) | index`, where `index` is the log index of an `AllocateId` entry. The cluster epoch is bumped whenever the control group is force-recovered. IDs therefore stay unique even though a recovered control group's log indexes start over. IDs are never reused.
- The control group keeps the map `ProcessId → RaftNodeId`. A renewal keeps its Raft ID, and a restart always gets a new one.
- A restarted node never rejoins a group under its old ID with an empty log; that could let it vote twice in one term.
- When a node is removed from a group, it is told, and it shuts that Raft instance down instead of letting it campaign with stale membership.

**Tuning starting points.** Groups span zones by default, so the defaults are safe across zones: `heartbeat_interval` 100 ms and `election_timeout_min/max` 500/1000 ms. Single-zone deployments may use 50 ms and 150/300 ms. Keep the heartbeat under half the minimum election timeout. Snapshots are triggered by log bytes, with `SnapshotPolicy::LogsSinceLast` as a backstop. Keep `max_in_snapshot_log_to_keep` small, and raise `install_snapshot_timeout` for large namespaces.

## Runtime isolation

quorumfs is linked into an app whose own load can stall a shared executor. A missed heartbeat window becomes an election, and with many groups, a storm of them. By default, `Cluster` starts its own multi-thread tokio runtime on dedicated threads (`Runtime::Dedicated { threads: 2 }`) for Foca, Raft and the transport. The public API hands work to it over channels, so it can be called from any runtime. `Runtime::Shared(handle)` uses the app's runtime instead, for apps that can guarantee it is never blocked. This applies in every mode: clustering-mode apps still need lease renewals and control heartbeats on time.

An in-process library can't prevent whole-process pauses: VM stalls, `SIGSTOP`, or GC in an FFI host. [Assumptions](#overview) lists what such pauses can break.

## Control group

A Raft group with 3 voters, spread across zones, in every mode. Its leader repairs its own voter set: when a voter's process is lost (after `replace_after`, or immediately on restart), the leader adds a learner on another live node and swaps it in, as described for namespaces below.

**State machine.** `ControlState<E: ControlExtension>` holds:

- the mode, `cluster_id` and `cluster_epoch`;
- `ProcessId → RaftNodeId`, and evicted processes;
- leases: `name → { holder: ProcessId, token: FencingToken, ttl }`;
- `active_proto` (see [Compatibility and upgrades](#compatibility-and-upgrades));
- `E::State`, the extension's state.

Entries are `ControlEntry<E::Entry>`: core entries such as `AllocateId`, `GrantLease`, `ReleaseLease`, `Evict`, `SetProto`, plus `Ext(E::Entry)`.

- **Clustering mode:** `E = NoExtension`. Its state and entry types are empty, and no store code is linked.
- **Both store modes:** `E = Store`, with namespace records and memory reservations as state.

Every node in a cluster runs the same mode, so every voter applies the same entry types identically. Control logs from different modes are not compatible, which is one reason mode mismatches are refused at join.

**`ControlExtension` (internal trait).** An extension supplies:

- its state, entry type and deterministic apply;
- handlers for membership notifications;
- the coordination work that the control leader runs;
- a `NodeMeta` section;
- a hook into `leave()`.

Extension entries carry their own preconditions, such as an expected record version or a budget check. Apply rejects any entry whose preconditions no longer hold. An entry proposed by a leader that has since been deposed can still commit under the next leader, and these checks keep such an entry from acting on stale decisions. `Store` is the only implementation in v1; the trait isn't public until the open question about plugins is settled.

**Bootstrap.** A new cluster starts when `.bootstrap()` is called on exactly one node, which also fixes the cluster's mode. That node first listens for one gossip round:

- If an existing cluster in the same mode is visible, the node joins it.
- If an existing cluster in another mode is visible, the node returns `ModeMismatch`.
- Otherwise, it generates a `cluster_id`, records the mode, sets `cluster_epoch = 1`, and takes Raft ID `1 << 48` (later IDs use log indexes above 0). It then initializes a one-voter control group and grows it to 3 voters as nodes join.

Nodes without `.bootstrap()` never initialize a group; they wait for the control group to assign them an ID. Deriving the bootstrapper automatically was rejected: two nodes partitioned at startup could both pick themselves.

**Recovering the control group.** If the control group loses its majority, an operator calls `cluster.force_recover_control(assert_dead)` on a surviving control voter, naming the lost voters' `ProcessId`s. The call fails if any of them is visible in gossip. Otherwise, it starts a new one-voter control group from the survivor's state with `cluster_epoch + 1` and grows it back to 3. IDs and tokens carry the epoch in their top bits, so nothing allocated after recovery can collide with, or sort below, anything allocated before. The new leader waits a full node-lease and lease TTL before treating any lease as expired. Entries committed only on the lost majority, such as a lease grant, may be gone, and the result says so. In store modes, namespace records are then reconciled (see [Namespace coordination](#namespace-coordination)).

> **Operator responsibility:** only call this when the named voters are known to be gone, for example because their processes were terminated. If they are merely partitioned, two control groups will exist.

## Leadership and fencing

Core, every mode.

### Node leases

Every node holds a node lease from the control group, renewed every `node_lease_ttl / 3`.

- **Validity:** a node treats its lease as valid until `ttl − lease_margin` after it sent the last renewal that succeeded.
- **Renewals are RPCs to the control leader, not log writes.** The leader batches the renewals that arrive in a round, and confirms it is still leader with one `ensure_linearizable()` per batch. Then it acknowledges them and records the receive time in volatile memory.
- **Leader changes:** a new control leader treats every lease as renewed at the moment it became leader, so it never judges a lease expired before its holder would.
- **Eviction:** an evicted process's lease is never renewed again, and it must restart to rejoin.

What depends on the node lease:

- Every lease the node holds: losing the node lease ends them.
- In store modes, namespace leaders: they serve writes and `Linearizable` reads only while holding a valid node lease, which lets `force_recover` fence voters it can't reach. The cost is that namespace writes depend on reaching the control group at least once per `ttl`.

### Leases

App-level leaders are leases in the control group, and each grant carries a fencing token that only ever increases. The token is what makes leadership safe: a paused old leader can still wake up and act, but anything that checks tokens rejects its stale one.

- **State:** `name → { holder: ProcessId, token: FencingToken, ttl }`. Replicated state holds no expiry times. Expiry is tracked in the leader's volatile memory, as for node leases, so apply stays deterministic.
- **`lead(name)`, or `lead_with(name, ttl)`** (default TTL 10 s): the control leader checks its volatile table. If the lease is free, or its holder hasn't renewed for a full TTL by the leader's monotonic clock, the leader proposes `GrantLease { name, holder, ttl, expected: Option<FencingToken> }`.
  - Apply grants only if the current token equals `expected` (compare-and-set), so neither racing grants nor a deposed leader's proposal can grant twice.
  - The token is `(cluster_epoch << 48) | index`, where `index` is the log index of the grant.
- **Renewal:** every `ttl / 3`, by RPC, batched and leader-confirmed like node leases.
- **When the holder treats the lease as lost:** at `ttl − lease_margin` after sending its last successful renewal, or when it loses its node lease.
- **New control leader:** waits a full TTL from its election before granting any lease that wasn't released.
- **`lease.lost()`** resolves on a failed renewal past the margin, loss of the node lease, `leave()`, or removal of this node.
- **`lease.release()`** frees it immediately with a `ReleaseLease { name, token }` write.

**Using the token.**

- **External systems:** pass `lease.fencing_token()` with every write, and have the system reject any token lower than the highest it has seen. `FencingToken` is a `u64`, so most stores can compare it natively.
- **quorumfs namespaces:** in store modes, quorumfs does this check itself. `kv.put_fenced(&lease, …)`, `Op`s in a fenced transaction, and `vol.write_fenced(&lease, …)` are rejected with `Fenced` once a newer holder of the same lease has written to that namespace (see [Fenced writes](#fenced-writes)).
- **Across recovery:** tokens strictly increase across grants and across control-group recovery.

![Fencing token layout (cluster epoch and log index), and a timeline in which a paused holder's stale write is rejected as Fenced](docs/diagrams/05-leases-and-fencing.svg)

## Replicated namespaces

Everything from here to [Cluster config and operations](#cluster-config-and-operations) applies only in store modes. A **namespace** is one Raft group holding an ordered map from keys to values. Each KV store is a namespace of kind `Kv`, and each volume is a namespace of kind `Volume`. Both run the same state machine; the kind only changes the key rules and which API can open it.

![Example 6-node cluster across 3 zones: control group voters and KV and volume replicas, with a write forwarded to a namespace leader](docs/diagrams/04-cluster-topology.svg)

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
    Value   { key: Key, cmp: Cmp, value: Bytes },
}

pub enum TxnOp { Get { key: Key }, Put { key: Key, value: Bytes }, Delete { key: Key }, Append { key: Key, data: Bytes } }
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
- Otherwise, apply records `token` and applies the op.

The table is replicated state, so the check holds under any pause: a holder that wakes up after its lease passed to someone else can't overwrite the new holder's writes. Fence entries live as long as the namespace; their count is bounded by the number of distinct lease names used against it.

**Determinism.** Apply depends only on the entry and the current state: no clocks, no randomness, no node-local config. Key rules, quota and size checks happen in apply against the namespace record's kind and `max_bytes`, both fixed when the namespace is created. Every replica therefore returns the same result. The testkit compares state hashes at equal applied indexes.

**State machine (`RaftStateMachine`).** `NamespaceTree` holds:

- `im::OrdMap<Key, Value>`;
- the session table and the fence table;
- `last_applied` and the last membership.

```rust
pub struct Value { chunks: im::Vector<Bytes>, len: u64, version: Version }
```

`Put` stores the entry's `Bytes` as a single chunk. `Append` pushes a chunk, so it costs O(appended bytes), not O(value size). When a value passes 64 chunks, the replica merges small chunks. That merge only changes the local representation, never a result. Reads return a cheap clone of the chunk list that implements `Buf`. A snapshot handle is a clone of the persistent map plus both tables, and is streamed as records.

**Quota.** `max_bytes` caps the sum of key and value sizes. A write that would pass it fails with `QuotaExceeded`. In a transaction, the size after all ops is what counts.

**Reads.**

- `Linearizable`: `ensure_linearizable()` on the leader, or `read_log_id` from the leader plus wait-for-apply on a follower. Either way, the leader must hold a valid node lease.
- `Lease`: `ReadPolicy::LeaseRead`. This is only safe under the timing assumptions, so prefer `Linearizable` unless latency demands otherwise.
- `Local`: read the local `NamespaceTree`, which may be stale.

Each read result carries the revision it was served at.

**Watches.** Each event carries the revision that produced it. `watch_from(prefix, revision)` replays events after `revision` from the replica's unpurged log. If that part of the log has already been purged, the stream starts with a `Resync` event and the caller should re-read the prefix. If the replica serving a watch is removed or replaced, the watch moves to another replica and resumes from its last revision.

### Namespace coordination

The control leader runs placement, repair, `leave()` hand-offs, `force_recover`, `ForgetClients` and reconciliation for every namespace, whatever its kind.

**Store state in the control group** (`Store::State`):

- Namespace records: `name → { kind: Kv | Volume, config, epoch, voters, state: Active | Recovering | Deleted, version }`.
- Per-node budgets and reservations: `RaftNodeId → { budget, reserved }`.

**Store entries** (`Store::Entry`), each applied only if its preconditions still hold:

- `CreateNamespace`: rejected if the name exists, or if `kind = Volume` in KV mode.
- `DeleteNamespace`.
- `Reserve { node, bytes, record_version }`: applies only if the reservation fits and the record is unchanged.
- `SetVoters { name, voters, record_version }`.
- `Release { node, bytes }`.
- `FenceNamespace { name, new_epoch, evict, record_version }`.

**Leader changes.** A new control leader rebuilds its working state from scratch:

- It reads the store state.
- It restarts grace timers from now for any process that is still down. This may replace a replica later than strictly needed, but never earlier.
- It resumes any repair from the group's actual Raft membership.

**Namespace records vs Raft membership.** Each namespace's Raft membership is the truth about who holds its data. The record is the coordinator's copy, updated after every change. After a control-group recovery, every node reports the groups it hosts with their memberships, and the control leader reconciles records to them before resuming repairs.

**Replacing a dead replica.**

1. Trigger: the grace timer fires for a `MemberDown` process, or a `Rename` arrives with a new incarnation.
2. The control leader picks a target node that isn't already a voter and fits `spread_by` and unreserved memory. It commits `Reserve`, so two placements can't both take the last free space.
3. The namespace leader calls `add_learner(new_id, node, blocking = true)`; the snapshot streams first, then the log tail.
4. Once the learner has caught up, one `change_membership` call promotes it and removes the dead ID. openraft uses joint consensus internally.
5. The control leader commits `SetVoters` and `Release` for the dead replica's reservation. It then tells the removed node to drop the group if that node is still running.
6. All membership changes for a group run through one serialized queue on its leader, because concurrent calls can interleave into an unintended config. If the namespace leader or the control leader changes mid-repair, the repair restarts at step 3 from the group's actual membership. Before retrying, any reservation for a target that never joined is released.

If no target exists, the namespace stays under-replicated with `NamespaceDegraded` raised, and the control leader retries whenever a `MemberUp` adds capacity.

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
| `replace_after` | `Duration` | 30 s | Grace before a `MemberDown` replica is replaced. Restarts are replaced immediately. |
| `snapshot_sink` | `Option<Sink>` | `None` | Periodic export of namespace snapshots to a directory or custom store. |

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

1. The control leader classifies each voter. A voter is lost if its node lease has expired, and alive if its node still holds one. If the alive voters form a majority, the call is refused: the group isn't lost, the caller's side is just partitioned from it.
2. It commits `FenceNamespace`, which bumps the record's epoch and evicts the lost processes. Their node leases are never renewed again, and they must restart, under a new incarnation, to rejoin.
3. It waits `node_lease_ttl × (1 + max_clock_drift)`. By then, any lost voter that is still running has stopped acknowledging writes and `Linearizable` reads.
4. It picks the most up-to-date survivor (the highest last log id, including uncommitted entries) and starts a fresh group under new Raft IDs and the new epoch, seeded with `install_full_snapshot()`. Normal repair then restores the replica count.
5. The result names the old group's last known commit index and the survivor's, so the caller knows which writes may be gone.

Survivors shut down their old Raft instances, and `GroupRouter` drops traffic for the old epoch. A lost voter that pauses between its lease check and sending an acknowledgement (see [Assumptions](#overview)) can still acknowledge a write that the new group doesn't have.

![force_recover in five steps, when it is refused, and the namespace before and after recovery](docs/diagrams/07-force-recover.svg)

**Memory budget.** Each node's budget comes from `StoreOptions::kv(memory_budget)` or `StoreOptions::kv_and_volumes(memory_budget)`, and is shared by all namespaces the node hosts, of either kind.

- **Per replica:** at placement, the control leader reserves `max_bytes + max_log_bytes` against the target's budget.
- **Snapshot headroom:** each node also keeps headroom equal to its largest hosted `max_bytes`, for its one in-flight snapshot install. A lagging follower briefly holds both its old map and the incoming one.
- **Placement:** fails if reservations plus headroom would exceed the budget.
- **Not reserved:** session tables, fence tables, watch buffers and QUIC buffers are bounded by config but not counted, so set the budget below the process memory limit.

### Namespace leaders

`kv.leader()` and `vol.leader()` expose the namespace's current Raft leader and a `NamespaceFence { epoch, term, leader: RaftNodeId }`, compared lexicographically. Apps can use it to pin work to where a namespace's writes land, and as a fencing token for that namespace.

The fence is totally ordered because:

- leader ids `(term, node_id)` are totally ordered and only grow;
- the epoch grows on `force_recover`.

The term alone is not a fence, because `leader_id_adv` allows more than one leader per term, and a recovered group's terms start over.

## Key-value store

KV and KV + volumes modes. The `Kv` handle turns calls into namespace commands.

**Keys and values.**

- A key is 1 to 1,024 arbitrary bytes, anything `AsRef<[u8]>`; other lengths are `InvalidKey`. Keys sort bytewise.
- A value is any bytes up to `max_write_bytes`. `get` returns `KvEntry { value, version }`, where `value` is a cheap handle that implements `Buf`.

**Operations.**

| Call | Effect |
| --- | --- |
| `get(key)`, `get_with(key, mode)` | The entry, or `None`. |
| `put(key, value)` | Replace or create; returns the new version. |
| `put_if(key, expected, value)` | Write only if the version equals `expected` (`None` = absent); otherwise `VersionMismatch { current }`. |
| `append(key, data)` | Append to the value, creating it if absent. |
| `delete(key)`, `delete_if(key, expected)` | Remove; deleting an absent key succeeds and returns `Version(0)`. |
| `scan(prefix, cursor, limit)`, `range(start..end, cursor, limit)` | Ordered keys and entries, one page at a time; each page is consistent at its revision, but pages may see different revisions. |
| `txn()` | `when(Compare…)` conditions, then `then(Op…)` or `otherwise(Op…)`; all-or-nothing in one log entry, returning `TxnResult { succeeded, responses, revision }`. Nested transactions aren't allowed. |
| `put_fenced(&lease, key, value)`, `txn().fenced(&lease)` | As above, plus the namespace's fence check for that lease. |
| `watch(prefix)`, `watch_from(prefix, revision)` | Stream of `KvEvent { revision, key, kind: Put { value, version } \| Delete }`, plus `Resync`. |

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

KV + volumes mode only. A volume is a namespace of kind `Volume`. `quorumfs-volume` is a thin layer that checks paths and turns file calls into namespace commands.

| File call | Namespace command |
| --- | --- |
| `write(path, bytes)` | `Put` |
| `write_if(path, expected, bytes)` | `Txn` comparing the version, then `Put` |
| `write_fenced(&lease, path, bytes)` | `Put` with `fence` |
| `append(path, bytes)` | `Append` |
| `rename(from, to)` | `Move` |
| `delete(path)` | `Delete` |
| `read(path)` | `get`, returning `FileContent` |
| `list(prefix)` | prefix scan of keys only, all pages |
| `watch(prefix)`, `watch_from(prefix, revision)` | namespace watch, mapped to `FsEvent { revision, path, kind: Written \| Deleted }` plus `Resync` |

**Paths.** A path is UTF-8 and `/`-separated, with no leading `/`, no empty segments, no `.` or `..` segments, and at most 1,024 bytes; anything else is `InvalidPath`. The rules are checked in the volume API and again in apply for `Volume` namespaces, so no client version can store an invalid path. The namespace is flat: directories are implicit prefixes, `list(prefix)` returns every path that starts with `prefix`, and `rename` moves one file.

**What volumes add over a KV namespace.**

- **Path rules:** a volume accepts only valid paths.
- **Larger writes:** the default `max_write_bytes` is larger.
- **File-shaped results and events:** results and events use file types.

Everything else is shared with the KV store: replication, repair, recovery, quotas, read modes, conditional and fenced writes.

## Cluster config and operations

| Field | Mode | Default | Meaning |
| --- | --- | --- | --- |
| `node_lease_ttl` | every | 10 s | Node lease length; renewed every `ttl / 3`. |
| `lease_margin` | every | 2 s | Safety margin for node leases and leases. Must be at least `2 × ttl × max_clock_drift` plus the longest pause to tolerate. |
| `max_clock_drift` | every | 1% | Assumed bound on monotonic clock-rate difference. |
| `leave_timeout` | every | 5 min | How long `leave()` waits for a replacement target. |
| `runtime` | every | `Dedicated { threads: 2 }` | See [Runtime isolation](#runtime-isolation). |
| `StoreOptions` memory budget | store modes | required | Bytes this node may reserve for namespace replicas. |

**`cluster.leave()`** runs these steps:

1. If this node is a control voter, the control leader adds a replacement voter and removes this node. If this node is the control leader, it transfers leadership first.
2. In store modes, for each hosted namespace:
   1. If this node is the leader, transfer leadership.
   2. Ask the control leader for a replacement. The namespace leader adds it as a learner, then promotes it and removes this node.
   3. Wait until the full replica count is restored.
3. Release held leases and the node lease, then leave Foca.

Each wait is bounded by `leave_timeout`, after which `leave()` fails with `NoReplacementTarget` unless `LeaveOptions { shrink: true }` is set.

**Correlated failures are the main risk.** Deploys, node pools and power events kill many nodes at once. Kubernetes guidance, for every mode:

- Use a `preStop` hook that calls `leave()`. Because `leave()` blocks until hand-off finishes, the rollout can't move on while this node's duties are still being transferred.
- Set `terminationGracePeriodSeconds` above the time `leave()` needs: seconds in clustering mode, or the time to stream this node's largest namespaces in store modes. If the grace period kills `leave()`, the exit counts as a crash.
- Make the readiness probe `cluster.health()`: ready once joined and holding a node lease, so the next `leave()` has a target.
- Use a PodDisruptionBudget with `maxUnavailable: 1`.
- In store modes, run at least `replicas + 1` pods, or use `maxSurge: 1` so the rollout adds a spare. `health()` also reports the cluster's under-replicated namespace count for alerts and rollout tooling.
- Spread pods across zones, so control voters and `spread_by` replicas land in different zones.
- Every pod in one cluster must use the same mode. Apps that need different modes run separate clusters, each with its own `cluster_id`, seeds and ports.

**Clustering-mode failure summary.**

| Event | Outcome |
| --- | --- |
| A minority of control voters dies | Leases and renewals continue; the control leader replaces the voters. |
| Control group loses its majority | No grants or renewals. Held leases are lost after `ttl − lease_margin`, so `lost()` resolves on every holder. Membership events continue. Recover with `force_recover_control`. |
| A lease holder dies or pauses | The lease is granted elsewhere after its TTL, with a higher token. |
| Full cluster restart | The control group is rebuilt by bootstrap; leases start over under a new cluster. |

## Compatibility and upgrades

Wire and log encodings use postcard, which is not self-describing, so compatibility is explicit:

- **Version negotiation:** every node advertises a supported range `[min_proto, max_proto]` and its mode in `NodeMeta` and in the first frame on each QUIC connection. Peers with no overlapping version, or a different mode, refuse to connect.
- **Activating new versions:** the control group records `active_proto`. It is raised by a Raft write only after every member supports the new version. No node proposes a `StoreOp` variant, `Compare` variant, control or extension entry, or message newer than `active_proto`.
- **Encoding rules:** enum variants are append-only. Never add fields to an existing message or entry; add a new variant or message instead.
- **Snapshot formats:** snapshot streams and sink snapshots start with a format version, and readers support the current and previous formats.
- **Supported upgrades:** rolling upgrades between adjacent minor versions (N ↔ N+1) within a mode. Features new in N+1 activate only once no N node remains.

**Changing mode.** A cluster's mode can't change in place. To move an app to a mode with more layers, bootstrap a new cluster in that mode, with a new `cluster_id` and ports, and move the app over. Lease tokens start over there, so external systems that check tokens must accept the new cluster's tokens; resetting their high-water mark is the app's decision. To keep KV data, export it with a snapshot sink and restore it into the new cluster with `restore_namespace`.

## Security

- **Transport:** QUIC uses mutual TLS. Each node presents a certificate signed by the cluster CA from `TlsConfig`, and peers reject anything else. A self-signed mode exists only behind the `dev-insecure` feature.
- **Gossip:** authenticated with HMAC and replay protection, as described under Foca. `cluster_id` and mode keep clusters that share a network apart.
- **Operator calls:** `force_recover*`, `restore_namespace` and `delete_namespace` are Rust calls inside the app. quorumfs exposes no remote admin endpoint, so access control is the app's job.
- **Data access:** any node in the cluster can read and write every namespace; there is no per-namespace access control in v1.

## Crate layout and dependencies

A Cargo workspace with one public facade crate and internal crates per layer, so each layer can be tested alone. The dependency direction is strict and follows the layers: `quorumfs-volume` → `quorumfs-store` → `quorumfs-control`. Nothing depends on a crate above it, and the facade pulls in `quorumfs-store` only with `kv` and `quorumfs-volume` only with `volumes`.

```text
quorumfs/
├── Cargo.toml                 # workspace
├── crates/
│   ├── quorumfs/              # public facade: Cluster, Lease, errors, runtime; Kv behind `kv`; Volume behind `volumes`
│   ├── quorumfs-membership/   # Foca runtime, NodeId, NodeMeta, gossip auth, discovery providers
│   ├── quorumfs-transport/    # Transport trait; QUIC pool, framing, version/mode handshake, GroupId routing
│   ├── quorumfs-raft/         # MemLogStore, RaftNetworkV2, GroupRouter, snapshot streaming (generic)
│   ├── quorumfs-control/      # ControlState<E>, IDs, node leases, leases, ControlExtension, NoExtension
│   ├── quorumfs-store/        # Store extension, NamespaceTree, sessions, fences, namespace manager,
│   │                          #   placement/repair/recovery, forwarding, watches, sinks, Kv API
│   ├── quorumfs-volume/       # file API over store namespaces: path rules, FileContent, FsEvent
│   └── quorumfs-testkit/      # simulated cluster and network, fault injection, history checkers
└── examples/
    ├── leader-job.rs          # clustering mode (--no-default-features)
    ├── config-store.rs        # KV mode (--no-default-features --features kv)
    └── three-nodes.rs         # KV + volumes mode (default features)
```

![Crate dependency graph grouped by feature flag, with external crates and the testkit](docs/diagrams/08-crates-and-features.svg)

| Dependency | Needed by | Used for |
| --- | --- | --- |
| `tokio` | every mode | Runtime, timers, channels |
| `foca` 2 (`std`, `tracing`, `postcard-codec`), pinned in M0 | every mode | SWIM membership |
| `openraft` 0.10 (`serde`), pinned in M0 | every mode | Raft for the control group and namespaces |
| `quinn` + `rustls` | every mode | QUIC transport with mutual TLS |
| `serde` + `postcard` | every mode | Wire and snapshot encoding |
| `hmac` + `sha2` | every mode | Gossip authentication |
| `bytes` | every mode | Shared buffers |
| `hickory-resolver` | every mode | DNS discovery |
| `tracing`, `metrics` | every mode | Observability |
| `thiserror` | every mode | Error types |
| `im` | `kv` feature | Persistent maps and chunk vectors for cheap snapshots |
| `kube` | `k8s` feature | Kubernetes discovery |
| `mdns-sd` | `mdns` feature | LAN discovery |
| `proptest`, `turmoil` | dev | Property tests, simulated network |

## Milestones

Ten phases, each ending in a test that proves it before the next one starts. Each mode is complete before work on the next layer begins:

- clustering mode after M3;
- KV mode after M6;
- KV + volumes mode after M7.

Hand Claude Code one milestone at a time, with this doc in the repo as `docs/DESIGN.md`.

![Milestones M0 to M9 with their exit tests, and where each mode is complete](docs/diagrams/09-milestones.svg)

**M0 — Workspace skeleton**

- [ ] Create the workspace and crate stubs from the layout above; MSRV and edition pinned; `kv`, `volumes`, `k8s`, `mdns`, `dev-insecure` features declared, with `volumes` implying `kv`.
- [ ] CI: `cargo fmt --check`, `clippy -D warnings`, and `cargo test` for three feature sets: `--no-default-features`, `--no-default-features --features kv`, and `--all-features`.
- [ ] Pin exact `foca` and `openraft` versions; check every trait and method name in this doc against them and update the doc.
- [ ] Check that the crate name is available; publish it with 0.1.0, not as a placeholder.

* Exit: CI green on an empty workspace in all three feature sets.

**M1 — Testkit and membership**

- [ ] `Transport` trait with a QUIC implementation and a seeded in-memory simulation (drop, delay, duplicate, reorder, partition); controllable clocks with drift and pauses; history recorder.
- [ ] Dedicated runtime and channel-based API plumbing.
- [ ] `NodeId` with incarnation and renewal, seed query for `seen`, Foca runtime task over UDP, `DelayQueue` timers, gossip HMAC with replay window.
- [ ] Static and DNS discovery; periodic re-announce to seeds.
- [ ] `NodeMeta` broadcast with mode, and the `cluster.events()` stream.

* Exit: 5 simulated nodes converge; a killed node is reported down; a restarted node produces `Rename` with a new incarnation, even after its wall clock steps backwards; a node paused past suspicion produces `Rename` with the same incarnation.

**M2 — Control group**

- [ ] `quorumfs-raft`: `MemLogStore` (passes openraft's storage test suite), QUIC `RaftNetworkV2`, `GroupRouter`, streamed snapshots.
- [ ] `ControlState<E>` with `NoExtension`; explicit bootstrap recording `cluster_id`, mode and `cluster_epoch`; Raft ID allocation; `ProcessId → RaftNodeId` map.
- [ ] Mode and version checks in gossip and the QUIC handshake; `ModeMismatch` from `join()` and `.bootstrap()`.
- [ ] Control-voter self-repair; control part of `leave()`; node leases.

* Exit:
  - The control group bootstraps on one node and grows to 3 voters across zones.
  - Under random kills, one node at a time, Raft IDs stay unique and the voter set repairs itself.
  - Node leases survive control-leader changes.
  - A second `.bootstrap()` node started into an existing cluster joins it.
  - Nodes in each pair of different modes refuse each other, with no Raft traffic exchanged.

**M3 — Leases and fencing (clustering mode complete)**

- [ ] `lead()`, compare-and-set grants, batched leader-confirmed renewal, `lost()`, `release()`, epoch-prefixed tokens, reserved `quorumfs/` names.
- [ ] `health()`; the `leader-job` example.

* Exit:
  - Under partitions and control-leader changes, tokens strictly increase and no two grants share a token.
  - With drift and pauses within the assumptions, no holder believes it holds a lease after the control leader would grant it to someone else.
  - `leader-job` runs with `--no-default-features`, and the dependency tree contains no `quorumfs-store`, `quorumfs-volume` or `im`.

**M4 — One replicated namespace**

- [ ] `Command`, `StoreOp` (`Put`, `Append`, `Delete`, `Move`), session table, versions, `NamespaceTree` with chunked values and O(1) snapshots.
- [ ] The `Store` control extension: namespace records and lifecycle (open or create, `ConfigMismatch`, `delete_namespace`), memory reservations with preconditions, placement with zone spread.
- [ ] `StoreOptions::kv`; basic `Kv` API (`get`, `put`, `delete`, `scan`); forwarding from nodes that hold no replica.

* Exit:
  - A 3-replica namespace is placed on 3 distinct nodes across zones.
  - Linearizable put and get work.
  - Killing the leader mid-write while clients retry loses no acknowledged write and duplicates no append.
  - Replica state hashes match.
  - Concurrent placements never exceed a budget.
  - Every node can read and write every namespace.

**M5 — Repair, leave and recovery**

- [ ] Foca events → grace timer, or immediate on restart → add learner → promote and remove.
- [ ] Namespace part of `leave()`, with `leave_timeout` and `shrink`.
- [ ] `force_recover()` with fencing; reconciliation after control-leader changes.

* Exit:
  - 1,000 random kill/restart rounds, never more than one node down at a time: zero acknowledged writes lost.
  - False-suspicion rounds shorter than `replace_after` replace nothing.
  - Changing the control leader mid-repair leaves no leaked reservation.
  - `force_recover` is refused for a partitioned minority while the majority is alive.
  - After real majority loss, old voters stop acknowledging before the new group accepts writes.

**M6 — Key-value store complete (KV mode complete)**

- [ ] `put_if`, `delete_if`, `append`, `range`, `txn` with `Compare`, fence table with `put_fenced` and fenced transactions, `watch`/`watch_from` with `Resync`, read modes, quotas, size limits, key rules, typed errors.
- [ ] The `config-store` example.

* Exit:
  - A proptest of random command sequences, including transactions and retries, matches a model.
  - The linearizability checker passes on KV histories under faults.
  - A paused former lease holder's fenced writes are rejected after a new holder writes.
  - `config-store` runs with `--no-default-features --features kv`, and the dependency tree contains no `quorumfs-volume`.

**M7 — File system (KV + volumes mode complete)**

- [ ] `StoreOptions::kv_and_volumes`; `Volume` namespaces with path rules checked in apply; `write`, `write_if`, `write_fenced`, `append`, `rename`, `delete`, `read`, `list`, `watch`; `FileContent`, `FsEvent`.

* Exit:
  - A proptest of random file operations matches a model `BTreeMap`.
  - The linearizability checker passes on whole-volume histories under faults.
  - A KV-mode cluster rejects volume creation.
  - KV namespaces and volumes coexist in one KV + volumes cluster, sharing one memory budget.

**M8 — Durability, upgrades and security**

- [ ] Snapshot sink trait with a directory implementation, covering namespaces and namespace records; `restore_namespace`; restore after bootstrap.
- [ ] `force_recover_control()` with namespace-record reconciliation.
- [ ] Protocol ranges, `active_proto`, versioned snapshot formats.
- [ ] Mutual TLS on QUIC.

* Exit:
  - A full cluster restart restores from the sink, losing only writes after the last snapshot.
  - Control-group majority loss is recovered with no reuse of Raft IDs or tokens, in every mode.
  - A mixed N / N+1 cluster passes the chaos suite in each mode.

**M9 — Hardening and 0.1.0**

- [ ] `metrics`: under-replicated seconds, repair duration, elections, lease renewals, memory reserved vs used, rejected fenced writes.
- [ ] Election stability with the dedicated runtime while the app's runtime is saturated.
- [ ] Rustdoc for the public API, with a "choosing a mode" page; three examples; README.

* Exit: chaos suite green in every mode; publish 0.1.0.

## Testing strategy

Correctness is proven by invariants checked over recorded histories in a simulated, fault-injected cluster, not by happy-path tests alone. Every layer is tested in every mode that includes it.

**Layers**

- Unit and property:
  - `NodeId` conflict ordering.
  - Control-entry apply, including lease compare-and-set and store preconditions, against a model.
  - `NamespaceTree::apply` against a model ordered map with proptest, covering every `StoreOp`, transactions, fences, quotas, resent commands, and key and path rules.
- Storage conformance: openraft's storage test suite on `MemLogStore` with `ControlState<NoExtension>`, `ControlState<Store>` and `NamespaceTree`.
- Determinism: control and namespace state hashes are compared at equal applied indexes throughout every simulation run.
- Simulation: `quorumfs-testkit` runs N nodes in one process, all in the same mode. All traffic goes through the `Transport` trait's seeded simulation, with controllable clocks (drift, pauses). Use `turmoil` for the UDP gossip path where it fits. Running quinn itself under turmoil would need a custom `AsyncUdpSocket`, so QUIC is covered by a smaller set of real-network integration tests instead.
- History checking: every client op is logged with start time, end time and result.
  - Lease histories are checked for token order and overlap.
  - Namespace histories, both KV and volumes, are checked for linearizability over the whole namespace as one map, covering every operation, transactions included. The model applies each resent command once.
- Build checks: CI asserts that the clustering build has no `quorumfs-store`, `quorumfs-volume` or `im` in its dependency tree, and that the KV build has no `quorumfs-volume`.

**Fault scenarios**

- Every mode:
  - Start a node in each other mode against a running cluster, and a `.bootstrap()` node next to a cluster in another mode (expect `ModeMismatch` and no Raft traffic).
  - Restart a node on the same address (expect `Rename` with a new incarnation), including with its wall clock stepped backwards.
  - Pause a node past Foca's suspicion timeout (expect `Rename` with the same incarnation and no replacement before `replace_after`).
  - Kill or pause the lease holder; partition it away; kill the control leader during a grant.
  - Control group majority loss, then `force_recover_control()`.
  - Rolling restart of every node with `leave()`.
  - Saturate the app's runtime.
  - Mixed-version cluster during a rolling upgrade.
- Store modes:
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

**Invariants**

- A cluster never contains nodes of different modes, and no Raft message crosses modes.
- A Raft node ID is never assigned twice, including across control-group recovery.
- Lease tokens strictly increase, including across control-group recovery, and no two grants share one.
- Replicas with the same applied index have identical state, in every group and every mode.
- In store modes:
  - No acknowledged write is lost while a majority of a namespace's voters stays alive.
  - `Linearizable` reads never return a value older than a completed write.
  - A resent command takes effect at most once.
  - Transactions are all-or-nothing.
  - A fenced write with a token lower than one already recorded never applies.
  - A node's reservations never exceed its memory budget.
  - After `force_recover` completes, the old group acknowledges no further writes (within the timing assumptions).

## Open questions

- [ ] Plugins: stabilize `ControlExtension` and the namespace state-machine interface, so apps can supply their own replicated state machines next to KV and volumes?
- [ ] Pluggable storage backends for namespaces (for example, a disk-backed engine for KV), behind a `NamespaceStorage` trait?
- [ ] Large KV namespaces: split a namespace into key ranges across several Raft groups, to go beyond one node's memory?
- [ ] Keys bound to a lease (removed when the lease is lost), for service registries?
- [ ] Multi-version reads and consistent multi-page scans?
- [ ] Per-namespace access control?
- [ ] In store modes, a per-node opt-out of hosting replicas, for nodes short on memory?
- [ ] An in-place migration to a mode with more layers that keeps leases, tokens and data, instead of a new cluster?
- [ ] Control group size: fixed 3, or 5 once the cluster has 5+ nodes in 3+ zones?
- [ ] Large files: chunk a value across several log entries to lift `max_write_bytes`?
- [ ] An async replication mode for higher write throughput, accepting loss of recent writes?
- [ ] Many namespaces: when per-group heartbeats get too costly, coalesce them per node pair, or move to an engine built for multi-raft?
- [ ] Live reconfiguration: changing `replicas` or `max_bytes` on an existing namespace, as a log entry so apply stays deterministic.
- [ ] Let a namespace opt out of node leases, so it keeps accepting writes while the control group is down, at the price of no `force_recover`?
- [ ] Automatic bootstrap (for example `bootstrap_expect(n)`) as a convenience over explicit `.bootstrap()`, and how to make it partition-safe.
- [ ] Snapshot sink targets beyond a local directory (S3 and others) and their format.
- [ ] FUSE adapter: worth it, and which subset of POSIX it would promise.

## Revision history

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
