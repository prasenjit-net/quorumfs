//! Milestone M6 exit tests: one replicated namespace in a simulated cluster.
//!
//! All under paused tokio time. Nodes live in zones `i % 3`; node 0 bootstraps.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_control::{ControlReply, ControlSettings};
use quorumfs_kv::{Kv, KvError, ReadMode, Version};
use quorumfs_membership::{Extension, ProcessId, Profile};
use quorumfs_store::{
    NamespaceKind, NamespaceSpec, StoreEntry, StoreEntryReply, StoreError, StoreNodeSettings,
    StoreRefusal,
};
use quorumfs_testkit::{ClusterOptions, Metrics, SimCluster, SimTransport};

const BUDGET: u64 = 256 << 20;

fn control() -> ControlSettings {
    ControlSettings {
        replace_after: Duration::from_secs(5),
        node_lease_ttl: Duration::from_secs(3),
        lease_margin: Duration::from_millis(500),
        ..ControlSettings::new("sim")
    }
}

async fn cluster(nodes: usize, seed: u64, budget: u64) -> SimCluster {
    let c = SimCluster::start(ClusterOptions {
        nodes,
        seed,
        profile: Profile::CORE.with(Extension::Kv),
        control: Some(control()),
        store: Some(StoreNodeSettings {
            request_timeout: Duration::from_secs(10),
            ..StoreNodeSettings::new(budget)
        }),
        ..ClusterOptions::default()
    })
    .await;
    // Ready for placement: every node's budget recorded, its node lease held, and its
    // zone known to every other node. And ready for faults: the control group has all its
    // voters, so pausing one node doesn't take every node lease with it.
    let all: Vec<usize> = (0..nodes).collect();
    let ready = c
        .wait_until(Duration::from_secs(60), |c| {
            c.converged(&all)
                && (0..c.len()).all(|i| {
                    c.store(i).table().budgets.len() == c.len() && c.control(i).node_lease_valid()
                })
                && c.control_leaders()
                    .iter()
                    .any(|&l| c.control(l).status().voters.len() == nodes.min(3))
        })
        .await;
    assert!(ready, "the store never registered every node");
    c
}

fn spec(max_bytes: u64) -> NamespaceSpec {
    NamespaceSpec::new(NamespaceKind::Kv, max_bytes)
}

async fn kv(c: &SimCluster, node: usize, name: &str) -> Kv<SimTransport> {
    let ns = c.store(node).open(name, NamespaceKind::Kv).await.unwrap();
    Kv::new(ns).unwrap()
}

/// The simulated node a process runs on.
fn node_of(c: &SimCluster, process: &ProcessId) -> usize {
    (0..c.len())
        .find(|&i| c.node(i).gossip == process.addr)
        .expect("a simulated node")
}

/// Wait until a replica of `id` leads its group; return its node.
async fn leader(c: &SimCluster, id: u64) -> usize {
    let mut found = None;
    let ok = c
        .wait_until(Duration::from_secs(30), |c| {
            found =
                (0..c.len()).find(|&i| c.is_running(i) && !c.is_paused(i) && c.store(i).leads(id));
            found.is_some()
        })
        .await;
    assert!(ok, "namespace {id} never elected a leader");
    found.unwrap()
}

/// Wait until every running replica of `id` has applied the same revision, then check
/// their state hashes match. Returns that revision.
async fn hashes_match(c: &SimCluster, id: u64, replicas: &[usize]) -> u64 {
    let states = |c: &SimCluster| -> Vec<(u64, u64)> {
        replicas
            .iter()
            .filter_map(|&i| c.store(i).replica_states().get(&id).copied())
            .collect()
    };
    let ok = c
        .wait_until(Duration::from_secs(30), |c| {
            let s = states(c);
            s.len() == replicas.len() && s.iter().all(|(rev, _)| *rev == s[0].0)
        })
        .await;
    let s = states(c);
    assert!(ok, "replicas never reached one revision: {s:?}");
    assert!(
        s.iter().all(|(_, hash)| *hash == s[0].1),
        "replica states differ at revision {}: {s:?}",
        s[0].0
    );
    s[0].0
}

#[tokio::test(start_paused = true)]
async fn a_namespace_spreads_across_zones_and_serves_every_node() {
    let c = cluster(6, 61, BUDGET).await;
    // Created from a node that may hold no replica.
    let ns = c
        .store(5)
        .create("config", NamespaceKind::Kv, spec(1 << 20))
        .await
        .unwrap();
    let record = ns.record().clone();
    let nodes: BTreeSet<usize> = record.voters.values().map(|p| node_of(&c, p)).collect();
    let zones: BTreeSet<usize> = nodes.iter().map(|i| i % 3).collect();
    assert_eq!((nodes.len(), zones.len()), (3, 3), "{nodes:?}");
    leader(&c, record.id).await;

    // Every node writes; every node then reads every write, linearizably.
    let handles: Vec<Kv<SimTransport>> = {
        let mut v = Vec::new();
        for i in 0..c.len() {
            v.push(kv(&c, i, "config").await);
        }
        v
    };
    let mut versions = BTreeMap::new();
    for (i, h) in handles.iter().enumerate() {
        let key = format!("from/{i}");
        let v = h
            .put(key.as_bytes(), Bytes::from(format!("node {i}")))
            .await
            .unwrap();
        versions.insert(key, v);
        // Read right after the write, from another node: it is there.
        let next = &handles[(i + 1) % handles.len()];
        let got = next
            .get(format!("from/{i}").as_bytes())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (got.value, got.version),
            (Bytes::from(format!("node {i}")), v)
        );
    }
    let all: Vec<Version> = versions.values().copied().collect();
    assert!(
        all.windows(2).all(|w| w[0] < w[1]),
        "versions grow: {all:?}"
    );
    for h in &handles {
        for (key, version) in &versions {
            let got = h.get(key.as_bytes()).await.unwrap().unwrap();
            assert_eq!(got.version, *version, "{key}");
        }
    }

    // Scans page through in key order.
    let mut seen = Vec::new();
    let mut cursor: Option<Bytes> = None;
    loop {
        let page = handles[4]
            .scan(b"from/", cursor.as_deref(), 4)
            .await
            .unwrap();
        seen.extend(page.entries.iter().map(|(k, _)| k.clone()));
        match page.cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    let keys: Vec<Bytes> = versions.keys().map(|k| Bytes::from(k.clone())).collect();
    assert_eq!(seen, keys);
    // Local reads from a node with no replica go to a replica.
    let outsider = (0..c.len()).find(|i| !nodes.contains(i)).unwrap();
    let local = handles[outsider]
        .get_with(b"from/0", ReadMode::Local)
        .await
        .unwrap();
    assert!(local.is_some());

    // Deletes; appends; errors.
    let h = &handles[2];
    assert!(h.delete(b"from/0").await.unwrap() > Version::ABSENT);
    assert_eq!(h.delete(b"from/0").await.unwrap(), Version::ABSENT);
    assert_eq!(handles[3].get(b"from/0").await.unwrap(), None);
    h.append(b"log", Bytes::from_static(b"a")).await.unwrap();
    h.append(b"log", Bytes::from_static(b"b")).await.unwrap();
    assert_eq!(handles[0].get(b"log").await.unwrap().unwrap().value, "ab");
    assert_eq!(h.put(b"", Bytes::new()).await, Err(KvError::InvalidKey));
    assert_eq!(
        h.put(b"big", Bytes::from(vec![0u8; 2 << 20])).await,
        Err(KvError::TooLarge)
    );
    assert_eq!(
        c.store(1)
            .create("config", NamespaceKind::Kv, spec(2 << 20))
            .await
            .unwrap_err(),
        StoreError::ConfigMismatch
    );
    assert_eq!(
        c.store(1)
            .open("nope", NamespaceKind::Kv)
            .await
            .unwrap_err(),
        StoreError::NotFound
    );
    hashes_match(&c, record.id, &nodes.iter().copied().collect::<Vec<_>>()).await;

    // Deleting stops every replica; handles then fail with NotFound.
    c.store(0).delete("config").await.unwrap();
    let ok = c
        .wait_until(Duration::from_secs(10), |c| {
            (0..c.len()).all(|i| !c.store(i).replica_states().contains_key(&record.id))
        })
        .await;
    assert!(ok, "replicas outlived their namespace");
    assert_eq!(h.get(b"log").await, Err(KvError::NotFound));
}

/// What one appender wrote and learned.
#[derive(Debug, Default)]
struct AppendLog {
    acked: BTreeSet<u64>,
    unknown: BTreeSet<u64>,
}

type Logs = Arc<Mutex<BTreeMap<String, AppendLog>>>;

/// Append `n;` pieces with increasing `n` to key `key` until stopped.
async fn appender(handle: Kv<SimTransport>, key: String, logs: Logs) {
    for n in 1u64.. {
        let piece = Bytes::from(format!("{n};"));
        // Unknown until acknowledged: the appender may be stopped mid-call.
        logs.lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .unknown
            .insert(n);
        match handle.append(key.as_bytes(), piece).await {
            Ok(_) => {
                let mut logs = logs.lock().unwrap();
                let log = logs.entry(key.clone()).or_default();
                log.unknown.remove(&n);
                log.acked.insert(n);
            }
            Err(KvError::Shutdown) => return,
            Err(e) => assert_eq!(e, KvError::Timeout, "{key}"),
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn leader_failures_mid_write_lose_no_acknowledged_append_and_duplicate_none() {
    let metrics = Metrics::capture();
    let mut c = cluster(5, 62, BUDGET).await;
    let ns = c
        .store(0)
        .create("log", NamespaceKind::Kv, spec(16 << 20))
        .await
        .unwrap();
    let record = ns.record().clone();
    let voters: Vec<usize> = record.voters.values().map(|p| node_of(&c, p)).collect();
    leader(&c, record.id).await;

    let logs = Logs::default();
    let mut writers: BTreeMap<usize, tokio::task::AbortHandle> = BTreeMap::new();
    for i in 0..c.len() {
        for w in 0..2 {
            let handle = kv(&c, i, "log").await;
            let task = tokio::spawn(appender(handle, format!("n{i}/w{w}"), logs.clone()));
            writers.insert(i * 10 + w, task.abort_handle());
        }
    }
    tokio::time::sleep(Duration::from_secs(2)).await;

    // The leader pauses past an election, then comes back as a follower.
    let first = leader(&c, record.id).await;
    c.pause(first);
    tokio::time::sleep(Duration::from_secs(3)).await;
    c.resume(first);
    tokio::time::sleep(Duration::from_secs(3)).await;
    // The leader is cut off from everyone, then healed.
    let second = leader(&c, record.id).await;
    let others: Vec<usize> = (0..c.len()).filter(|&i| i != second).collect();
    c.partition(&[second], &others);
    tokio::time::sleep(Duration::from_secs(3)).await;
    c.heal();
    tokio::time::sleep(Duration::from_secs(3)).await;
    // The leader is killed mid-write, for good: the group runs on with two voters.
    let third = leader(&c, record.id).await;
    for w in 0..2 {
        if let Some(task) = writers.remove(&(third * 10 + w)) {
            task.abort();
        }
    }
    c.kill(third);
    tokio::time::sleep(Duration::from_secs(5)).await;
    for task in writers.values() {
        task.abort();
    }

    let alive: Vec<usize> = voters.iter().copied().filter(|&i| i != third).collect();
    leader(&c, record.id).await;
    hashes_match(&c, record.id, &alive).await;
    let reader = kv(&c, alive[0], "log").await;
    let logs: Vec<(String, AppendLog)> = std::mem::take(&mut *logs.lock().unwrap())
        .into_iter()
        .collect();
    let mut acked = 0;
    for (key, log) in &logs {
        let value = reader.get(key.as_bytes()).await.unwrap();
        let value = value.map(|e| e.value).unwrap_or_default();
        let text = std::str::from_utf8(&value).unwrap();
        let pieces: Vec<u64> = text
            .split(';')
            .filter(|p| !p.is_empty())
            .map(|p| p.parse().unwrap())
            .collect();
        let distinct: BTreeSet<u64> = pieces.iter().copied().collect();
        assert_eq!(
            distinct.len(),
            pieces.len(),
            "{key}: an append applied twice: {text}"
        );
        assert!(
            pieces.windows(2).all(|w| w[0] < w[1]),
            "{key}: appends out of order: {text}"
        );
        for n in &log.acked {
            assert!(distinct.contains(n), "{key}: acknowledged append {n} lost");
        }
        for n in &distinct {
            assert!(
                log.acked.contains(n) || log.unknown.contains(n),
                "{key}: {n} was never sent"
            );
        }
        acked += log.acked.len();
    }
    assert!(acked >= 500, "only {acked} appends acknowledged");
    // The first election, then one per killed leader at least.
    let elections = metrics.counter("quorumfs_raft_elections_total", &[("group", "namespace")]);
    assert!(elections >= 2, "{elections} namespace elections");
}

#[tokio::test(start_paused = true)]
async fn concurrent_placements_never_exceed_a_budget() {
    // Each replica reserves 4 MiB of data and 16 MiB of log, and each node keeps 4 MiB of
    // headroom: 4 replicas per node, 20 across the cluster, so 6 namespaces of 3.
    let budget = 84 << 20;
    let c = cluster(5, 63, budget).await;
    let mut creates = Vec::new();
    for n in 0..10 {
        let store = c.store(n % c.len()).clone();
        creates.push(tokio::spawn(async move {
            store
                .create(&format!("ns{n}"), NamespaceKind::Kv, spec(4 << 20))
                .await
        }));
    }
    let mut created = 0;
    for task in creates {
        match task.await.unwrap() {
            Ok(_) => created += 1,
            Err(e) => assert_eq!(e, StoreError::NotEnoughReplicas),
        }
    }
    assert_eq!(created, 6, "namespaces created");
    let ok = c
        .wait_until(Duration::from_secs(10), |c| {
            c.store(0).table().namespaces.len() == created
        })
        .await;
    assert!(ok, "node 0 never saw every namespace");
    let table = c.store(0).table();
    assert_eq!(table.namespaces.len(), created);
    let mut replicas = 0;
    for process in table.budgets.keys() {
        let reserved = table.reserved(process);
        assert!(reserved <= budget, "{process:?} reserves {reserved}");
        replicas += table.hosted_by(process).count();
    }
    assert_eq!(replicas, created * 3);

    // Placements committed at once, past the planner, onto the nodes with room left: apply
    // takes the first that fits and refuses the rest.
    let room: Vec<ProcessId> = table
        .budgets
        .keys()
        .filter(|p| table.fits(p, &spec(4 << 20)))
        .copied()
        .collect();
    assert!(!room.is_empty());
    let leader = c.control_leaders()[0];
    let mut writes = Vec::new();
    for n in 0..5 {
        let control = c.control_handle(leader);
        let entry = StoreEntry::CreateNamespace {
            name: format!("direct{n}"),
            kind: NamespaceKind::Kv,
            spec: NamespaceSpec {
                replicas: room.len() as u8,
                ..spec(4 << 20)
            },
            placement: room.clone(),
        };
        writes.push(tokio::spawn(
            async move { control.write(entry.entry()).await },
        ));
    }
    let mut placed = 0;
    for write in writes {
        let ControlReply::Ext(reply) = write.await.unwrap().unwrap() else {
            panic!("not a store reply");
        };
        match StoreEntryReply::decode(&reply).unwrap() {
            StoreEntryReply::Created(_) => placed += 1,
            other => assert_eq!(other, StoreEntryReply::Refused(StoreRefusal::Placement)),
        }
    }
    assert_eq!(placed, 1);
    let table = c.control(leader).read(|s| {
        s.extension::<quorumfs_store::StoreState>(quorumfs_control::ExtId::STORE)
            .unwrap()
            .table()
            .clone()
    });
    for process in table.budgets.keys() {
        let reserved = table.reserved(process);
        assert!(reserved <= budget, "{process:?} reserves {reserved}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_lagging_replica_catches_up_from_a_streamed_snapshot() {
    let c = cluster(3, 64, BUDGET).await;
    // A small log: snapshots every 256 KiB of entries.
    let spec = NamespaceSpec {
        max_write_bytes: 64 << 10,
        max_log_bytes: 512 << 10,
        ..spec(8 << 20)
    };
    let ns = c
        .store(0)
        .create("snap", NamespaceKind::Kv, spec)
        .await
        .unwrap();
    let record = ns.record().clone();
    let first = leader(&c, record.id).await;
    let lagging = (0..3).find(|&i| i != first).unwrap();
    c.pause(lagging);
    let h = kv(&c, first, "snap").await;
    // 4 MiB in 128 values of 32 KiB, with appends: many snapshots go by.
    for i in 0..128u32 {
        let key = format!("k{:03}", i % 64);
        let value = Bytes::from(vec![i as u8; 32 << 10]);
        if i % 2 == 0 {
            h.put(key.as_bytes(), value).await.unwrap();
        } else {
            h.append(key.as_bytes(), value).await.unwrap();
        }
    }
    c.resume(lagging);
    let revision = hashes_match(&c, record.id, &[0, 1, 2]).await;
    assert!(revision >= 128);
    let local = kv(&c, lagging, "snap").await;
    let got = local
        .get_with(b"k001", ReadMode::Local)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.value.len(), 64 << 10);
}
