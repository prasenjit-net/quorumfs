//! Milestone M4 exit tests: cache partitions and replication in a simulated cluster.
//!
//! All under paused tokio time. Nodes live in zones `i % 3`; node 0 bootstraps.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use quorumfs_cache::{CacheError, CacheNodeSettings, CacheSpec, CacheTable};
use quorumfs_control::ControlSettings;
use quorumfs_membership::{Extension, ProcessId, Profile};
use quorumfs_testkit::{ClusterOptions, SimCluster};

const PARTITIONS: u32 = 256;
const BUDGET: u64 = 64 << 20;

fn control() -> ControlSettings {
    ControlSettings {
        replace_after: Duration::from_secs(5),
        node_lease_ttl: Duration::from_secs(3),
        lease_margin: Duration::from_millis(500),
        ..ControlSettings::new("sim")
    }
}

fn cache_settings(budget: u64) -> CacheNodeSettings {
    CacheNodeSettings {
        partitions: PARTITIONS,
        // node_lease_ttl × 1% drift.
        failover_grace: Duration::from_millis(30),
        ..CacheNodeSettings::new(budget)
    }
}

async fn cluster(nodes: usize, seed: u64) -> SimCluster {
    cluster_with(nodes, seed, BUDGET).await
}

async fn cluster_with(nodes: usize, seed: u64, budget: u64) -> SimCluster {
    let c = SimCluster::start(ClusterOptions {
        nodes,
        seed,
        profile: Profile::CORE.with(Extension::Cache),
        control: Some(control()),
        cache: Some(cache_settings(budget)),
        ..ClusterOptions::default()
    })
    .await;
    let ready = c
        .wait_until(Duration::from_secs(60), |c| {
            (0..c.len()).all(|i| {
                let t = c.cache(i).table();
                t.partitions == PARTITIONS && t.budgets.len() == c.len()
            })
        })
        .await;
    assert!(
        ready,
        "the cache never set up: {:?}",
        c.cache(0).table().budgets
    );
    c
}

fn spec(max_bytes: u64, replicas: u8) -> CacheSpec {
    CacheSpec {
        replicas,
        ..CacheSpec::new(max_bytes)
    }
}

/// Wait until every partition has `replicas` copies, all in sync, on every node's table.
async fn settled(c: &SimCluster, replicas: usize) {
    let ok = c
        .wait_until(Duration::from_secs(60), |c| {
            (0..c.len()).filter(|&i| c.is_running(i)).all(|i| {
                let t = c.cache(i).table();
                t.table
                    .iter()
                    .all(|p| p.copies.len() == replicas && p.in_sync.len() == replicas)
            })
        })
        .await;
    assert!(
        ok,
        "placement never settled: {}",
        summary(&c.cache(0).table())
    );
}

fn summary(t: &CacheTable) -> String {
    let mut copies: BTreeMap<ProcessId, usize> = BTreeMap::new();
    let mut short = 0;
    for p in &t.table {
        for c in &p.copies {
            *copies.entry(*c).or_default() += 1;
        }
        short += usize::from(p.in_sync.len() < p.copies.len());
    }
    format!("copies per node {copies:?}; partitions not fully in sync: {short}")
}

#[tokio::test(start_paused = true)]
async fn writes_from_any_node_reach_the_primary() {
    let c = cluster(3, 41).await;
    let cache = c.cache(0).create("web", spec(1 << 20, 2)).await.unwrap();
    settled(&c, 2).await;
    let v1 = cache.put(b"session/42", "hello").await.unwrap();
    let other = c.cache(2).open("web").await.unwrap();
    let got = other.get(b"session/42").await.unwrap().unwrap();
    assert_eq!((got.value.as_ref(), got.version), (&b"hello"[..], v1));

    // Versions grow; put_if compares them; delete reports presence.
    let v2 = other
        .put_if(b"session/42", Some(v1), "again")
        .await
        .unwrap();
    assert!(v2 > v1);
    assert_eq!(
        cache.put_if(b"session/42", Some(v1), "stale").await,
        Err(CacheError::VersionMismatch { current: Some(v2) })
    );
    cache.put_if(b"lock", None, "me").await.unwrap();
    assert!(matches!(
        other.put_if(b"lock", None, "you").await,
        Err(CacheError::VersionMismatch { current: Some(_) })
    ));
    assert!(cache.delete(b"session/42").await.unwrap());
    assert!(!cache.delete(b"session/42").await.unwrap());
    assert_eq!(other.get(b"session/42").await.unwrap(), None);

    // Opening with other settings, bad keys and oversized entries are refused.
    assert_eq!(
        c.cache(1)
            .create("web", spec(2 << 20, 2))
            .await
            .unwrap_err(),
        CacheError::ConfigMismatch
    );
    assert_eq!(cache.put(b"", "x").await, Err(CacheError::InvalidKey));
    assert_eq!(
        cache.put(&[0; 1025], "x").await,
        Err(CacheError::InvalidKey)
    );
    let share = (1 << 20) / u64::from(PARTITIONS);
    assert_eq!(
        cache.put(b"big", vec![0u8; share as usize]).await,
        Err(CacheError::TooLarge)
    );
}

#[tokio::test(start_paused = true)]
async fn partitions_spread_evenly_across_nodes_and_zones() {
    let c = cluster(5, 42).await;
    c.cache(0).create("web", spec(1 << 20, 2)).await.unwrap();
    settled(&c, 2).await;
    let t = c.cache(3).table();
    let zone = |p: &ProcessId| {
        (0..c.len())
            .find(|&i| c.control(i).process() == *p)
            .map(|i| i % 3)
            .unwrap()
    };
    let mut copies: BTreeMap<ProcessId, usize> = BTreeMap::new();
    let mut primaries: BTreeMap<ProcessId, usize> = BTreeMap::new();
    for p in &t.table {
        let zones: BTreeSet<usize> = p.copies.iter().map(zone).collect();
        assert_eq!(zones.len(), 2, "copies share a zone: {p:?}");
        *primaries.entry(p.copies[0]).or_default() += 1;
        for copy in &p.copies {
            *copies.entry(*copy).or_default() += 1;
        }
    }
    let spread = |m: &BTreeMap<ProcessId, usize>| {
        assert_eq!(m.len(), 5);
        m.values().max().unwrap() - m.values().min().unwrap()
    };
    assert!(spread(&primaries) <= 1, "{primaries:?}");
    assert!(spread(&copies) <= 1, "{copies:?}");
}

/// What a writer knows about one key: the last acknowledged write, and any attempt since
/// whose outcome is unknown.
#[derive(Clone, Debug, Default)]
struct KeyLog {
    acked: Option<(u64, quorumfs_cache::CacheVersion)>,
    unknown: Vec<u64>,
}

type Logs = std::sync::Arc<std::sync::Mutex<BTreeMap<String, KeyLog>>>;

/// Write increasing counters to its own keys until stopped; record every outcome.
async fn writer(
    cache: quorumfs_cache::CacheHandle<quorumfs_testkit::SimTransport>,
    id: usize,
    logs: Logs,
) {
    let mut n = 0u64;
    loop {
        n += 1;
        let key = format!("w{id}/k{}", n % 16);
        // Unknown until acknowledged: the writer may die mid-write.
        logs.lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .unknown
            .push(n);
        match cache.put(key.as_bytes(), n.to_string()).await {
            Ok(version) => {
                let mut logs = logs.lock().unwrap();
                let log = logs.entry(key.clone()).or_default();
                if let Some((_, previous)) = log.acked {
                    assert!(
                        version > previous,
                        "{key}: version {version:?} after {previous:?}"
                    );
                }
                log.acked = Some((n, version));
                log.unknown.clear();
            }
            Err(CacheError::Shutdown) => return,
            Err(e) => assert_eq!(e, CacheError::Timeout, "{key}"),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn killing_primaries_loses_no_acknowledged_write_and_applies_none_twice() {
    let mut c = cluster(5, 43).await;
    c.cache(0).create("web", spec(4 << 20, 2)).await.unwrap();
    settled(&c, 2).await;
    let logs = Logs::default();
    let mut writers: Vec<Option<tokio::task::AbortHandle>> = vec![None; 5];
    let spawn = |c: &SimCluster, i: usize, logs: &Logs, round: usize| {
        let cache = c.cache(i).clone();
        let logs = logs.clone();
        tokio::spawn(async move {
            let handle = cache.open("web").await.unwrap();
            writer(handle, i * 100 + round, logs).await;
        })
        .abort_handle()
    };
    for (i, w) in writers.iter_mut().enumerate() {
        *w = Some(spawn(&c, i, &logs, 0));
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    for (round, victim) in [1usize, 3, 0, 4].into_iter().enumerate() {
        if let Some(w) = writers[victim].take() {
            w.abort();
        }
        c.kill(victim);
        // Its primaries fail over once its node lease runs out; writers keep going.
        tokio::time::sleep(Duration::from_secs(6)).await;
        c.restart(victim).await;
        settled(&c, 2).await;
        writers[victim] = Some(spawn(&c, victim, &logs, round + 1));
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    for w in writers.iter_mut().filter_map(Option::take) {
        w.abort();
    }
    settled(&c, 2).await;

    let reader = c.cache(2).open("web").await.unwrap();
    let logs = logs.lock().unwrap().clone();
    let mut checked = 0;
    for (key, log) in &logs {
        let Some((acked, version)) = log.acked else {
            continue;
        };
        let got = reader.get(key.as_bytes()).await.unwrap();
        let got = got.unwrap_or_else(|| panic!("{key}: acknowledged write {acked} lost"));
        let value: u64 = std::str::from_utf8(&got.value).unwrap().parse().unwrap();
        if value == acked {
            // Applied once: a second application would have bumped the version.
            assert_eq!(got.version, version, "{key}: write {acked} applied twice");
        } else {
            assert!(
                log.unknown.contains(&value),
                "{key}: holds {value}, but {acked} was the last acknowledged write ({log:?})"
            );
            assert!(
                got.version > version,
                "{key}: {got:?} older than {version:?}"
            );
        }
        checked += 1;
    }
    assert!(checked >= 50, "only {checked} keys checked");
}

#[tokio::test(start_paused = true)]
async fn a_paused_former_primary_serves_no_write_after_failover() {
    let c = cluster(5, 44).await;
    let cache0 = c.cache(0).create("web", spec(1 << 20, 2)).await.unwrap();
    settled(&c, 2).await;
    let victim = 1;
    let victim_process = c.control(victim).process();
    let table = c.cache(0).table();
    let key = (0..)
        .map(|i| format!("key-{i}"))
        .find(|k| {
            let p = cache0.partition(k.as_bytes()) as usize;
            table.table[p].primary() == Some(victim_process)
        })
        .unwrap();
    let partition = cache0.partition(key.as_bytes()) as usize;
    let first = cache0.put(key.as_bytes(), "before").await.unwrap();

    c.pause(victim);
    // Past the node lease, failover, and a write through the new primary.
    let during = cache0.put(key.as_bytes(), "during").await.unwrap();
    let failed_over = c.cache(0).table().table[partition].epoch;
    assert!(during.epoch >= failed_over && during > first);
    tokio::time::sleep(Duration::from_secs(3)).await;
    c.resume(victim);

    // The old primary's own handle still thinks it is the primary, but its node lease has
    // lapsed: the write ends up at the new primary, in the new epoch.
    let stale = c.cache(victim).open("web").await.unwrap();
    let after = stale.put(key.as_bytes(), "after").await.unwrap();
    assert!(
        after.epoch >= failed_over,
        "{after:?} written in an old epoch"
    );
    assert!(after > during);
    let got = cache0.get(key.as_bytes()).await.unwrap().unwrap();
    assert_eq!((got.value.as_ref(), got.version), (&b"after"[..], after));
    assert_ne!(
        c.cache(0).table().table[partition].primary(),
        Some(victim_process)
    );
}

#[tokio::test(start_paused = true)]
async fn a_slow_backup_leaves_the_in_sync_set_and_is_never_promoted() {
    let mut c = cluster(5, 45).await;
    let cache = c.cache(0).create("web", spec(1 << 20, 3)).await.unwrap();
    settled(&c, 3).await;
    let index_of = |c: &SimCluster, p: ProcessId| {
        (0..c.len())
            .find(|&i| c.is_running(i) && c.control(i).process() == p)
            .unwrap()
    };
    // A partition whose primary and backups don't include the writer's node, 0.
    let table = c.cache(0).table();
    let (key, partition) = (0..)
        .map(|i| format!("key-{i}"))
        .map(|k| {
            let p = cache.partition(k.as_bytes()) as usize;
            (k, p)
        })
        .find(|(_, p)| !table.table[*p].copies.contains(&c.control(0).process()))
        .unwrap();
    let info = table.table[partition].clone();
    let primary = index_of(&c, info.copies[0]);
    let slow = index_of(&c, info.copies[1]);
    let steady = index_of(&c, info.copies[2]);

    // The slow backup stops hearing from its primary.
    c.partition(&[primary], &[slow]);
    let mut last = None;
    for n in 0..5 {
        last = Some(cache.put(key.as_bytes(), format!("v{n}")).await.unwrap());
    }
    let dropped = c
        .wait_until(Duration::from_secs(5), |c| {
            !c.cache(0).table().table[partition].is_in_sync(&info.copies[1])
        })
        .await;
    let now = c.cache(0).table().table[partition].clone();
    assert!(dropped, "the slow backup is still in sync: {now:?}");
    assert!(now.is_in_sync(&info.copies[2]));

    // The primary dies: the in-sync backup takes over, never the slow one.
    c.kill(primary);
    let promoted = c
        .wait_until(Duration::from_secs(30), |c| {
            let p = &c.cache(0).table().table[partition];
            p.primary().is_some_and(|p| p != info.copies[0])
        })
        .await;
    assert!(promoted);
    let after = c.cache(0).table().table[partition].clone();
    assert_eq!(after.primary(), Some(info.copies[2]), "{after:?}");
    assert_eq!(after.lineage, info.lineage, "the partition started over");
    let got = cache.get(key.as_bytes()).await.unwrap().unwrap();
    assert_eq!((got.value.as_ref(), Some(got.version)), (&b"v4"[..], last));
    let _ = steady;
    c.heal();
}

#[tokio::test(start_paused = true)]
async fn no_copy_or_node_goes_over_its_memory() {
    let budget = 1 << 20;
    let c = cluster_with(5, 46, budget).await;
    let max_bytes = 1 << 20;
    let cache = c
        .cache(0)
        .create("small", spec(max_bytes, 2))
        .await
        .unwrap();
    // A second cache would need more than the nodes' budgets.
    assert_eq!(
        c.cache(1)
            .create("big", spec(4 << 20, 2))
            .await
            .unwrap_err(),
        CacheError::NotEnoughCapacity
    );
    assert_eq!(
        c.cache(1)
            .create("wide", spec(1 << 10, 6))
            .await
            .unwrap_err(),
        CacheError::NotEnoughReplicas
    );
    settled(&c, 2).await;
    // Write three times what the cache holds: it evicts, and never refuses.
    let value = vec![7u8; 1000];
    for i in 0..3000u32 {
        cache
            .put(format!("k{i}").as_bytes(), value.clone())
            .await
            .unwrap();
    }
    let share = max_bytes / u64::from(PARTITIONS);
    let table = c.cache(0).table();
    let mut held = 0;
    for i in 0..c.len() {
        for p in 0..PARTITIONS {
            if let Some(bytes) = c.cache(i).copy_bytes(p, cache.id()) {
                assert!(bytes <= share, "node {i} partition {p}: {bytes} > {share}");
                held += bytes;
            }
        }
        let reserved = table.reserved(&c.control(i).process());
        assert!(reserved <= budget, "node {i} reserves {reserved}");
    }
    // Both copies hold close to the whole cache.
    assert!(held > max_bytes, "only {held} bytes held");
    // The latest writes survived eviction.
    assert!(cache.get(b"k2999").await.unwrap().is_some());
}
