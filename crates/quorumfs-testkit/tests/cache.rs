//! Milestone M4 and M5 exit tests: cache partitions, replication, moves and near caches in
//! a simulated cluster.
//!
//! All under paused tokio time. Nodes live in zones `i % 3`; node 0 bootstraps.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use quorumfs_cache::{CacheError, CacheNodeSettings, CacheSpec, CacheTable};
use quorumfs_control::ControlSettings;
use quorumfs_membership::{Extension, ProcessId, Profile};
use quorumfs_testkit::{ClusterOptions, Metrics, SimCluster};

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
    let checked = verify_acked(&c, 2, &logs).await;
    assert!(checked >= 50, "only {checked} keys checked");
}

/// Check every acknowledged write in `logs` through node `via`: each key holds its last
/// acknowledged write, applied once, or a later attempt. Returns the keys checked.
async fn verify_acked(c: &SimCluster, via: usize, logs: &Logs) -> usize {
    let reader = c.cache(via).open("web").await.unwrap();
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
    checked
}

#[tokio::test(start_paused = true)]
async fn a_paused_former_primary_serves_no_write_after_failover() {
    let metrics = Metrics::capture();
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
    let stale = c.cache(victim).open("web").await.unwrap();
    c.resume(victim);

    // With cache traffic cut, the old primary can't learn the new table. Once its node
    // lease is back, it still serves no primary read from its old copy.
    c.net.mute_service(quorumfs_cache::CACHE_SERVICE, true);
    let renewed = c
        .wait_until(Duration::from_secs(10), |c| {
            c.control(victim).node_lease_valid()
        })
        .await;
    assert!(renewed, "the old primary never renewed its node lease");
    let read = tokio::time::timeout(
        Duration::from_secs(2),
        stale.get_with(key.as_bytes(), quorumfs_cache::CacheRead::Primary),
    )
    .await;
    match read {
        Err(_) => {}
        Ok(Ok(Some(e))) if e.version >= during => {}
        other => panic!("the old primary served a stale read: {other:?}"),
    }
    c.net.mute_service(quorumfs_cache::CACHE_SERVICE, false);

    // The old primary's own handle still thinks it is the primary, but its node lease has
    // lapsed: the write ends up at the new primary, in the new epoch.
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
    assert!(metrics.counter("quorumfs_cache_failovers_total", &[]) >= 1);
}

#[tokio::test(start_paused = true)]
async fn a_slow_backup_leaves_the_in_sync_set_and_is_never_promoted() {
    let metrics = Metrics::capture();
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
    assert!(metrics.counter("quorumfs_cache_in_sync_shrinks_total", &[]) >= 1);
}

#[tokio::test(start_paused = true)]
async fn no_copy_or_node_goes_over_its_memory() {
    let metrics = Metrics::capture();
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
    let evictions = metrics.counter("quorumfs_cache_evictions_total", &[]);
    assert!(evictions > 0);
    // One cache, so every eviction carries its name.
    let name = c.cache(0).table().caches.keys().next().cloned().unwrap();
    assert_eq!(
        metrics.counter("quorumfs_cache_evictions_total", &[("cache", &name)]),
        evictions
    );
}

// ---- M5: moves, drains, linearizable primary reads, near caches ----

fn spawn_writer(c: &SimCluster, i: usize, logs: &Logs, round: usize) -> tokio::task::AbortHandle {
    let cache = c.cache(i).clone();
    let logs = logs.clone();
    tokio::spawn(async move {
        let handle = cache.open("web").await.unwrap();
        writer(handle, i * 100 + round, logs).await;
    })
    .abort_handle()
}

/// Whether placement is settled and even, on the first live node's table: every partition
/// has `replicas` in-sync copies in distinct zones and no move under way, all on live
/// nodes, and copies per live node differ by at most one.
fn balanced(c: &SimCluster, replicas: usize) -> bool {
    imbalance(c, replicas).is_none()
}

/// Why placement isn't settled and even, if it isn't.
fn imbalance(c: &SimCluster, replicas: usize) -> Option<String> {
    let live: Vec<usize> = (0..c.len()).filter(|&i| c.is_running(i)).collect();
    let t = c.cache(live[0]).table();
    let index = |p: &ProcessId| live.iter().copied().find(|&i| c.control(i).process() == *p);
    let mut copies: BTreeMap<ProcessId, usize> =
        live.iter().map(|&i| (c.control(i).process(), 0)).collect();
    for (i, p) in t.table.iter().enumerate() {
        if p.copies.len() != replicas || p.in_sync.len() != replicas || p.joining.is_some() {
            return Some(format!("partition {i} not settled: {p:?}"));
        }
        let zones: BTreeSet<Option<usize>> =
            p.copies.iter().map(|p| index(p).map(|i| i % 3)).collect();
        if zones.len() != replicas || zones.contains(&None) {
            return Some(format!("partition {i} zones {zones:?}: {p:?}"));
        }
        for copy in &p.copies {
            match copies.get_mut(copy) {
                Some(n) => *n += 1,
                None => return Some(format!("partition {i} on a dead node: {p:?}")),
            }
        }
    }
    let spread = copies.values().max().unwrap() - copies.values().min().unwrap();
    (spread > 1).then(|| format!("copies per node {copies:?}"))
}

async fn wait_balanced(c: &SimCluster, replicas: usize) {
    let ok = c
        .wait_until(Duration::from_secs(120), |c| balanced(c, replicas))
        .await;
    assert!(
        ok,
        "placement never evened out: {}",
        imbalance(c, replicas).unwrap_or_default()
    );
}

#[tokio::test(start_paused = true)]
async fn adding_nodes_moves_partitions_until_even_with_no_write_lost() {
    let mut c = cluster(5, 47).await;
    c.cache(0).create("web", spec(4 << 20, 2)).await.unwrap();
    settled(&c, 2).await;
    // Two nodes go; the other three take every copy.
    c.kill(3);
    c.kill(4);
    wait_balanced(&c, 2).await;
    let lineages: Vec<u64> = c.cache(0).table().table.iter().map(|p| p.lineage).collect();

    let logs = Logs::default();
    let writers: Vec<_> = (0..3).map(|i| spawn_writer(&c, i, &logs, 0)).collect();
    tokio::time::sleep(Duration::from_secs(2)).await;
    // They come back as new processes, and partitions move to them while writes go on.
    c.restart(3).await;
    c.restart(4).await;
    wait_balanced(&c, 2).await;
    let t = c.cache(0).table();
    for i in [3, 4] {
        let p = c.control(i).process();
        let held = t
            .table
            .iter()
            .filter(|info| info.slot(&p).is_some())
            .count();
        assert!(held >= 100, "node {i} holds {held} copies");
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    for w in writers {
        w.abort();
    }
    // Moves never restart a partition.
    for (info, lineage) in c.cache(0).table().table.iter().zip(&lineages) {
        assert_eq!(info.lineage, *lineage, "a partition started over: {info:?}");
    }
    let checked = verify_acked(&c, 4, &logs).await;
    assert!(checked >= 40, "only {checked} keys checked");
}

#[tokio::test(start_paused = true)]
async fn a_rolling_restart_with_drains_loses_no_acknowledged_write() {
    let mut c = cluster(4, 48).await;
    c.cache(0).create("web", spec(4 << 20, 2)).await.unwrap();
    wait_balanced(&c, 2).await;
    let lineages: Vec<u64> = c.cache(0).table().table.iter().map(|p| p.lineage).collect();
    let logs = Logs::default();
    let mut writers: Vec<Option<tokio::task::AbortHandle>> = (0..4)
        .map(|i| Some(spawn_writer(&c, i, &logs, 0)))
        .collect();
    tokio::time::sleep(Duration::from_secs(2)).await;
    for (round, i) in [2usize, 0, 3, 1].into_iter().enumerate() {
        let me = c.control(i).process();
        // What `leave()` does: hand off cache copies, then the control seat, then go.
        c.cache(i).drain(Duration::from_secs(120)).await.unwrap();
        assert!(
            c.cache(i)
                .table()
                .table
                .iter()
                .all(|p| p.slot(&me).is_none()),
            "node {i} still holds copies"
        );
        if let Some(w) = writers[i].take() {
            w.abort();
        }
        c.control(i)
            .leave(false, Duration::from_secs(60))
            .await
            .unwrap();
        c.membership(i).leave().await.unwrap();
        c.kill(i);
        c.restart(i).await;
        wait_balanced(&c, 2).await;
        writers[i] = Some(spawn_writer(&c, i, &logs, round + 1));
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    for w in writers.iter_mut().filter_map(Option::take) {
        w.abort();
    }
    for (info, lineage) in c.cache(0).table().table.iter().zip(&lineages) {
        assert_eq!(info.lineage, *lineage, "a partition started over: {info:?}");
    }
    let checked = verify_acked(&c, 0, &logs).await;
    assert!(checked >= 40, "only {checked} keys checked");
}

/// One cache call in a linearizability history.
#[derive(Clone, Debug)]
struct Call {
    key: usize,
    inv: tokio::time::Instant,
    /// `None` if it never returned, or timed out.
    resp: Option<tokio::time::Instant>,
    kind: Kind,
}

#[derive(Clone, Debug)]
enum Kind {
    /// A put of a unique value; its version if acknowledged.
    Write {
        value: u64,
        version: Option<quorumfs_cache::CacheVersion>,
    },
    /// A primary read and what it saw.
    Read {
        seen: Option<(u64, quorumfs_cache::CacheVersion)>,
    },
}

const ABSENT: quorumfs_cache::CacheVersion = quorumfs_cache::CacheVersion { epoch: 0, seq: 0 };

/// Check that each key's history is linearizable in version order: every value has one
/// version, a read sees only a write that had started, and whenever one call finished
/// before another started, the later one's version is no lower (higher for a write).
fn check_linearizable(calls: &[Call]) -> usize {
    use std::collections::HashMap;
    let keys: BTreeSet<usize> = calls.iter().map(|c| c.key).collect();
    let mut reads_checked = 0;
    for key in keys {
        let ops: Vec<&Call> = calls.iter().filter(|c| c.key == key).collect();
        let mut version_of: HashMap<u64, quorumfs_cache::CacheVersion> = HashMap::new();
        let mut value_at: HashMap<quorumfs_cache::CacheVersion, u64> = HashMap::new();
        let mut started: HashMap<u64, tokio::time::Instant> = HashMap::new();
        let mut note = |value: u64, version| {
            let v = *version_of.entry(value).or_insert(version);
            assert_eq!(v, version, "key {key}: value {value} has two versions");
            let w = *value_at.entry(version).or_insert(value);
            assert_eq!(w, value, "key {key}: version {version:?} has two values");
        };
        for c in &ops {
            match c.kind {
                Kind::Write { value, version } => {
                    started.insert(value, c.inv);
                    if let Some(v) = version {
                        note(value, v);
                    }
                }
                Kind::Read {
                    seen: Some((value, v)),
                } => note(value, v),
                Kind::Read { seen: None } => {}
            }
        }
        // (start, end, version, is a write) for every call whose version is known.
        let mut points = Vec::new();
        for c in &ops {
            match c.kind {
                Kind::Write { value, .. } => {
                    if let Some(v) = version_of.get(&value) {
                        points.push((c.inv, c.resp, *v, true));
                    }
                }
                Kind::Read { seen } => {
                    let Some(resp) = c.resp else { continue };
                    if let Some((value, _)) = seen {
                        let began = started.get(&value).expect("a read saw an unwritten value");
                        assert!(
                            *began < resp,
                            "key {key}: read {value} before it was written"
                        );
                    }
                    let v = seen.map_or(ABSENT, |(_, v)| v);
                    points.push((c.inv, Some(resp), v, false));
                    reads_checked += 1;
                }
            }
        }
        for a in &points {
            let Some(a_end) = a.1 else { continue };
            for b in &points {
                if a_end < b.0 {
                    let ok = if b.3 { a.2 < b.2 } else { a.2 <= b.2 };
                    assert!(
                        ok,
                        "key {key}: {:?} (ended {:?}) then {:?} (started {:?})",
                        a.2, a_end, b.2, b.0
                    );
                }
            }
        }
    }
    reads_checked
}

#[tokio::test(start_paused = true)]
async fn primary_reads_are_linearizable_under_faults() {
    let mut c = cluster(5, 49).await;
    c.cache(0).create("web", spec(1 << 20, 2)).await.unwrap();
    settled(&c, 2).await;
    let calls: std::sync::Arc<std::sync::Mutex<Vec<Call>>> = Default::default();
    let mut clients = Vec::new();
    // Clients on nodes 0, 1 and 2; faults on 2, 3 and 4. Node 2's clients see it come back
    // from a pause with a stale table.
    for task in 0..9u64 {
        let node = c.cache((task % 3) as usize).clone();
        let calls = calls.clone();
        clients.push(tokio::spawn(async move {
            let cache = node.open("web").await.unwrap();
            let mut rng = task.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            for n in 0u64..100_000 {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let key = (rng % 4) as usize;
                let name = format!("lin/{key}");
                let inv = tokio::time::Instant::now();
                let is_write = rng % 10 < 4;
                let value = task * 1_000_000 + n;
                // In the history from the start, as unfinished: the client may be stopped
                // mid-call, and a read may still have seen its write.
                let slot = {
                    let mut calls = calls.lock().unwrap();
                    calls.push(Call {
                        key,
                        inv,
                        resp: None,
                        kind: if is_write {
                            Kind::Write {
                                value,
                                version: None,
                            }
                        } else {
                            Kind::Read { seen: None }
                        },
                    });
                    calls.len() - 1
                };
                let (resp, kind) = if is_write {
                    match cache.put(name.as_bytes(), value.to_string()).await {
                        Ok(v) => (
                            Some(tokio::time::Instant::now()),
                            Kind::Write {
                                value,
                                version: Some(v),
                            },
                        ),
                        Err(e) => {
                            assert_eq!(e, CacheError::Timeout);
                            (
                                None,
                                Kind::Write {
                                    value,
                                    version: None,
                                },
                            )
                        }
                    }
                } else {
                    match cache
                        .get_with(name.as_bytes(), quorumfs_cache::CacheRead::Primary)
                        .await
                    {
                        Ok(found) => {
                            let seen = found.map(|e| {
                                let v: u64 =
                                    std::str::from_utf8(&e.value).unwrap().parse().unwrap();
                                (v, e.version)
                            });
                            (Some(tokio::time::Instant::now()), Kind::Read { seen })
                        }
                        Err(e) => {
                            assert_eq!(e, CacheError::Timeout);
                            (None, Kind::Read { seen: None })
                        }
                    }
                };
                {
                    let mut calls = calls.lock().unwrap();
                    calls[slot].resp = resp;
                    calls[slot].kind = kind;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        }));
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    // A paused primary past its node lease, then resumed.
    c.pause(2);
    tokio::time::sleep(Duration::from_secs(6)).await;
    c.resume(2);
    tokio::time::sleep(Duration::from_secs(2)).await;
    // A crash, and a restart that moves partitions back.
    c.kill(3);
    tokio::time::sleep(Duration::from_secs(6)).await;
    c.restart(3).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    // A node cut off from everyone.
    let others: Vec<usize> = (0..5).filter(|&i| i != 4).collect();
    c.partition(&[4], &others);
    tokio::time::sleep(Duration::from_secs(6)).await;
    c.heal();
    tokio::time::sleep(Duration::from_secs(6)).await;
    for client in &clients {
        client.abort();
    }
    let calls = calls.lock().unwrap().clone();
    let reads = check_linearizable(&calls);
    assert!(reads >= 500, "only {reads} reads checked");
}

#[tokio::test(start_paused = true)]
async fn near_reads_stay_within_max_staleness_and_see_own_writes() {
    use quorumfs_cache::{NEAR_SERVICE, NearSpec};
    let metrics = Metrics::capture();
    let c = cluster(3, 50).await;
    let staleness = Duration::from_millis(500);
    let near_spec = CacheSpec {
        near: Some(NearSpec {
            max_bytes: 1 << 20,
            max_staleness_ms: 500,
        }),
        ..spec(1 << 20, 2)
    };
    let reader = c.cache(0).create("web", near_spec).await.unwrap();
    settled(&c, 2).await;
    let writer = c.cache(1).open("web").await.unwrap();
    // A key whose primary is on neither node, so invalidations cross the network.
    let far = c.control(2).process();
    let table = c.cache(0).table();
    let key = (0..)
        .map(|i| format!("key-{i}"))
        .find(|k| table.table[reader.partition(k.as_bytes()) as usize].primary() == Some(far))
        .unwrap();
    let key = key.as_bytes();

    // Invalidations reach the near cache long before its entries go stale.
    writer.put(key, "1").await.unwrap();
    assert_eq!(reader.get(key).await.unwrap().unwrap().value.as_ref(), b"1");
    let v2 = writer.put(key, "2").await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(reader.get(key).await.unwrap().unwrap().version, v2);

    // Without invalidations near reads lag, but never by more than max_staleness.
    c.net.mute_service(NEAR_SERVICE, true);
    let acks: std::sync::Arc<
        std::sync::Mutex<Vec<(tokio::time::Instant, quorumfs_cache::CacheVersion)>>,
    > = Default::default();
    let background = {
        let writer = writer.clone();
        let acks = acks.clone();
        let key = key.to_vec();
        tokio::spawn(async move {
            for n in 0u64..10_000 {
                let v = writer.put(&key, n.to_string()).await.unwrap();
                acks.lock().unwrap().push((tokio::time::Instant::now(), v));
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
    };
    let end = tokio::time::Instant::now() + Duration::from_secs(8);
    let (mut stale, mut reads) = (0, 0);
    while tokio::time::Instant::now() < end {
        let t = tokio::time::Instant::now();
        let got = reader.get(key).await.unwrap().unwrap();
        let acks = acks.lock().unwrap().clone();
        if let Some((_, old)) = acks.iter().rfind(|(at, _)| *at + staleness <= t) {
            assert!(
                got.version >= *old,
                "read {:?} at {t:?}, older than {old:?} acknowledged max_staleness before",
                got.version
            );
        }
        if acks.iter().any(|(at, v)| *at < t && *v > got.version) {
            stale += 1;
        }
        reads += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        stale > reads / 4,
        "{stale} of {reads} reads were served stale"
    );

    background.abort();
    // Its own writes, a node reads at once, invalidations or not.
    let mine = reader.put(key, "mine").await.unwrap();
    let got = reader.get(key).await.unwrap().unwrap();
    assert_eq!((got.value.as_ref(), got.version), (&b"mine"[..], mine));
    assert!(reader.delete(key).await.unwrap());
    assert_eq!(reader.get(key).await.unwrap(), None);
    c.net.mute_service(NEAR_SERVICE, false);
    // Near reads mostly hit; a miss reads the primary, which found the key or not.
    let near = |result| metrics.counter("quorumfs_near_cache_reads_total", &[("result", result)]);
    let (near_hits, near_misses) = (near("hit"), near("miss"));
    assert!(
        near_hits > 0 && near_misses > 0,
        "{near_hits} hits, {near_misses} misses"
    );
    let primary = |result| metrics.counter("quorumfs_cache_reads_total", &[("result", result)]);
    assert!(primary("hit") > 0 && primary("miss") > 0);
    assert!(primary("hit") + primary("miss") >= near_misses);
}
