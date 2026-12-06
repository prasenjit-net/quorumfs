//! Real-network test of the metrics and `health()`'s under-replication report: a node of a
//! KV and cache cluster dies, a new one takes its place.
#![cfg(all(feature = "kv", feature = "cache"))]

use std::time::Duration;

use quorumfs::{CacheConfig, Cluster, ClusterBuilder, Discovery, Extension, KvConfig};
use quorumfs_testkit::{Metrics, TestCa};

const KEY: &[u8] = b"test-gossip-key-of-32-bytes.....";
const STORE: u64 = 256 << 20;
const CACHE: u64 = 64 << 20;

fn builder(ca: &TestCa, zone: &str) -> ClusterBuilder {
    Cluster::builder()
        .cluster_id("facade-metrics-test")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .tag("zone", zone)
        .with(Extension::Kv)
        .with(Extension::Cache)
        .store_memory(STORE)
        .cache_memory(CACHE)
        .cache_partitions(16)
}

/// Poll `cluster.health()` until `done` holds, for up to `secs` seconds.
async fn until_health(cluster: &Cluster, secs: u64, done: impl Fn(&quorumfs::Health) -> bool) {
    for _ in 0..secs * 10 {
        if done(&cluster.health().await) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("not in time: {:?}", cluster.health().await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_node_is_reported_under_replicated_until_repaired() {
    let metrics = Metrics::global();
    let ca = TestCa::new();
    let a = builder(&ca, "a").bootstrap().await.unwrap();
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let mut nodes = vec![a];
    for zone in ["b", "c", "d"] {
        let node = builder(&ca, zone)
            .discovery(seeds.clone())
            .join()
            .await
            .unwrap();
        nodes.push(node);
    }

    // A replica on every node, and a cache with a backup per partition.
    let config = KvConfig::new(4 << 20)
        .replicas(4)
        .replace_after(Duration::from_secs(1));
    let kv = tokio::time::timeout(Duration::from_secs(30), nodes[0].kv("config", config))
        .await
        .expect("created in time")
        .unwrap();
    kv.put("k", "v").await.unwrap();
    let cache = nodes[0]
        .cache("sessions", CacheConfig::new(1 << 20).replicas(2))
        .await
        .unwrap();
    cache.put("s", "1").await.unwrap();
    assert!(cache.get("s").await.unwrap().is_some());
    assert!(cache.get("absent").await.unwrap().is_none());
    until_health(&nodes[0], 60, |h| {
        h.under_replicated_namespaces.is_empty() && h.under_replicated_partitions.is_empty()
    })
    .await;

    // Memory, sampled every second on every node.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let memory = |pool, kind| {
        metrics
            .gauge_max("quorumfs_memory_bytes", &[("pool", pool), ("kind", kind)])
            .unwrap_or_default()
    };
    // Whole numbers of bytes, so the gauges hold them exactly.
    assert!((memory("store", "budget") - STORE as f64).abs() < 0.5);
    assert!((memory("cache", "budget") - CACHE as f64).abs() < 0.5);
    assert!(memory("store", "reserved") >= (4 << 20) as f64);
    assert!(memory("store", "used") > 0.0);
    assert!(memory("cache", "reserved") > 0.0);

    // A node that doesn't lead the control group dies without leaving.
    let leader = nodes
        .iter()
        .position(Cluster::is_control_leader)
        .expect("a control leader");
    let victim = (0..nodes.len()).find(|&i| i != leader).unwrap();
    drop(nodes.remove(victim));
    let leader = &nodes[if victim < leader { leader - 1 } else { leader }];
    until_health(leader, 60, |h| {
        h.under_replicated_namespaces == ["config"] && !h.under_replicated_partitions.is_empty()
    })
    .await;
    // Let the leader's observer sample the shortfall before the repair can start: a
    // repair that begins and ends between two samples isn't timed.
    tokio::time::sleep(Duration::from_secs(3)).await;

    // A new node takes the lost replica and copies.
    let _e = builder(&ca, "e").discovery(seeds).join().await.unwrap();
    until_health(leader, 90, |h| {
        h.under_replicated_namespaces.is_empty() && h.under_replicated_partitions.is_empty()
    })
    .await;
    assert_eq!(kv.get("k").await.unwrap().unwrap().value, "v");

    // The leader timed both repairs, at its next sample. (Its under-replication gauges
    // can't be checked here: every node of this test shares one process, so the other
    // nodes' zeros overwrite them. The observer's unit test covers them.)
    let repairs = |kind| metrics.histogram("quorumfs_repair_duration_seconds", &[("kind", kind)]);
    for _ in 0..100 {
        if ["namespace", "partition"]
            .iter()
            .all(|k| !repairs(k).is_empty())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for kind in ["namespace", "partition"] {
        let repairs = repairs(kind);
        assert!(
            !repairs.is_empty() && repairs.iter().all(|s| *s > 0.0),
            "{kind}: {repairs:?}"
        );
    }
    assert!(metrics.counter("quorumfs_cache_failovers_total", &[]) >= 1);
    assert!(metrics.counter("quorumfs_raft_elections_total", &[("group", "control")]) >= 1);
    assert!(
        metrics.counter(
            "quorumfs_lease_renewals_total",
            &[("lease", "node"), ("result", "ok")]
        ) > 0
    );
    let reads = |result| metrics.counter("quorumfs_cache_reads_total", &[("result", result)]);
    assert!(reads("hit") >= 1 && reads("miss") >= 1);
}
