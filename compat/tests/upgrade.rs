//! A rolling upgrade from the last release on crates.io (`quorumfs-previous`) to this tree,
//! over real QUIC on localhost.
//!
//! Three nodes of the release form a cluster with a KV namespace, a cache and a named
//! lease. One at a time, a node of this tree joins and a release node leaves, until only
//! this tree's nodes are left. After every step: everything written is still there, the
//! cluster is fully replicated, and the lease never has two holders; its tokens rise.

use std::future::Future;
use std::time::Duration;

use quorumfs::{CacheConfig, ClusterCa, Discovery};
use quorumfs_previous as previous;

const KEY: &[u8] = b"test-gossip-key-of-32-bytes.....";
const LEASE: &str = "job";

/// A node builder of either version: their builders have the same methods.
macro_rules! builder {
    ($version:ident, $tls:expr, $zone:expr) => {
        $version::Cluster::builder()
            .cluster_id("compat-upgrade-test")
            .gossip_key(KEY)
            .tls($tls)
            .gossip_bind("127.0.0.1:0")
            .data_bind("127.0.0.1:0")
            .tag("zone", $zone)
            .with($version::Extension::Kv)
            .with($version::Extension::Cache)
            .store_memory(256 << 20)
            .cache_memory(64 << 20)
    };
}

/// Poll `check` every 100 ms until it holds, for up to `secs` seconds.
async fn until<F: Future<Output = bool>>(what: &str, secs: u64, mut check: impl FnMut() -> F) {
    for _ in 0..secs * 10 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("not in time: {what}");
}

/// `f`, failing the test if it takes longer than `secs` seconds.
async fn within<T>(what: &str, secs: u64, f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(secs), f)
        .await
        .unwrap_or_else(|_| panic!("not in time: {what}"))
}

/// Whole: every namespace and partition has all its copies, as `health` sees it.
async fn whole(node: &quorumfs::Cluster) -> bool {
    let h = node.health().await;
    h.node_lease
        && h.under_replicated_namespaces.is_empty()
        && h.under_replicated_partitions.is_empty()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_upgrades_from_the_last_release_one_node_at_a_time() {
    let ca = ClusterCa::new().unwrap();
    let previous_tls = || {
        let node = ca.issue().unwrap();
        previous::TlsConfig::from_pem(&node.cert_pem, &node.key_pem, &node.ca_pem).unwrap()
    };

    // Three release nodes.
    let first = within(
        "bootstrap",
        30,
        builder!(previous, previous_tls(), "a").bootstrap(),
    )
    .await
    .unwrap();
    let mut old = vec![first];
    for zone in ["b", "c"] {
        let seeds = previous::Discovery::Static(vec![old[0].local_node().addr]);
        let node = within(
            "join",
            30,
            builder!(previous, previous_tls(), zone)
                .discovery(seeds)
                .join(),
        )
        .await
        .unwrap();
        old.push(node);
    }
    let proto = old[0].active_proto();

    // Data written by the release: a KV namespace on every node, a cache, a lease.
    let config = previous::KvConfig::new(4 << 20)
        .replicas(3)
        .replace_after(Duration::from_secs(1));
    let kv = within("kv", 30, old[0].kv("config", config)).await.unwrap();
    kv.put("k0", "v0").await.unwrap();
    let cache = within(
        "cache",
        30,
        old[0].cache("sessions", previous::CacheConfig::new(1 << 20).replicas(2)),
    )
    .await
    .unwrap();
    cache.put("s0", "1").await.unwrap();
    let lease = within("lead", 30, old[1].lead(LEASE)).await.unwrap();
    let mut token = lease.fencing_token().get();
    drop(kv);
    drop(cache);

    // Swap each release node for one of this tree.
    let mut new: Vec<quorumfs::Cluster> = Vec::new();
    let mut lease = Some(lease);
    for step in 1..=3 {
        let seeds: Vec<_> = old
            .iter()
            .map(|n| n.local_node().addr)
            .chain(new.iter().map(|n| n.local_node().addr))
            .collect();
        let zone = ["d", "e", "f"][step - 1];
        let node = within(
            "join a node of this tree",
            60,
            builder!(quorumfs, ca.node_tls().unwrap(), zone)
                .discovery(Discovery::Static(seeds))
                .join(),
        )
        .await
        .unwrap();
        until("the new node is whole", 60, || whole(&node)).await;
        new.push(node);

        // While a release node holds the lease, this tree's node can't take it.
        if lease.is_some() {
            let taken = tokio::time::timeout(Duration::from_secs(3), new[0].lead(LEASE)).await;
            assert!(taken.is_err(), "step {step}: two holders of {LEASE}");
        }

        // The oldest release node leaves; the lease's holder is the second.
        let leaving = old.remove(0);
        if step == 2 {
            let held = lease.take().unwrap();
            assert!(held.is_held());
            held.release().await.unwrap();
        }
        within("leave", 60, leaving.leave()).await.unwrap();
        drop(leaving);
        let newest = new.last().unwrap();
        until("whole after a release node left", 90, || whole(newest)).await;

        // Everything written so far is there, read and written through this tree.
        let kv = within("open kv", 30, newest.open_kv("config"))
            .await
            .unwrap();
        for i in 0..step {
            let entry = kv.get(format!("k{i}")).await.unwrap().expect("written");
            assert_eq!(entry.value, format!("v{i}").as_str(), "step {step}: k{i}");
        }
        kv.put(format!("k{step}"), format!("v{step}"))
            .await
            .unwrap();

        // After the holder released it, this tree's node takes the lease with a higher token.
        if step == 2 {
            let taken = within("lead after release", 30, new[0].lead(LEASE))
                .await
                .unwrap();
            assert!(taken.fencing_token().get() > token, "token went back");
            token = taken.fencing_token().get();
            taken.release().await.unwrap();
        }
    }

    // Only this tree's nodes are left: the data, the cache and the lease all work, and the
    // protocol version didn't go back.
    assert!(old.is_empty());
    let node = &new[0];
    let kv = node.open_kv("config").await.unwrap();
    for i in 0..=3 {
        let entry = kv.get(format!("k{i}")).await.unwrap().expect("written");
        assert_eq!(entry.value, format!("v{i}").as_str(), "k{i}");
    }
    let cache = within(
        "cache",
        30,
        node.cache("sessions", CacheConfig::new(1 << 20).replicas(2)),
    )
    .await
    .unwrap();
    cache.put("s1", "2").await.unwrap();
    assert!(cache.get("s1").await.unwrap().is_some());
    let lease = within("lead at the end", 30, node.lead(LEASE))
        .await
        .unwrap();
    assert!(lease.fencing_token().get() > token);
    assert!(node.active_proto() >= proto);
    lease.release().await.unwrap();
}
