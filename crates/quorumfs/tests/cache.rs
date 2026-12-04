//! Real-network tests of the cache API: two nodes on localhost over UDP and QUIC.
#![cfg(feature = "cache")]

use std::time::Duration;

use quorumfs::{
    CacheConfig, CacheRead, Cluster, ClusterBuilder, Discovery, Error, Extension, LeaveOptions,
    NearCache,
};
use quorumfs_testkit::TestCa;

const KEY: &[u8] = b"test-gossip-key-of-32-bytes.....";

fn builder(ca: &TestCa) -> ClusterBuilder {
    Cluster::builder()
        .cluster_id("facade-cache-test")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .with(Extension::Cache)
        .cache_memory(64 << 20)
        .cache_partitions(16)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_nodes_share_a_replicated_cache() {
    let ca = TestCa::new();
    let a = builder(&ca).tag("zone", "a").bootstrap().await.unwrap();
    let b = builder(&ca)
        .tag("zone", "b")
        .discovery(Discovery::Static(vec![a.local_node().addr]))
        .join()
        .await
        .unwrap();

    let config = CacheConfig::new(1 << 20).replicas(2);
    let on_a = tokio::time::timeout(Duration::from_secs(30), a.cache("sessions", config.clone()))
        .await
        .expect("created in time")
        .unwrap();
    let on_b = b.cache("sessions", config.clone()).await.unwrap();
    assert_eq!(on_b.name(), "sessions");
    let other = b.cache("sessions", config.clone().replicas(1)).await;
    assert!(matches!(other, Err(Error::ConfigMismatch)), "{other:?}");

    // Writes from either node, reads from the other, in both read modes.
    let v1 = on_a.put("user/1", "alice").await.unwrap();
    let got = on_b.get("user/1").await.unwrap().expect("present");
    assert_eq!((&got.value[..], got.version), (&b"alice"[..], v1));
    let near = on_b.get_with("user/1", CacheRead::Nearest).await.unwrap();
    assert_eq!(near.map(|e| e.version), Some(v1));

    let v2 = on_b.put_if("user/1", Some(v1), "bob").await.unwrap();
    assert!(v2 > v1);
    let stale = on_a.put_if("user/1", Some(v1), "carol").await;
    assert!(
        matches!(stale, Err(Error::VersionMismatch { current: Some(v) }) if v == v2),
        "{stale:?}"
    );
    assert!(on_a.put_if("user/2", None, "dave").await.is_ok());

    on_a.put_with_ttl("token", "x", Duration::from_millis(300))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(on_b.get("token").await.unwrap(), None);

    assert!(on_b.delete("user/1").await.unwrap());
    assert!(!on_a.delete("user/1").await.unwrap());
    assert!(matches!(on_a.put("", "x").await, Err(Error::InvalidKey)));
    let big = vec![0u8; 2 << 20];
    assert!(matches!(on_a.put("big", big).await, Err(Error::TooLarge)));

    // Two nodes can't hold three copies, nor 64 MiB nodes a 1 GiB cache twice.
    let three = a
        .cache("three", CacheConfig::new(1 << 20).replicas(3))
        .await;
    assert!(matches!(three, Err(Error::NotEnoughReplicas)), "{three:?}");
    let huge = a.cache("huge", CacheConfig::new(1 << 30)).await;
    assert!(matches!(huge, Err(Error::NotEnoughCapacity)), "{huge:?}");

    b.delete_cache("sessions").await.unwrap();
    assert!(matches!(
        a.open_cache("sessions").await,
        Err(Error::NotFound)
    ));
    assert!(matches!(on_a.get("user/2").await, Err(Error::NotFound)));

    // A near cache: repeat reads are local, and a node reads its own writes at once.
    let near = CacheConfig::new(1 << 20)
        .near_cache(NearCache::new(1 << 20).max_staleness(Duration::from_millis(500)));
    let near_a = a.cache("near", near.clone()).await.unwrap();
    let near_b = b.cache("near", near).await.unwrap();
    let v = near_a.put("k", "1").await.unwrap();
    for _ in 0..3 {
        assert_eq!(near_b.get("k").await.unwrap().map(|e| e.version), Some(v));
    }
    let mine = near_b.put("k", "2").await.unwrap();
    let got = near_b.get("k").await.unwrap().unwrap();
    assert_eq!((&got.value[..], got.version), (&b"2"[..], mine));
    // Invalidated on a soon after, and never older than max_staleness in any case.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        near_a.get("k").await.unwrap().map(|e| e.version),
        Some(mine)
    );

    b.leave_with(LeaveOptions { shrink: true }).await.unwrap();
    a.leave_with(LeaveOptions { shrink: true }).await.unwrap();
}

#[tokio::test]
async fn the_cache_needs_its_profile_and_memory() {
    let ca = TestCa::new();
    let core = Cluster::builder()
        .cluster_id("core-only")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0");
    let node = core.bootstrap().await.unwrap();
    let refused = node.cache("c", CacheConfig::new(1024)).await;
    assert!(matches!(refused, Err(Error::NotEnabled)), "{refused:?}");

    let no_memory = Cluster::builder()
        .cluster_id("no-memory")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .with(Extension::Cache)
        .bootstrap()
        .await;
    match no_memory {
        Err(Error::Config(msg)) => assert!(msg.contains("cache_memory"), "{msg}"),
        other => panic!("expected a config error, got {other:?}"),
    }
}
