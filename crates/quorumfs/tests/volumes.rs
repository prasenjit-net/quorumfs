//! Real-network tests of the file API: three nodes on localhost over UDP and QUIC.
#![cfg(feature = "volumes")]

use std::time::Duration;

use bytes::Buf;
use quorumfs::{Cluster, ClusterBuilder, Discovery, Error, Extension, FsEvent, VolumeConfig};
use quorumfs_testkit::TestCa;

const KEY: &[u8] = b"test-gossip-key-of-32-bytes.....";

fn builder(ca: &TestCa, zone: &str) -> ClusterBuilder {
    Cluster::builder()
        .cluster_id("facade-volume-test")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .tag("zone", zone)
        .with(Extension::Volumes)
        .store_memory(256 << 20)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_nodes_share_a_volume() {
    let ca = TestCa::new();
    let a = builder(&ca, "a").bootstrap().await.unwrap();
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let b = builder(&ca, "b")
        .discovery(seeds.clone())
        .join()
        .await
        .unwrap();
    let c = builder(&ca, "c").discovery(seeds).join().await.unwrap();

    let config = VolumeConfig::new(32 << 20);
    let on_a = tokio::time::timeout(
        Duration::from_secs(30),
        a.volume("sessions", config.clone()),
    )
    .await
    .expect("created in time")
    .unwrap();
    let on_b = b.volume("sessions", config.clone()).await.unwrap();
    let on_c = c.open_volume("sessions").await.unwrap();
    assert_eq!(on_c.name(), "sessions");
    let other = b.volume("sessions", config.clone().replicas(1)).await;
    assert!(matches!(other, Err(Error::ConfigMismatch)), "{other:?}");

    let mut watch = on_c.watch("users/").await.unwrap();

    // Writes from any node; linearizable reads from the others.
    let v1 = on_a.write("users/42.json", "{}").await.unwrap();
    let file = on_b.read("users/42.json").await.unwrap().expect("present");
    assert_eq!((file.to_bytes(), file.version()), ("{}".into(), v1));
    let taken = on_c.write_if("users/42.json", None, "x").await;
    assert!(
        matches!(taken, Err(Error::NamespaceVersionMismatch { current: Some(v) }) if v == v1),
        "{taken:?}"
    );
    let v2 = on_c
        .write_if("users/42.json", Some(v1), "{\"n\":1}")
        .await
        .unwrap();
    on_b.append("log/today", "a;").await.unwrap();
    on_c.append("log/today", "b;").await.unwrap();
    let mut log = on_a.read("log/today").await.unwrap().unwrap();
    let mut text = vec![0u8; log.remaining()];
    log.copy_to_slice(&mut text);
    assert_eq!(text, b"a;b;");
    on_a.rename("users/42.json", "users/43.json").await.unwrap();
    assert_eq!(on_b.list("").await.unwrap(), ["log/today", "users/43.json"]);
    assert!(matches!(
        on_b.rename("users/42.json", "users/44.json").await,
        Err(Error::NotFound)
    ));
    assert!(on_c.delete("users/43.json").await.unwrap() > v2);

    // Fenced writes: the newer holder's token wins.
    let first = a.lead("writer").await.unwrap();
    on_a.write_fenced(&first, "users/owner", "a").await.unwrap();
    let second = a.lead("writer").await.unwrap();
    on_b.write_fenced(&second, "users/owner", "b")
        .await
        .unwrap();
    let stale = on_a.write_fenced(&first, "users/owner", "late").await;
    assert!(matches!(stale, Err(Error::Fenced)), "{stale:?}");

    // Invalid paths.
    for bad in ["/abs", "a//b", "../x", "dir/"] {
        let r = on_a.write(bad, "x").await;
        assert!(matches!(r, Err(Error::InvalidPath)), "{bad:?}: {r:?}");
    }

    // The watch saw the changes under users/, in order.
    let mut seen = Vec::new();
    while seen.len() < 7 {
        let e = tokio::time::timeout(Duration::from_secs(10), watch.next())
            .await
            .expect("an event in time")
            .expect("the watch runs")
            .unwrap();
        seen.push(e);
    }
    let kinds: Vec<(String, bool)> = seen
        .iter()
        .map(|e| match e {
            FsEvent::Written { path, .. } => (path.clone(), true),
            FsEvent::Deleted { path, .. } => (path.clone(), false),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(
        kinds,
        [
            ("users/42.json".to_owned(), true),
            ("users/42.json".to_owned(), true),
            ("users/42.json".to_owned(), false),
            ("users/43.json".to_owned(), true),
            ("users/43.json".to_owned(), false),
            ("users/owner".to_owned(), true),
            ("users/owner".to_owned(), true),
        ]
    );

    a.delete_namespace("sessions").await.unwrap();
    assert!(matches!(
        c.open_volume("sessions").await,
        Err(Error::NotFound)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn volume_calls_need_the_extension() {
    let ca = TestCa::new();
    let plain = Cluster::builder()
        .cluster_id("facade-volume-plain")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .bootstrap()
        .await
        .unwrap();
    let vol = plain.volume("x", VolumeConfig::new(1 << 20)).await;
    assert!(matches!(vol, Err(Error::NotEnabled)), "{vol:?}");
    let missing = Cluster::builder()
        .cluster_id("facade-volume-missing")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .with(Extension::Volumes)
        .bootstrap()
        .await;
    assert!(matches!(missing, Err(Error::Config(_))), "{missing:?}");
}
