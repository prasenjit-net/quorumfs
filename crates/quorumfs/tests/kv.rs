//! Real-network tests of the KV API: three nodes on localhost over UDP and QUIC.
#![cfg(feature = "kv")]

use std::time::Duration;

use quorumfs::{
    Cluster, ClusterBuilder, Compare, DirSink, Discovery, Error, Extension, KvConfig, KvEvent,
    LeaveOptions, Op, OpResult, ReadMode, Version,
};
use quorumfs_testkit::TestCa;

const KEY: &[u8] = b"test-gossip-key-of-32-bytes.....";

fn builder(ca: &TestCa, zone: &str) -> ClusterBuilder {
    Cluster::builder()
        .cluster_id("facade-kv-test")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .tag("zone", zone)
        .with(Extension::Kv)
        .store_memory(256 << 20)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_nodes_share_a_replicated_namespace() {
    let ca = TestCa::new();
    let a = builder(&ca, "a").bootstrap().await.unwrap();
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let b = builder(&ca, "b")
        .discovery(seeds.clone())
        .join()
        .await
        .unwrap();
    let c = builder(&ca, "c").discovery(seeds).join().await.unwrap();

    let config = KvConfig::new(4 << 20);
    let on_a = tokio::time::timeout(Duration::from_secs(30), a.kv("config", config.clone()))
        .await
        .expect("created in time")
        .unwrap();
    let on_b = b.kv("config", config.clone()).await.unwrap();
    let on_c = c.open_kv("config").await.unwrap();
    assert_eq!(on_c.name(), "config");
    let other = b.kv("config", config.clone().replicas(1)).await;
    assert!(matches!(other, Err(Error::ConfigMismatch)), "{other:?}");

    // Writes from any node; linearizable reads from the others.
    let v1 = on_a.put("feature/dark-mode", "on").await.unwrap();
    let got = on_b
        .get("feature/dark-mode")
        .await
        .unwrap()
        .expect("present");
    assert_eq!((&got.value[..], got.version), (&b"on"[..], v1));
    let v2 = on_c.put("feature/beta", "off").await.unwrap();
    assert!(v2 > v1);
    on_b.append("log", "a;").await.unwrap();
    on_c.append("log", "b;").await.unwrap();
    assert_eq!(on_a.get("log").await.unwrap().unwrap().value, "a;b;");
    let local = on_c
        .get_with("feature/beta", ReadMode::Local)
        .await
        .unwrap();
    assert!(local.is_none() || local.unwrap().version == v2);

    let page = on_a.scan("feature/", None, 1).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    let next = on_a
        .scan("feature/", page.cursor.as_deref(), 10)
        .await
        .unwrap();
    let keys: Vec<_> = page
        .entries
        .iter()
        .chain(&next.entries)
        .map(|(k, _)| k.clone())
        .collect();
    assert_eq!(keys, ["feature/beta", "feature/dark-mode"]);
    assert!(next.cursor.is_none());

    assert!(on_b.delete("feature/beta").await.unwrap() > Version::ABSENT);
    assert_eq!(on_a.delete("feature/beta").await.unwrap(), Version::ABSENT);
    assert!(matches!(on_a.put("", "x").await, Err(Error::InvalidKey)));
    let big = vec![0u8; 2 << 20];
    assert!(matches!(on_a.put("big", big).await, Err(Error::TooLarge)));

    // Three nodes can't hold five replicas, nor 256 MiB nodes a 1 GiB namespace.
    let five = a.kv("five", KvConfig::new(1 << 20).replicas(5)).await;
    assert!(matches!(five, Err(Error::NotEnoughReplicas)), "{five:?}");
    let huge = a.kv("huge", KvConfig::new(1 << 30)).await;
    assert!(matches!(huge, Err(Error::NotEnoughReplicas)), "{huge:?}");

    a.delete_namespace("config").await.unwrap();
    assert!(matches!(c.open_kv("config").await, Err(Error::NotFound)));
    // Handles fail once the replicas have stopped.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match on_b.get("log").await {
            Err(Error::NotFound) => break,
            other => assert!(
                tokio::time::Instant::now() < deadline,
                "still served after delete: {other:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conditional_writes_transactions_fences_and_watches() {
    let ca = TestCa::new();
    let a = builder(&ca, "a").bootstrap().await.unwrap();
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let b = builder(&ca, "b")
        .discovery(seeds.clone())
        .join()
        .await
        .unwrap();
    let c = builder(&ca, "c").discovery(seeds).join().await.unwrap();
    let config = KvConfig::new(4 << 20);
    let on_a = tokio::time::timeout(Duration::from_secs(30), a.kv("jobs", config.clone()))
        .await
        .expect("created in time")
        .unwrap();
    let on_b = b.kv("jobs", config.clone()).await.unwrap();
    let on_c = c.open_kv("jobs").await.unwrap();

    // A watch from one node sees writes from the others, in order.
    let mut watch = on_c.watch("jobs/").await.unwrap();

    // Compare-and-set.
    let v1 = on_a.put_if("jobs/lock", None, "a").await.unwrap();
    let taken = on_b.put_if("jobs/lock", None, "b").await;
    assert!(
        matches!(taken, Err(Error::NamespaceVersionMismatch { current: Some(v) }) if v == v1),
        "{taken:?}"
    );
    let v2 = on_b.put_if("jobs/lock", Some(v1), "b").await.unwrap();
    let v3 = on_a.delete_if("jobs/lock", v2).await.unwrap();

    // A transaction.
    let r = on_b
        .txn()
        .when(Compare::missing("jobs/lock"))
        .then(Op::put("jobs/a", "1"))
        .then(Op::put("jobs/b", "2"))
        .otherwise(Op::get("jobs/lock"))
        .commit()
        .await
        .unwrap();
    assert!(r.succeeded);
    assert_eq!(r.responses.len(), 2);
    assert!(matches!(r.responses[0], OpResult::Written(v) if v.0 == r.revision));

    // Fenced writes: the lease's holder writes; a stale token is refused.
    let lease = a.lead("scheduler").await.unwrap();
    let vf = on_a.put_fenced(&lease, "jobs/current", "x").await.unwrap();
    lease.release().await.unwrap();
    let newer = b.lead("scheduler").await.unwrap();
    on_b.put_fenced(&newer, "jobs/current", "y").await.unwrap();
    // Each lease has its own fence: another lease's tokens don't interfere.
    let first = a.lead("other").await.unwrap();
    on_a.txn()
        .then(Op::put("jobs/current", "z"))
        .fenced(&first)
        .commit()
        .await
        .unwrap();
    // Taking the lease again makes a newer grant; once it writes, the older token is
    // refused.
    let second = a.lead("other").await.unwrap();
    assert!(second.fencing_token() > first.fencing_token());
    on_c.put_fenced(&second, "jobs/other", "new").await.unwrap();
    let stale = on_a.put_fenced(&first, "jobs/other", "old").await;
    assert!(matches!(stale, Err(Error::Fenced)), "{stale:?}");

    // Ranges.
    let page = on_c.range("jobs/a"..="jobs/b", None, 10).await.unwrap();
    assert_eq!(page.entries.len(), 2);
    let lease_read = on_c.get_with("jobs/a", ReadMode::Lease).await.unwrap();
    assert_eq!(lease_read.unwrap().value, "1");

    // The watch saw every change under the prefix, in revision order.
    let mut seen = Vec::new();
    while seen.len() < 9 {
        let e = tokio::time::timeout(Duration::from_secs(10), watch.next())
            .await
            .expect("an event in time")
            .expect("the watch runs")
            .unwrap();
        seen.push(e);
    }
    let revisions: Vec<u64> = seen.iter().map(KvEvent::revision).collect();
    assert!(revisions.windows(2).all(|w| w[0] <= w[1]), "{revisions:?}");
    assert_eq!(revisions[..3], [v1.0, v2.0, v3.0]);
    assert!(matches!(&seen[2], KvEvent::Delete { key, .. } if key == "jobs/lock"));
    assert!(revisions.contains(&vf.0));
    assert!(matches!(&seen[7], KvEvent::Put { value, .. } if value == "z"));

    // watch_from replays the same changes.
    let mut replay = on_a.watch_from("jobs/lock", v1.0 - 1);
    for want in [v1, v2, v3] {
        let e = replay.next().await.unwrap().unwrap();
        assert_eq!(e.revision(), want.0);
    }
    assert_eq!(Version(v3.0), v3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kv_calls_need_the_extension() {
    let ca = TestCa::new();
    let plain = Cluster::builder()
        .cluster_id("facade-kv-plain")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .bootstrap()
        .await
        .unwrap();
    let kv = plain.kv("x", KvConfig::new(1 << 20)).await;
    assert!(matches!(kv, Err(Error::NotEnabled)), "{kv:?}");
    let missing = Cluster::builder()
        .cluster_id("facade-kv-missing")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .with(Extension::Kv)
        .bootstrap()
        .await;
    assert!(matches!(missing, Err(Error::Config(_))), "{missing:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leaving_nodes_hand_their_replicas_off() {
    let ca = TestCa::new();
    let node = |zone: &str| builder(&ca, zone).leave_timeout(Duration::from_secs(60));
    let a = node("a").bootstrap().await.unwrap();
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let mut others = Vec::new();
    for zone in ["b", "c", "a"] {
        others.push(node(zone).discovery(seeds.clone()).join().await.unwrap());
    }
    let (b, c, d) = (&others[0], &others[1], &others[2]);

    let config = KvConfig::new(4 << 20);
    let on_a = tokio::time::timeout(Duration::from_secs(30), a.kv("data", config))
        .await
        .expect("created in time")
        .unwrap();
    for i in 0..20 {
        on_a.put(format!("k{i}"), format!("v{i}")).await.unwrap();
    }
    // A healthy namespace isn't recovered.
    let refused = b.force_recover("data").await;
    assert!(
        matches!(refused, Err(Error::RecoveryRefused(_))),
        "{refused:?}"
    );

    // Four nodes, three replicas: a replica d holds moves to the spare node first.
    d.leave().await.unwrap();
    let on_b = b.open_kv("data").await.unwrap();
    for i in 0..20 {
        let got = on_b.get(format!("k{i}")).await.unwrap().unwrap();
        assert_eq!(got.value, format!("v{i}"));
    }
    // Now each node holds a replica: c leaves only with shrink.
    c.leave_with(LeaveOptions { shrink: true }).await.unwrap();
    on_b.put("after", "both left").await.unwrap();
    assert_eq!(on_a.get("after").await.unwrap().unwrap().value, "both left");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cluster_started_again_restores_its_namespaces_from_the_sink() {
    let ca = TestCa::new();
    let dir = std::env::temp_dir().join(format!("quorumfs-facade-sink-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let with_sink = |zone: &str| {
        builder(&ca, zone)
            .snapshot_sink(DirSink::new(&dir).unwrap())
            .snapshot_every(Duration::from_millis(200))
    };
    let a = with_sink("a").bootstrap().await.unwrap();
    // A new cluster speaks the newest protocol its first node does.
    assert_eq!(a.active_proto(), 2);
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let b = with_sink("b")
        .discovery(seeds.clone())
        .join()
        .await
        .unwrap();
    let c = with_sink("c").discovery(seeds).join().await.unwrap();
    let kv = a.kv("config", KvConfig::new(4 << 20)).await.unwrap();
    let mut versions = Vec::new();
    for i in 0..10 {
        versions.push(kv.put(format!("k{i}"), i.to_string()).await.unwrap());
    }
    // The leader copies it within a few periods.
    tokio::time::sleep(Duration::from_secs(2)).await;
    drop((kv, a, b, c));
    tokio::time::sleep(Duration::from_secs(1)).await;

    // A new cluster on the same sink: bootstrap restores the namespace.
    let a = with_sink("a").bootstrap().await.unwrap();
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let b = with_sink("b")
        .discovery(seeds.clone())
        .join()
        .await
        .unwrap();
    let c = with_sink("c").discovery(seeds).join().await.unwrap();
    let kv = b.open_kv("config").await.unwrap();
    for (i, version) in versions.iter().enumerate() {
        let entry = tokio::time::timeout(Duration::from_secs(30), kv.get(format!("k{i}")))
            .await
            .expect("read in time")
            .unwrap()
            .expect("restored");
        assert_eq!(
            (&entry.value[..], entry.version),
            (i.to_string().as_bytes(), *version)
        );
    }
    let again = c.restore_namespace("config").await;
    assert!(matches!(again, Err(Error::NamespaceExists)), "{again:?}");
    let missing = c.restore_namespace("never").await;
    assert!(matches!(missing, Err(Error::NotFound)), "{missing:?}");
    for node in [c, b, a] {
        node.leave_with(LeaveOptions { shrink: true })
            .await
            .unwrap();
    }
    let _ = std::fs::remove_dir_all(&dir);
}
