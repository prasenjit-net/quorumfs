//! Real-network tests of the public API: three nodes on localhost over UDP and QUIC.

use std::time::Duration;

use quorumfs::{Cluster, ClusterBuilder, ClusterEvent, Discovery, Error, LeaveOptions, Runtime};
use quorumfs_testkit::TestCa;

const KEY: &[u8] = b"test-gossip-key-of-32-bytes.....";

fn builder(ca: &TestCa) -> ClusterBuilder {
    Cluster::builder()
        .cluster_id("facade-test")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
}

/// Poll until `done` holds, for up to 20 s of real time.
async fn eventually(mut done: impl FnMut() -> bool) -> bool {
    for _ in 0..200 {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

async fn next_matching(
    events: &mut quorumfs::Events,
    pred: impl Fn(&ClusterEvent) -> bool,
) -> ClusterEvent {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let e = events.next().await.expect("events open");
            if pred(&e) {
                return e;
            }
        }
    })
    .await
    .expect("event arrived")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_nodes_join_and_one_leaves() {
    let ca = TestCa::new();
    // The first node runs on its own runtime (the default), the second on the test's.
    let a = builder(&ca).tag("zone", "a").bootstrap().await.unwrap();
    let mut a_events = a.events();
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let b = builder(&ca)
        .tag("zone", "b")
        .discovery(seeds.clone())
        .runtime(Runtime::Shared(tokio::runtime::Handle::current()))
        .join()
        .await
        .unwrap();
    let c = builder(&ca)
        .tag("zone", "c")
        .discovery(seeds)
        .runtime(Runtime::Dedicated { threads: 1 })
        .join()
        .await
        .unwrap();

    let nodes = [&a, &b, &c];
    assert!(
        eventually(|| nodes.iter().all(|n| {
            let members = n.members();
            members.len() == 2 && members.iter().all(|m| m.meta.is_some())
        }))
        .await,
        "nodes did not converge"
    );
    let c_meta = a
        .members()
        .into_iter()
        .find(|m| m.id == c.local_node())
        .and_then(|m| m.meta)
        .unwrap();
    assert_eq!(c_meta.zone(), Some("c"));
    assert_eq!(c_meta.data_addr, c.data_addr());

    // The control group: one leader among the three, and node leases everywhere.
    assert!(
        eventually(
            || nodes.iter().filter(|n| n.is_control_leader()).count() == 1
                && nodes.iter().all(|n| n.has_node_lease())
        )
        .await,
        "no control leader or missing node leases"
    );

    // Three nodes, three voters: c can only leave by letting the group shrink.
    let c_id = c.local_node();
    c.leave_with(LeaveOptions { shrink: true }).await.unwrap();
    next_matching(&mut a_events, |e| {
        *e == ClusterEvent::NodeDown(c_id.clone())
    })
    .await;
    assert!(eventually(|| a.members().len() == 1 && b.members().len() == 1).await);
    assert!(matches!(c.leave().await, Err(Error::Shutdown)));
}

#[tokio::test]
async fn invalid_settings_are_refused() {
    let ca = TestCa::new();
    let err = |r: Result<Cluster, Error>| match r {
        Err(Error::Config(msg)) => msg,
        other => panic!("expected a config error, got {other:?}"),
    };

    let msg = err(Cluster::builder().bootstrap().await);
    assert!(msg.contains("cluster_id"), "{msg}");
    let msg = err(builder(&ca).gossip_key(b"short".to_vec()).bootstrap().await);
    assert!(msg.contains("16 bytes"), "{msg}");
    let msg = err(builder(&ca).join().await);
    assert!(msg.contains("bootstrap"), "{msg}");
    let msg = err(builder(&ca).gossip_bind("nonsense").bootstrap().await);
    assert!(msg.contains("gossip_bind"), "{msg}");
    let msg = err(builder(&ca).gossip_bind("0.0.0.0:0").bootstrap().await);
    assert!(msg.contains("gossip_advertise"), "{msg}");
    let msg = err(builder(&ca)
        .runtime(Runtime::Dedicated { threads: 0 })
        .bootstrap()
        .await);
    assert!(msg.contains("thread"), "{msg}");
}

#[tokio::test]
async fn other_clusters_and_keys_stay_apart() {
    let ca = TestCa::new();
    let a = builder(&ca).bootstrap().await.unwrap();
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let other_cluster = builder(&ca)
        .cluster_id("someone-else")
        .discovery(seeds.clone())
        .join();
    let other_key = builder(&ca)
        .gossip_key(b"a-different-gossip-key-32-bytes!".to_vec())
        .discovery(seeds)
        .join();
    for attempt in [
        tokio::time::timeout(Duration::from_secs(3), other_cluster).await,
        tokio::time::timeout(Duration::from_secs(3), other_key).await,
    ] {
        assert!(attempt.is_err(), "a foreign node joined");
    }
    assert!(a.members().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_node_leads_with_rising_fencing_tokens() {
    let ca = TestCa::new();
    let node = builder(&ca).bootstrap().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(20), async {
            while !node.health().await.is_ready() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .is_ok(),
        "never ready: {:?}",
        node.health().await
    );
    let health = node.health().await;
    assert!(health.node_lease && health.control_leader && health.control_voter);

    // Reserved, empty and overlong names are refused before anything is sent.
    for name in [
        "quorumfs/anything",
        "",
        &"x".repeat(quorumfs::MAX_LEASE_NAME + 1),
    ] {
        let refused = node.lead(name).await;
        assert!(
            matches!(refused, Err(Error::Config(_))),
            "{name:?}: {refused:?}"
        );
    }

    let first = node.lead("job").await.unwrap();
    assert_eq!(first.name(), "job");
    assert!(first.is_held());
    let token = first.fencing_token();
    first.release().await.unwrap();

    let second = node.lead_with("job", Duration::from_secs(5)).await.unwrap();
    assert!(second.fencing_token() > token);
    assert!(second.is_held());
    // Dropping a `lost()` future mid-wait must not keep the lease alive.
    let waited = tokio::time::timeout(Duration::from_millis(200), second.lost()).await;
    assert!(waited.is_err(), "the lease was lost early");

    node.leave_with(LeaveOptions { shrink: true })
        .await
        .unwrap();
    assert!(!second.is_held(), "leaving ends the node's leases");
}
