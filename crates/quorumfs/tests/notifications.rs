//! Real-network tests of notifications: three nodes on localhost over UDP and QUIC, one of
//! them without notifications.
#![cfg(feature = "notifications")]

use std::time::Duration;

use quorumfs::{
    Cluster, ClusterBuilder, Delivery, Discovery, Error, Filter, LeaveOptions, Notification,
};
use quorumfs_testkit::TestCa;

const KEY: &[u8] = b"test-gossip-key-of-32-bytes.....";
const WAIT: Duration = Duration::from_secs(20);

fn builder(ca: &TestCa) -> ClusterBuilder {
    Cluster::builder()
        .cluster_id("facade-notify-test")
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notifications_reach_other_nodes_and_skip_nodes_without_them() {
    let ca = TestCa::new();
    let a = builder(&ca)
        .notification_memory(8 << 20)
        .bootstrap()
        .await
        .unwrap();
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let b = builder(&ca)
        .discovery(seeds.clone())
        .notification_memory(8 << 20)
        .join()
        .await
        .unwrap();
    let c = builder(&ca).discovery(seeds).join().await.unwrap();
    assert!(matches!(c.notifications(), Err(Error::NotEnabled)));

    let on_a = a.notifications().unwrap();
    let on_b = b.notifications().unwrap();

    // Invalid input is refused before anything is held.
    let empty = on_a.publish("", Notification::one_to_many("x")).await;
    assert!(matches!(empty, Err(Error::Config(_))), "{empty:?}");
    let big = Notification::one_to_many(vec![0u8; 65 << 10]);
    assert!(matches!(
        on_a.publish("big", big).await,
        Err(Error::TooLarge)
    ));

    // A one-to-one job published before any worker exists waits for one, on another node.
    let job = Notification::one_to_one("resize 7.png")
        .attr("tenant", "42")
        .ttl(Duration::from_secs(30));
    let job_id = on_a.publish("jobs", job).await.unwrap();
    let mut worker = on_b
        .subscribe("jobs", Filter::all().eq("tenant", "42"))
        .await
        .unwrap();
    assert_eq!(worker.name(), "jobs");
    let got = tokio::time::timeout(WAIT, worker.recv())
        .await
        .expect("delivered in time")
        .unwrap();
    assert_eq!((got.id, got.delivery), (job_id, Delivery::OneToOne));
    assert_eq!(&got.payload[..], b"resize 7.png");
    assert_eq!(got.attrs["tenant"], "42");
    assert_eq!(job_id.publisher(), a.local_node().process());

    // A one-to-many hint reaches subscriptions on both nodes, the publisher's own included;
    // one whose filter doesn't match gets nothing.
    let mut hints_a = on_a
        .subscribe("hints", Filter::all().exists("cache"))
        .await
        .unwrap();
    let mut hints_b = on_b
        .subscribe("hints", Filter::all().exists("cache"))
        .await
        .unwrap();
    let mut other = on_b
        .subscribe("hints", Filter::all().eq("cache", "users"))
        .await
        .unwrap();
    let hint = Notification::one_to_many("load /catalog")
        .attr("cache", "catalog")
        .ttl(Duration::from_secs(10));
    let hint_id = on_b.publish("hints", hint).await.unwrap();
    for hints in [&mut hints_a, &mut hints_b] {
        let got = tokio::time::timeout(WAIT, hints.recv())
            .await
            .expect("delivered in time")
            .unwrap();
        assert_eq!((got.id, got.delivery), (hint_id, Delivery::OneToMany));
    }
    assert!(other.try_recv().unwrap().is_none());
    assert!(worker.try_recv().unwrap().is_none(), "the job came once");

    // Leaving ends the node's subscriptions.
    for node in [c, a] {
        node.leave_with(LeaveOptions { shrink: true })
            .await
            .unwrap();
    }
    assert!(matches!(hints_a.recv().await, Err(Error::Shutdown)));
    b.leave_with(LeaveOptions { shrink: true }).await.unwrap();
    assert!(matches!(worker.recv().await, Err(Error::Shutdown)));
    assert!(matches!(
        on_b.publish("jobs", Notification::one_to_one("late")).await,
        Err(Error::Shutdown)
    ));
}
