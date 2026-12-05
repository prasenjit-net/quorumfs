//! Runtime isolation (DESIGN.md): with the dedicated runtime, a saturated app runtime
//! costs no election and no lease. With the shared one, the same saturation loses them.

use std::time::Duration;

use quorumfs::{Cluster, ClusterBuilder, Discovery, Runtime};
use quorumfs_testkit::{Metrics, TestCa};

const KEY: &[u8] = b"test-gossip-key-of-32-bytes.....";
/// The app's worker threads.
const APP_THREADS: usize = 2;
/// Longer than the node lease TTL (10 s), so missing every renewal would lose it.
const SATURATED: Duration = Duration::from_secs(12);

fn builder(ca: &TestCa, cluster_id: &str, runtime: Runtime) -> ClusterBuilder {
    Cluster::builder()
        .cluster_id(cluster_id)
        .gossip_key(KEY)
        .tls(ca.node_tls())
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .runtime(runtime)
}

async fn three_nodes(ca: &TestCa, cluster_id: &str, runtime: Runtime) -> Vec<Cluster> {
    let a = builder(ca, cluster_id, runtime.clone())
        .bootstrap()
        .await
        .unwrap();
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let mut nodes = vec![a];
    for _ in 0..2 {
        let node = builder(ca, cluster_id, runtime.clone())
            .discovery(seeds.clone())
            .join()
            .await
            .unwrap();
        nodes.push(node);
    }
    // Every node holds a node lease, and the control group has its three voters.
    for _ in 0..300 {
        let mut voters = 0;
        let mut ready = true;
        for node in &nodes {
            let health = node.health().await;
            ready &= health.is_ready();
            voters += usize::from(health.control_voter);
        }
        if ready && voters == 3 {
            return nodes;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the cluster didn't settle");
}

/// Block every app worker thread for [`SATURATED`]: the app's own work hogging them.
///
/// Blocking inside async code is the point: it is the mistake runtime isolation guards
/// against. Sleeping rather than spinning keeps the CPUs free for quorumfs's own threads,
/// so the test measures isolation, not a starved machine.
async fn saturate() {
    let blockers: Vec<_> = (0..APP_THREADS)
        .map(|_| {
            // Deliberately blocking (see above).
            tokio::spawn(async { std::thread::sleep(SATURATED) }) // NOSONAR
        })
        .collect();
    for blocker in blockers {
        blocker.await.unwrap();
    }
}

fn leader_of(nodes: &[Cluster]) -> Option<usize> {
    nodes.iter().position(Cluster::is_control_leader)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_saturated_app_runtime_costs_no_election_or_lease() {
    let metrics = Metrics::global();
    let ca = TestCa::new();
    let elections = || metrics.counter("quorumfs_raft_elections_total", &[]);

    // Dedicated runtimes (the default): Raft, gossip and renewals run on their own threads.
    let nodes = three_nodes(&ca, "runtime-dedicated", Runtime::default()).await;
    let lease = nodes[1].lead("job").await.unwrap();
    let leader = leader_of(&nodes);
    let before = elections();
    saturate().await;
    assert!(lease.is_held(), "the lease was lost while the app was busy");
    assert_eq!(elections(), before, "an election while the app was busy");
    assert_eq!(leader_of(&nodes), leader);
    for node in &nodes {
        assert!(node.health().await.is_ready());
    }
    drop((lease, nodes));

    // The control: on the app's runtime, the same saturation stops renewals.
    let shared = Runtime::Shared(tokio::runtime::Handle::current());
    let nodes = three_nodes(&ca, "runtime-shared", shared).await;
    let lease = nodes[1].lead("job").await.unwrap();
    saturate().await;
    tokio::time::timeout(Duration::from_secs(5), lease.lost())
        .await
        .expect("the lease is lost once renewals stopped for longer than its TTL");
}
