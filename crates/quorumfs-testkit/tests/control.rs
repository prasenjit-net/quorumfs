//! Milestone M2 exit tests: the control group in a simulated cluster.
//!
//! All under paused tokio time. Nodes live in zones `i % 3`; node 0 bootstraps.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use quorumfs_control::{CONTROL_SERVICE, Control, ControlError, ControlSettings, bootstrap_id};
use quorumfs_membership::{
    Discovery, Extension, Membership, MembershipConfig, NodeMeta, Profile, ProtoRange,
};
use quorumfs_raft::{GroupRouter, RAFT_SERVICE, RaftNodeId};
use quorumfs_testkit::{
    ClusterOptions, GOSSIP_PORT, SIM_GOSSIP_KEY, SimClock, SimCluster, SimNetwork,
};
use quorumfs_transport::{Handshake, Transport, TransportError};

fn settings() -> ControlSettings {
    ControlSettings {
        replace_after: Duration::from_secs(5),
        ..ControlSettings::new("sim")
    }
}

async fn cluster(nodes: usize, seed: u64) -> SimCluster {
    let cluster = SimCluster::start(ClusterOptions {
        nodes,
        seed,
        control: Some(settings()),
        ..ClusterOptions::default()
    })
    .await;
    assert!(
        cluster.wait_until(Duration::from_secs(60), healthy).await,
        "the control group never reached 3 live voters: {}",
        describe(&cluster)
    );
    cluster
}

/// Running nodes by Raft id.
fn by_id(c: &SimCluster) -> BTreeMap<RaftNodeId, usize> {
    (0..c.len())
        .filter(|&i| c.is_running(i))
        .map(|i| (c.control(i).id(), i))
        .collect()
}

/// One leader, which sees 3 voters, all running processes, and no learners; and every
/// voter has the same configuration, so the last change is committed everywhere and one more
/// failure leaves a majority.
fn healthy(c: &SimCluster) -> bool {
    let [leader] = c.control_leaders()[..] else {
        return false;
    };
    let status = c.control(leader).status();
    let running = by_id(c);
    status.voters.len() == 3
        && status.learners.is_empty()
        && status.voters.iter().all(|v| {
            running
                .get(v)
                .is_some_and(|&i| c.control(i).status().voters == status.voters)
        })
}

fn describe(c: &SimCluster) -> String {
    let leaders = c.control_leaders();
    let status = leaders.first().map(|&l| c.control(l).status());
    let all: Vec<String> = (0..c.len())
        .filter(|&i| c.is_running(i))
        .map(|i| {
            let s = c.control(i).status();
            format!(
                "\n  node {i}: id {:#x} term {} leader {:?} voters {:?} learners {:?} applied {:?} stopped {:?}",
                s.id, s.term, s.leader, s.voters, s.learners, s.applied, s.stopped
            )
        })
        .collect();
    format!(
        "leaders {leaders:?}, ids {:?}, leader's view {status:?}{}",
        by_id(c),
        all.concat()
    )
}

fn voter_nodes(c: &SimCluster) -> Vec<usize> {
    let leader = c.control_leaders()[0];
    let running = by_id(c);
    c.control(leader)
        .status()
        .voters
        .iter()
        .map(|v| running[v])
        .collect()
}

#[tokio::test(start_paused = true)]
async fn the_control_group_bootstraps_and_grows_to_three_voters_across_zones() {
    let c = cluster(5, 1).await;
    assert_eq!(c.control(0).id(), bootstrap_id(1));
    // Every process has its own id, and the voters sit in three zones.
    assert_eq!(by_id(&c).len(), 5);
    let zones: BTreeSet<usize> = voter_nodes(&c).iter().map(|i| i % 3).collect();
    assert_eq!(zones.len(), 3, "voters {:?}", voter_nodes(&c));
    // Every voter's replica learns the cluster and every process's id.
    let voters = voter_nodes(&c);
    let caught_up = |c: &SimCluster| {
        voters.iter().all(|&i| {
            c.control(i).read(|s| {
                s.cluster().is_some_and(|info| info.cluster_id == "sim") && s.core().ids.len() == 5
            })
        })
    };
    assert!(c.wait_until(Duration::from_secs(10), caught_up).await);
}

#[tokio::test(start_paused = true)]
async fn under_random_kills_ids_stay_unique_and_voters_repair() {
    let mut c = cluster(5, 2).await;
    let mut seen: BTreeSet<RaftNodeId> = by_id(&c).keys().copied().collect();
    // A fixed, varied schedule: (victim, seconds dead; 0 = restart at once).
    let schedule = [
        (0, 0),
        (1, 20),
        (2, 0),
        (4, 15),
        (0, 20),
        (3, 0),
        (2, 25),
        (1, 0),
    ];
    for (round, (victim, dead_for)) in schedule.into_iter().enumerate() {
        // Kill whatever runs there now, often a voter or the leader.
        c.kill(victim);
        if dead_for > 0 {
            tokio::time::sleep(Duration::from_secs(dead_for)).await;
            assert!(
                c.wait_until(Duration::from_secs(60), healthy).await,
                "round {round}: no repair with node {victim} down: {}",
                describe(&c)
            );
        }
        c.restart(victim).await;
        assert!(
            c.wait_until(Duration::from_secs(60), healthy).await,
            "round {round}: no repair after restarting node {victim}: {}",
            describe(&c)
        );
        let new = c.control(victim).id();
        assert!(seen.insert(new), "round {round}: id {new:#x} reused");
        assert_eq!(by_id(&c).len(), 5, "ids collide among running nodes");
    }
}

#[tokio::test(start_paused = true)]
async fn node_leases_survive_control_leader_changes() {
    let mut c = cluster(5, 3).await;
    for round in 0..3 {
        assert!(
            c.wait_until(Duration::from_secs(30), |c| (0..5)
                .all(|i| c.control(i).node_lease_valid()))
                .await,
            "round {round}: leases never became valid"
        );
        let leader = c.control_leaders()[0];
        c.kill(leader);
        // For the next 30 s every surviving node's lease stays valid throughout.
        for _ in 0..300 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            for i in (0..5).filter(|&i| i != leader) {
                assert!(
                    c.control(i).node_lease_valid(),
                    "round {round}: node {i} lost its lease after leader {leader} died: {}",
                    describe(&c)
                );
            }
        }
        // The new leader counts every live lease as current.
        let new_leader = c.control_leaders()[0];
        for i in (0..5).filter(|&i| i != leader) {
            let process = c.control(i).process();
            assert_eq!(
                c.control(new_leader).node_lease_expired(&process),
                Some(false)
            );
        }
        c.restart(leader).await;
        assert!(c.wait_until(Duration::from_secs(60), healthy).await);
    }
}

#[tokio::test(start_paused = true)]
async fn a_second_bootstrap_node_joins_the_existing_cluster() {
    let mut c = cluster(5, 4).await;
    let leader_before = c.control_leaders()[0];
    let leader_id = c.control(leader_before).id();
    // Node 0 bootstrapped the cluster; a new process there with .bootstrap() joins it.
    c.restart_with(0, true).await;
    let fresh = c.control(0).id();
    assert_ne!(fresh, bootstrap_id(1));
    assert!(fresh > bootstrap_id(1), "a later id of the same epoch");
    assert!(
        c.wait_until(Duration::from_secs(60), healthy).await,
        "{}",
        describe(&c)
    );
    // Still one group: the same leader, which now knows the new process.
    let leader = c.control_leaders()[0];
    if leader == leader_before {
        assert_eq!(c.control(leader).id(), leader_id);
    }
    let process = c.control(0).process();
    assert_eq!(c.control(leader).read(|s| s.raft_id(&process)), Some(fresh));
}

#[tokio::test(start_paused = true)]
async fn leave_hands_a_voter_off_and_ends_its_lease() {
    let c = cluster(5, 5).await;
    // A voter that isn't the leader, then the leader itself.
    let leader = c.control_leaders()[0];
    let follower = *voter_nodes(&c).iter().find(|&&v| v != leader).unwrap();
    for node in [follower, leader] {
        let id = c.control(node).id();
        let process = c.control(node).process();
        let left = c.control(node).leave(false, Duration::from_secs(60)).await;
        assert!(
            left.is_ok(),
            "node {node} (leader {leader}): {left:?}: {}",
            describe(&c)
        );
        assert!(!c.control(node).node_lease_valid());
        let others: Vec<usize> = (0..5).filter(|&i| i != follower && i != node).collect();
        assert!(
            c.wait_until(Duration::from_secs(30), |c| {
                let leaders: Vec<usize> = c
                    .control_leaders()
                    .into_iter()
                    .filter(|l| others.contains(l))
                    .collect();
                leaders.len() == 1 && {
                    let status = c.control(leaders[0]).status();
                    status.voters.len() == 3 && !status.voters.contains(&id)
                }
            })
            .await,
            "node {node} wasn't replaced: {}",
            describe(&c)
        );
        let new_leader = c
            .control_leaders()
            .into_iter()
            .find(|l| others.contains(l))
            .unwrap();
        assert_eq!(
            c.control(new_leader).node_lease_expired(&process),
            Some(true)
        );
    }
}

/// Start a node of `profile` at 10.0.0.9 that gossips with the cluster's nodes.
async fn stranger(
    net: &SimNetwork,
    seeds: Vec<SocketAddr>,
    profile: Profile,
    bootstrap: bool,
) -> Result<Control<quorumfs_testkit::SimTransport>, ControlError> {
    let gossip = SocketAddr::from(([10, 0, 0, 9], GOSSIP_PORT));
    let data = SocketAddr::from(([10, 0, 0, 9], 7947));
    let mut config =
        MembershipConfig::new("sim", SIM_GOSSIP_KEY, gossip, NodeMeta::new(data, profile));
    config.discovery = Discovery::Static(seeds);
    let membership = Membership::start(
        net.bind_datagrams(gossip),
        Arc::new(SimClock::new()),
        config,
    )
    .await
    .unwrap();
    let transport = net.bind_transport_with(
        data,
        Some(Handshake {
            cluster_id: "sim".into(),
            profile: profile.bits(),
            proto_min: ProtoRange::CURRENT.min,
            proto_max: ProtoRange::CURRENT.max,
        }),
    );
    let router = GroupRouter::new();
    router.serve(&transport).unwrap();
    let settings = ControlSettings {
        bootstrap,
        ..settings()
    };
    Control::start(
        Arc::new(membership),
        transport,
        Arc::new(SimClock::new()),
        &router,
        settings,
        Vec::new(),
    )
    .await
}

#[tokio::test(start_paused = true)]
async fn nodes_with_different_profiles_refuse_each_other() {
    let c = cluster(3, 6).await;
    let seeds: Vec<SocketAddr> = (0..3).map(|i| c.node(i).gossip).collect();
    let cache = Profile::CORE.with(Extension::Cache);

    for bootstrap in [false, true] {
        let err = tokio::time::timeout(
            Duration::from_secs(30),
            stranger(&c.net, seeds.clone(), cache, bootstrap),
        )
        .await
        .expect("refused promptly")
        .unwrap_err();
        assert!(
            matches!(err, ControlError::ProfileMismatch { ours, theirs: Some(Profile::CORE) } if ours == cache),
            "bootstrap {bootstrap}: {err}"
        );
    }

    // A direct request across profiles is refused before any handler sees it.
    let rogue = c.net.bind_transport_with(
        SocketAddr::from(([10, 0, 0, 10], 7947)),
        Some(Handshake {
            cluster_id: "sim".into(),
            profile: cache.bits(),
            proto_min: 1,
            proto_max: 1,
        }),
    );
    for service in [RAFT_SERVICE, CONTROL_SERVICE] {
        let err = rogue
            .request(
                c.node(0).data,
                service,
                Bytes::from_static(b"x"),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, TransportError::Refused(_)), "{err}");
    }

    // No request from either stranger reached any node, and the cluster is unchanged.
    for i in 0..3 {
        for host in [9, 10] {
            assert_eq!(
                c.net
                    .requests_between(c.node(i).ip(), [10, 0, 0, host].into()),
                0
            );
        }
    }
    assert!(healthy(&c));
    assert_eq!(by_id(&c).len(), 3);
}
