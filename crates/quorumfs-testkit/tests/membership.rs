//! Milestone M1 exit tests: membership in a simulated, fault-injected cluster.
//!
//! All under paused tokio time, so the minutes of simulated time take milliseconds.

use std::time::Duration;

use quorumfs_membership::{MembershipEvent, NodeId};
use quorumfs_testkit::{ClusterOptions, Faults, SimCluster};

const ALL: [usize; 5] = [0, 1, 2, 3, 4];

async fn five_nodes(seed: u64, faults: Faults) -> SimCluster {
    let cluster = SimCluster::start(ClusterOptions {
        seed,
        faults,
        ..ClusterOptions::default()
    })
    .await;
    assert!(
        cluster
            .wait_until(Duration::from_secs(30), |c| c.converged(&ALL))
            .await,
        "5 nodes did not converge"
    );
    cluster
}

/// Every node in `observers` saw `pred` hold for some event.
fn all_saw(
    cluster: &SimCluster,
    observers: &[usize],
    pred: impl Fn(&MembershipEvent) -> bool,
) -> bool {
    observers
        .iter()
        .all(|&i| cluster.events(i).iter().any(&pred))
}

#[tokio::test(start_paused = true)]
async fn five_simulated_nodes_converge() {
    let cluster = five_nodes(1, Faults::default()).await;
    for i in ALL {
        let m = cluster.membership(i);
        assert!(m.is_joined());
        let members = m.members();
        assert_eq!(members.len(), 4);
        for member in members {
            let meta = member.meta.expect("metadata gossiped");
            let j = usize::from(
                member
                    .id
                    .addr
                    .ip()
                    .to_string()
                    .rsplit('.')
                    .next()
                    .unwrap()
                    .parse::<u8>()
                    .unwrap(),
            ) - 1;
            assert_eq!(meta.data_addr, cluster.node(j).data);
            assert_eq!(meta.zone(), Some(format!("zone-{}", j % 3).as_str()));
        }
        assert!(
            cluster
                .events(i)
                .iter()
                .any(|e| matches!(e, MembershipEvent::Joined(_)))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn five_nodes_converge_on_a_lossy_network() {
    for seed in [11, 12, 13] {
        let cluster = five_nodes(seed, Faults::lossy()).await;
        let (delivered, dropped) = cluster.net.stats();
        assert!(dropped > 0 && delivered > 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_killed_node_is_reported_down() {
    let mut cluster = five_nodes(2, Faults::default()).await;
    let victim = cluster.id(4);
    cluster.kill(4);
    let survivors = [0, 1, 2, 3];
    assert!(
        cluster
            .wait_until(Duration::from_secs(30), |c| {
                all_saw(c, &survivors, |e| {
                    *e == MembershipEvent::NodeDown(victim.clone())
                }) && c.converged(&survivors)
            })
            .await,
        "the killed node was not reported down"
    );
}

/// The restart scenario, with the host's wall clock stepped by `wall_step_ms` before the new
/// process starts. `wait_down` lets the cluster declare the old process down first.
async fn restart_scenario(seed: u64, wall_step_ms: i64, wait_down: bool) {
    let mut cluster = five_nodes(seed, Faults::default()).await;
    let old = cluster.id(3);
    cluster.kill(3);
    if wait_down {
        assert!(
            cluster
                .wait_until(Duration::from_secs(30), |c| all_saw(
                    c,
                    &[0, 1, 2, 4],
                    |e| { *e == MembershipEvent::NodeDown(old.clone()) }
                ))
                .await
        );
    } else {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    cluster.node(3).clock.step_wall(wall_step_ms);
    cluster.restart(3).await;
    let new = cluster.id(3);

    assert!(
        new.incarnation > old.incarnation,
        "{new} must be a later incarnation than {old}"
    );
    assert_eq!(new.renewal, 0);
    let others = [0, 1, 2, 4];
    assert!(
        cluster
            .wait_until(Duration::from_secs(30), |c| {
                all_saw(c, &others, |e| {
                    *e == MembershipEvent::NodeRestarted {
                        old: old.clone(),
                        new: new.clone(),
                    }
                }) && c.converged(&ALL)
            })
            .await,
        "peers did not see the restart: {:?}",
        cluster.events(0)
    );
}

#[tokio::test(start_paused = true)]
async fn a_restarted_node_renames_with_a_new_incarnation() {
    restart_scenario(3, 0, true).await;
}

#[tokio::test(start_paused = true)]
async fn a_restart_before_it_is_noticed_renames_too() {
    restart_scenario(4, 0, false).await;
}

#[tokio::test(start_paused = true)]
async fn a_restart_with_the_wall_clock_stepped_back_still_gets_a_new_incarnation() {
    // Stepped back 20 s: further than the process lived after its start, so its wall clock
    // now reads less than the old incarnation. The seeds' `seen` answer saves it.
    restart_scenario(5, -20_000, false).await;
    restart_scenario(6, -20_000, true).await;
}

#[tokio::test(start_paused = true)]
async fn a_node_paused_past_suspicion_renews_with_the_same_incarnation() {
    let cluster = five_nodes(7, Faults::default()).await;
    let old = cluster.id(2);
    cluster.pause(2);
    let others = [0, 1, 3, 4];
    assert!(
        cluster
            .wait_until(Duration::from_secs(60), |c| all_saw(c, &others, |e| {
                *e == MembershipEvent::NodeDown(old.clone())
            }))
            .await,
        "the paused node was not declared down"
    );
    cluster.resume(2);
    assert!(
        cluster
            .wait_until(Duration::from_secs(60), |c| {
                let new = c.id(2);
                new.renewal > 0
                    && all_saw(c, &others, |e| {
                        matches!(e, MembershipEvent::NodeRenewed { old: o, new: n }
                            if *o == old && n.process() == old.process())
                    })
                    && c.converged(&ALL)
            })
            .await,
        "the paused node did not renew: {:?}",
        cluster.events(0)
    );
    let new: NodeId = cluster.id(2);
    assert_eq!(
        new.incarnation, old.incarnation,
        "same process, same incarnation"
    );
    assert!(cluster.events(2).iter().any(|e| matches!(
        e,
        MembershipEvent::Rejoined { old: o, new: n } if *o == old && *n == new
    )));
}

#[tokio::test(start_paused = true)]
async fn a_partition_heals() {
    let cluster = five_nodes(8, Faults::default()).await;
    cluster.partition(&[0, 1], &[2, 3, 4]);
    assert!(
        cluster
            .wait_until(Duration::from_secs(60), |c| c.converged(&[0, 1])
                && c.converged(&[2, 3, 4]))
            .await,
        "each side did not settle on itself"
    );
    cluster.heal();
    // Re-announcing to seeds every 30 s heals it.
    assert!(
        cluster
            .wait_until(Duration::from_secs(120), |c| c.converged(&ALL))
            .await,
        "the partition did not heal"
    );
}

#[tokio::test(start_paused = true)]
async fn clock_drift_within_bounds_is_harmless() {
    let cluster = SimCluster::start(ClusterOptions {
        seed: 9,
        ..ClusterOptions::default()
    })
    .await;
    for (i, drift) in [0.01, -0.01, 0.005, 0.0, -0.005].into_iter().enumerate() {
        cluster.node(i).clock.set_drift(drift);
    }
    assert!(
        cluster
            .wait_until(Duration::from_secs(30), |c| c.converged(&ALL))
            .await
    );
    // Ten minutes of drifting must not cause a false down.
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert!(cluster.converged(&ALL));
    for i in ALL {
        assert!(
            !cluster
                .events(i)
                .iter()
                .any(|e| matches!(e, MembershipEvent::NodeDown(_))),
            "node {i} saw a false down"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_of_another_profile_is_refused() {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use quorumfs_membership::{
        Discovery, Extension, Membership, MembershipConfig, MembershipError, NodeMeta, Profile,
    };
    use quorumfs_testkit::{GOSSIP_PORT, SIM_GOSSIP_KEY, SimClock};

    let cluster = five_nodes(21, Faults::default()).await;
    let addr = SocketAddr::from(([10, 0, 0, 9], GOSSIP_PORT));
    let profile = Profile::CORE.with(Extension::Cache);
    let mut config = MembershipConfig::new(
        "sim",
        SIM_GOSSIP_KEY,
        addr,
        NodeMeta::new(SocketAddr::from(([10, 0, 0, 9], 7947)), profile),
    );
    config.discovery = Discovery::Static((0..5).map(|i| cluster.node(i).gossip).collect());
    let stranger = Membership::start(
        cluster.net.bind_datagrams(addr),
        Arc::new(SimClock::new()),
        config,
    )
    .await
    .unwrap();

    let err = tokio::time::timeout(Duration::from_secs(30), stranger.joined())
        .await
        .expect("refused promptly")
        .unwrap_err();
    assert!(
        matches!(err, MembershipError::ProfileMismatch { ours, theirs: Some(theirs) }
            if ours == profile && theirs == Profile::CORE),
        "{err}"
    );
    // Nobody in the cluster lists the stranger, even after a while.
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(cluster.converged(&ALL));
    assert!(stranger.members().is_empty());
}
