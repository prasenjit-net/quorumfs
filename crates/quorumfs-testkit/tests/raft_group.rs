//! A Raft group on the simulated network: election, failover, catch-up by snapshot.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use std::sync::Arc;

use bytes::Bytes;
use quorumfs_raft::{
    ApplyError, Group, GroupError, GroupId, GroupRouter, GroupSettings, RaftNodeId,
    SnapshotBuilder, SnapshotData, StateMachine,
};
use quorumfs_testkit::{SimNetwork, SimTransport};
use quorumfs_transport::Transport;

/// Appends every command it applies; replies with the journal length.
#[derive(Default)]
struct Journal(Arc<Vec<Vec<u8>>>);

/// A journal snapshot: one record per command, so snapshots stream as many frames.
#[derive(Clone, Default)]
struct Entries(Arc<Vec<Vec<u8>>>);

impl SnapshotData for Entries {
    type Builder = EntriesBuilder;

    fn records(&self) -> impl Iterator<Item = Bytes> + Send + '_ {
        self.0.iter().map(|e| Bytes::copy_from_slice(e))
    }
}

#[derive(Default)]
struct EntriesBuilder(Vec<Vec<u8>>);

impl SnapshotBuilder<Entries> for EntriesBuilder {
    fn push(&mut self, record: &[u8]) -> Result<(), ApplyError> {
        self.0.push(record.to_vec());
        Ok(())
    }

    fn finish(self) -> Result<Entries, ApplyError> {
        Ok(Entries(Arc::new(self.0)))
    }
}

impl StateMachine for Journal {
    type Snapshot = Entries;

    fn apply(&mut self, _index: u64, command: &[u8]) -> Result<Vec<u8>, ApplyError> {
        Arc::make_mut(&mut self.0).push(command.to_vec());
        Ok((self.0.len() as u64).to_le_bytes().to_vec())
    }

    fn snapshot(&self) -> Entries {
        Entries(self.0.clone())
    }

    fn restore(&mut self, snapshot: &Entries) -> Result<(), ApplyError> {
        self.0 = snapshot.0.clone();
        Ok(())
    }
}

fn addr(i: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, i as u8], 7947))
}

struct Node {
    transport: SimTransport,
    group: Group<Journal>,
}

async fn start(net: &SimNetwork, id: RaftNodeId, settings: &GroupSettings) -> Node {
    let transport = net.bind_transport(addr(id));
    let router = GroupRouter::new();
    router.serve(&transport).expect("serve");
    let group = Group::start(
        GroupId::Control,
        id,
        Journal::default(),
        transport.clone(),
        &router,
        settings.clone(),
    )
    .await
    .expect("start");
    Node { transport, group }
}

async fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !f() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn ip(node: &Node) -> IpAddr {
    node.transport.local_addr().ip()
}

fn leader(nodes: &[Node]) -> Option<usize> {
    nodes.iter().position(|n| n.group.status().is_leader)
}

/// Write through whichever node leads, retrying through elections.
async fn write(nodes: &[Node], command: &[u8]) -> u64 {
    loop {
        if let Some(i) = leader(nodes) {
            match nodes[i].group.write(command.to_vec()).await {
                Ok((index, _)) => return index,
                Err(GroupError::NotLeader { .. } | GroupError::Indeterminate) => {}
                Err(e) => panic!("write failed: {e}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn journal(node: &Node) -> Vec<Vec<u8>> {
    node.group.read(|j| j.0.as_ref().clone())
}

#[tokio::test(start_paused = true)]
async fn three_voters_elect_replicate_and_fail_over() {
    let net = SimNetwork::new(quorumfs_testkit::seed(7));
    let settings = GroupSettings::default();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        nodes.push(start(&net, id, &settings).await);
    }
    let members: BTreeMap<_, _> = (1..=3).map(|id| (id, addr(id))).collect();
    nodes[0]
        .group
        .initialize(members)
        .await
        .expect("initialize");

    wait_until("a leader", || leader(&nodes).is_some()).await;
    for i in 0..10u8 {
        write(&nodes, &[i]).await;
    }
    wait_until("every replica applies", || {
        nodes.iter().all(|n| journal(n).len() == 10)
    })
    .await;
    let status = nodes[0].group.status();
    assert_eq!(status.voters, BTreeSet::from([1, 2, 3]));
    assert_eq!(status.addrs.get(&2), Some(&addr(2)));

    // Cut the leader off: the other two elect a new one and keep writing.
    let old = leader(&nodes).expect("leader");
    let old_ip = ip(&nodes[old]);
    let rest: Vec<_> = (0..3)
        .filter(|&i| i != old)
        .map(|i| ip(&nodes[i]))
        .collect();
    net.partition(&[old_ip], &rest);
    let others: Vec<usize> = (0..3).filter(|&i| i != old).collect();
    wait_until("a new leader", || {
        others.iter().any(|&i| nodes[i].group.status().is_leader)
    })
    .await;
    // Write through whichever of the two leads; a NotLeader write was never appended, so
    // retrying it can't duplicate it.
    for i in 10..15u8 {
        loop {
            let Some(&l) = others.iter().find(|&&j| nodes[j].group.status().is_leader) else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            match nodes[l].group.write(vec![i]).await {
                Ok(_) => break,
                Err(GroupError::NotLeader { .. }) => {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                Err(e) => panic!("write on the majority side: {e}"),
            }
        }
    }
    let new = others[0];

    // The old leader can't confirm its leadership while cut off.
    assert!(nodes[old].group.ensure_leader().await.is_err());

    net.heal();
    wait_until("every replica catches up", || {
        nodes.iter().all(|n| journal(n).len() == 15)
    })
    .await;
    assert_eq!(journal(&nodes[old]), journal(&nodes[new]));
}

#[tokio::test(start_paused = true)]
async fn a_new_member_catches_up_from_a_snapshot() {
    let net = SimNetwork::new(quorumfs_testkit::seed(11));
    let settings = GroupSettings {
        log_cap_bytes: 64 << 10,
        ..GroupSettings::default()
    };
    let mut nodes = vec![start(&net, 1, &settings).await];
    nodes[0]
        .group
        .initialize(BTreeMap::from([(1, addr(1))]))
        .await
        .expect("initialize");
    wait_until("a leader", || leader(&nodes).is_some()).await;

    // 100 entries of 1 KiB pass half the 64 KiB cap: the group snapshots and purges.
    for i in 0..100u8 {
        write(&nodes, &[i; 1024]).await;
    }
    wait_until("the log is purged", || {
        nodes[0].group.log_bytes() < 32 << 10
    })
    .await;

    // A learner added now can only catch up from the snapshot.
    nodes.push(start(&net, 2, &settings).await);
    nodes[0]
        .group
        .add_learner(2, addr(2))
        .await
        .expect("add learner");
    nodes[0]
        .group
        .change_voters(BTreeSet::from([1, 2]))
        .await
        .expect("promote");
    write(&nodes, b"after").await;
    wait_until("the learner catches up", || journal(&nodes[1]).len() == 101).await;
    assert_eq!(journal(&nodes[0]), journal(&nodes[1]));
}

#[tokio::test(start_paused = true)]
async fn messages_for_another_node_id_are_refused() {
    let net = SimNetwork::new(quorumfs_testkit::seed(3));
    let settings = GroupSettings::default();
    let first = start(&net, 1, &settings).await;
    // Node 2's address runs Raft node id 22: a restarted process with a fresh id.
    let impostor = {
        let transport = net.bind_transport(addr(2));
        let router = GroupRouter::new();
        router.serve(&transport).expect("serve");
        Group::start(
            GroupId::Control,
            22,
            Journal::default(),
            transport.clone(),
            &router,
            settings.clone(),
        )
        .await
        .expect("start")
    };
    first
        .group
        .initialize(BTreeMap::from([(1, addr(1)), (2, addr(2))]))
        .await
        .expect("initialize");
    // Node 1 can't win an election with node 2 refusing every message.
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(!first.group.status().is_leader);
    assert_eq!(impostor.status().term, 0);
}
