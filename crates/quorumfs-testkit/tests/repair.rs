//! Milestone M7 exit tests: replica repair, hand-off on leave, and forced recovery, in a
//! simulated cluster.
//!
//! All under paused tokio time. Nodes live in zones `i % 3`; node 0 bootstraps.
//! `QUORUMFS_REPAIR_ROUNDS` sets the number of kill/restart rounds (default 8; the exit
//! criterion is 1,000).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_control::{ControlSettings, ExtId};
use quorumfs_kv::{Kv, KvError};
use quorumfs_membership::{Extension, ProcessId, Profile};
use quorumfs_store::{
    NamespaceKind, NamespaceRecord, NamespaceSpec, StoreError, StoreNodeSettings, StoreState,
    StoreTable,
};
use quorumfs_testkit::{ClusterOptions, SimCluster, SimTransport};
use tokio::time::Instant;

const BUDGET: u64 = 256 << 20;

fn control() -> ControlSettings {
    ControlSettings {
        replace_after: Duration::from_secs(5),
        node_lease_ttl: Duration::from_secs(3),
        lease_margin: Duration::from_millis(500),
        ..ControlSettings::new("sim")
    }
}

async fn cluster(nodes: usize, seed: u64) -> SimCluster {
    let c = SimCluster::start(ClusterOptions {
        nodes,
        seed,
        profile: Profile::CORE.with(Extension::Kv),
        control: Some(control()),
        store: Some(StoreNodeSettings {
            request_timeout: Duration::from_secs(10),
            ..StoreNodeSettings::new(BUDGET)
        }),
        ..ClusterOptions::default()
    })
    .await;
    let all: Vec<usize> = (0..nodes).collect();
    let ready = c
        .wait_until(Duration::from_secs(60), |c| {
            c.converged(&all)
                && (0..c.len()).all(|i| {
                    c.store(i).table().budgets.len() == c.len() && c.control(i).node_lease_valid()
                })
                && full_control(c)
        })
        .await;
    assert!(ready, "the store never registered every node");
    c
}

/// Whether the control group has all its voters, so one node down doesn't take every node
/// lease with it.
fn full_control(c: &SimCluster) -> bool {
    c.control_leaders()
        .iter()
        .any(|&l| c.control(l).status().voters.len() == c.len().min(3))
}

/// A namespace that snapshots often, so new replicas catch up from snapshots.
fn spec(replace_after: Duration) -> NamespaceSpec {
    NamespaceSpec {
        max_write_bytes: 64 << 10,
        max_log_bytes: 512 << 10,
        replace_after,
        ..NamespaceSpec::new(NamespaceKind::Kv, 8 << 20)
    }
}

async fn kv(c: &SimCluster, node: usize, name: &str) -> Kv<SimTransport> {
    let ns = c.store(node).open(name, NamespaceKind::Kv).await.unwrap();
    Kv::new(ns).unwrap()
}

/// The running node whose current process is `process`.
fn node_running(c: &SimCluster, process: &ProcessId) -> Option<usize> {
    (0..c.len()).find(|&i| c.is_running(i) && c.id(i).process() == *process)
}

/// The store's state as the control leader has applied it.
fn table(c: &SimCluster) -> Option<StoreTable> {
    let l = *c.control_leaders().first()?;
    c.control(l).read(|s| {
        s.extension::<StoreState>(ExtId::STORE)
            .map(|e| e.table().clone())
    })
}

/// The record of `name` on the control leader.
fn record(c: &SimCluster, name: &str) -> Option<NamespaceRecord> {
    table(c)?.namespaces.get(name).cloned()
}

/// Wait until namespace `name` has all its replicas, on running nodes that run them, with
/// a leader among them, no change in progress and matching state. Returns the record and
/// the voters' nodes.
async fn repaired(c: &SimCluster, name: &str) -> (NamespaceRecord, Vec<usize>) {
    let mut found = None;
    let ok = c
        .wait_until(Duration::from_secs(120), |c| {
            found = None;
            let Some(r) = record(c, name) else {
                return false;
            };
            if r.change.is_some() || r.voters.len() != usize::from(r.spec.replicas) {
                return false;
            }
            let nodes: Option<Vec<usize>> = r.voters.values().map(|p| node_running(c, p)).collect();
            let Some(nodes) = nodes else {
                return false;
            };
            // Replicas of a group that never formed match too, all empty.
            if !nodes.iter().any(|&i| c.store(i).leads(r.id)) {
                return false;
            }
            let states: Vec<(u64, u64)> = nodes
                .iter()
                .filter_map(|&i| c.store(i).replica_states().get(&r.id).copied())
                .collect();
            if states.len() != nodes.len() || states.iter().any(|s| s.0 != states[0].0) {
                return false;
            }
            assert!(
                states.iter().all(|s| s.1 == states[0].1),
                "replica states differ at revision {}: {states:?}",
                states[0].0
            );
            found = Some((r, nodes));
            true
        })
        .await;
    assert!(
        ok,
        "namespace {name} was never repaired: {:?}",
        record(c, name)
    );
    found.unwrap()
}

/// Reservations match replicas: every running node runs exactly the replicas the table
/// reserves memory for, and processes that are gone hold none.
fn no_leaked_reservation(c: &SimCluster) {
    let table = table(c).expect("a control leader");
    for process in table.budgets.keys() {
        let reserved: BTreeSet<u64> = table.hosted_by(process).map(|r| r.id).collect();
        match node_running(c, process) {
            Some(i) => {
                let running: BTreeSet<u64> = c.store(i).replica_states().keys().copied().collect();
                assert_eq!(reserved, running, "node {i}: reserved vs running replicas");
            }
            None => assert!(
                reserved.is_empty(),
                "{process} is gone but holds {reserved:?}"
            ),
        }
    }
}

#[derive(Debug, Default)]
struct AppendLog {
    acked: BTreeSet<u64>,
    unknown: BTreeSet<u64>,
}

type Logs = Arc<Mutex<BTreeMap<String, AppendLog>>>;

/// Append `n;` pieces with increasing `n` to key `key` until stopped.
async fn appender(handle: Kv<SimTransport>, key: String, logs: Logs) {
    for n in 1u64.. {
        let piece = Bytes::from(format!("{n};"));
        logs.lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .unknown
            .insert(n);
        match handle.append(key.as_bytes(), piece).await {
            Ok(_) => {
                let mut logs = logs.lock().unwrap();
                let log = logs.entry(key.clone()).or_default();
                log.unknown.remove(&n);
                log.acked.insert(n);
            }
            Err(KvError::Shutdown) => return,
            Err(e) => assert_eq!(e, KvError::Timeout, "{key}"),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Every acknowledged append is in its key's value once, in order, and nothing that was
/// never sent is. Returns how many appends were acknowledged.
async fn check_appends(reader: &Kv<SimTransport>, logs: &Logs) -> usize {
    let logs: Vec<(String, AppendLog)> = std::mem::take(&mut *logs.lock().unwrap())
        .into_iter()
        .collect();
    let mut acked = 0;
    for (key, log) in &logs {
        let value = reader.get(key.as_bytes()).await.unwrap();
        let value = value.map(|e| e.value).unwrap_or_default();
        let text = std::str::from_utf8(&value).unwrap();
        let pieces: Vec<u64> = text
            .split(';')
            .filter(|p| !p.is_empty())
            .map(|p| p.parse().unwrap())
            .collect();
        assert!(
            pieces.windows(2).all(|w| w[0] < w[1]),
            "{key}: appends duplicated or out of order: {text}"
        );
        for n in &log.acked {
            assert!(pieces.contains(n), "{key}: acknowledged append {n} lost");
        }
        for n in &pieces {
            assert!(
                log.acked.contains(n) || log.unknown.contains(n),
                "{key}: {n} was never sent"
            );
        }
        acked += log.acked.len();
    }
    acked
}

/// A small deterministic random sequence.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

#[tokio::test(start_paused = true)]
async fn kill_restart_rounds_lose_no_acknowledged_write() {
    let rounds: usize = std::env::var("QUORUMFS_REPAIR_ROUNDS")
        .ok()
        .and_then(|r| r.parse().ok())
        .unwrap_or(8);
    let mut c = cluster(5, 71).await;
    c.store(0)
        .create("log", NamespaceKind::Kv, spec(Duration::from_secs(4)))
        .await
        .unwrap();
    repaired(&c, "log").await;

    let logs = Logs::default();
    let mut writers: BTreeMap<usize, tokio::task::AbortHandle> = BTreeMap::new();
    for i in 0..c.len() {
        let handle = kv(&c, i, "log").await;
        let task = tokio::spawn(appender(handle, format!("n{i}"), logs.clone()));
        writers.insert(i, task.abort_handle());
    }
    let mut rng = Rng(quorumfs_testkit::seed(71));
    let mut replaced = 0;
    for round in 0..rounds {
        let (before, _) = repaired(&c, "log").await;
        let victim = rng.below(c.len() as u64) as usize;
        if let Some(task) = writers.remove(&victim) {
            task.abort();
        }
        c.kill(victim);
        tokio::time::sleep(Duration::from_millis(500 + rng.below(3000))).await;
        c.restart(victim).await;
        // Back to full strength before the next round: one node down at a time.
        let all: Vec<usize> = (0..c.len()).collect();
        let ready = c
            .wait_until(Duration::from_secs(60), |c| {
                c.converged(&all)
                    && (0..c.len()).all(|i| c.control(i).node_lease_valid())
                    && full_control(c)
            })
            .await;
        assert!(ready, "round {round}: the cluster never recovered");
        let (after, _) = repaired(&c, "log").await;
        if after.voters != before.voters {
            replaced += 1;
        }
        let handle = kv(&c, victim, "log").await;
        let task = tokio::spawn(appender(handle, format!("n{victim}r{round}"), logs.clone()));
        writers.insert(victim, task.abort_handle());
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    for task in writers.values() {
        task.abort();
    }
    let (_, nodes) = repaired(&c, "log").await;
    let acked = check_appends(&kv(&c, nodes[0], "log").await, &logs).await;
    assert!(
        acked >= 100 * rounds.min(10),
        "only {acked} appends acknowledged"
    );
    assert!(replaced > 0 || rounds < 4, "no round replaced a replica");
    no_leaked_reservation(&c);
}

#[tokio::test(start_paused = true)]
async fn a_new_namespace_forms_and_heals_when_its_first_voter_dies_at_once() {
    let mut c = cluster(5, 73).await;
    c.store(1)
        .create("ns", NamespaceKind::Kv, spec(Duration::from_secs(4)))
        .await
        .unwrap();
    // The lowest-id voter, stopped before its replica can reach the others: they must
    // form the group without it, then replace it.
    let created = record_now(&c, "ns");
    let (_, first) = created.voters.first_key_value().unwrap();
    let victim = node_running(&c, first).unwrap();
    c.kill(victim);
    let (healed, nodes) = repaired(&c, "ns").await;
    assert!(!healed.is_voter(first), "{healed:?}");
    let h = kv(&c, nodes[0], "ns").await;
    h.put(b"k", Bytes::from_static(b"v")).await.unwrap();
    let entry = h.get(b"k").await.unwrap().expect("written");
    assert_eq!(entry.value, Bytes::from_static(b"v"));
}

#[tokio::test(start_paused = true)]
async fn a_pause_shorter_than_replace_after_replaces_nothing() {
    let c = cluster(5, 72).await;
    c.store(0)
        .create("ns", NamespaceKind::Kv, spec(Duration::from_secs(10)))
        .await
        .unwrap();
    let (record, nodes) = repaired(&c, "ns").await;
    let h = kv(&c, 0, "ns").await;
    // Each replica's node in turn (not the control leader's) misses its node lease for a
    // few seconds: suspected, not replaced.
    let control_leader = c.control_leaders()[0];
    for &v in nodes.iter().filter(|&&v| v != control_leader) {
        c.pause(v);
        tokio::time::sleep(Duration::from_secs(6)).await;
        c.resume(v);
        tokio::time::sleep(Duration::from_secs(4)).await;
        h.put(b"k", Bytes::from_static(b"v")).await.unwrap();
    }
    let after = record_now(&c, "ns");
    assert_eq!(
        after.voters, record.voters,
        "a suspected replica was replaced"
    );
    assert_eq!(
        after.version, record.version,
        "the record changed: {after:?}"
    );

    // Past `replace_after`, it is.
    let v = *nodes.iter().find(|&&v| v != control_leader).unwrap();
    let victim = c.id(v).process();
    c.pause(v);
    tokio::time::sleep(Duration::from_secs(20)).await;
    let (replaced, _) = repaired(&c, "ns").await;
    assert!(!replaced.is_voter(&victim), "{replaced:?}");
    c.resume(v);
    // Its old replica stops once it sees it was replaced.
    let id = record.id;
    let stopped = c
        .wait_until(Duration::from_secs(10), |c| {
            !c.store(v).replica_states().contains_key(&id)
        })
        .await;
    assert!(stopped, "the replaced replica kept running");
    assert_eq!(h.get(b"k").await.unwrap().unwrap().value, "v");
    no_leaked_reservation(&c);
}

fn record_now(c: &SimCluster, name: &str) -> NamespaceRecord {
    record(c, name).expect("the namespace exists")
}

#[tokio::test(start_paused = true)]
async fn a_control_leader_change_mid_repair_leaks_no_reservation() {
    let mut c = cluster(5, 73).await;
    c.store(0)
        .create("ns", NamespaceKind::Kv, spec(Duration::from_secs(2)))
        .await
        .unwrap();
    let (_, nodes) = repaired(&c, "ns").await;
    let h = kv(&c, 0, "ns").await;
    for i in 0..64u32 {
        h.put(format!("k{i}").as_bytes(), Bytes::from(vec![1u8; 16 << 10]))
            .await
            .unwrap();
    }
    // A replica's node dies for good; mid-repair, the control leader is cut off.
    let control_leader = c.control_leaders()[0];
    let victim = *nodes.iter().find(|&&v| v != control_leader).unwrap();
    let victim_process = c.id(victim).process();
    c.kill(victim);
    let started = c
        .wait_until(Duration::from_secs(30), |c| {
            record(c, "ns").is_some_and(|r| r.change.is_some())
        })
        .await;
    assert!(started, "repair never started");
    let others: Vec<usize> = (0..c.len()).filter(|&i| i != control_leader).collect();
    c.partition(&[control_leader], &others);
    tokio::time::sleep(Duration::from_secs(4)).await;
    c.heal();
    let (after, _) = repaired(&c, "ns").await;
    assert!(!after.is_voter(&victim_process));
    for i in 0..64u32 {
        let got = h.get(format!("k{i}").as_bytes()).await.unwrap().unwrap();
        assert_eq!(got.value.len(), 16 << 10);
    }
    // Leftover replicas stop; then every reservation is a running replica.
    let ok = c
        .wait_until(Duration::from_secs(10), |c| {
            let Some(table) = table(c) else {
                return false;
            };
            (0..c.len()).filter(|&i| c.is_running(i)).all(|i| {
                let process = c.id(i).process();
                let reserved: BTreeSet<u64> = table.hosted_by(&process).map(|r| r.id).collect();
                let running: BTreeSet<u64> = c.store(i).replica_states().keys().copied().collect();
                reserved == running
            })
        })
        .await;
    assert!(ok, "reservations and replicas never matched");
    no_leaked_reservation(&c);
}

#[tokio::test(start_paused = true)]
async fn leaving_nodes_hand_off_their_replicas_in_a_rolling_restart() {
    let mut c = cluster(4, 74).await;
    c.store(0)
        .create("log", NamespaceKind::Kv, spec(Duration::from_secs(30)))
        .await
        .unwrap();
    repaired(&c, "log").await;
    let logs = Logs::default();
    let mut writers: BTreeMap<usize, tokio::task::AbortHandle> = BTreeMap::new();
    for i in 0..c.len() {
        let handle = kv(&c, i, "log").await;
        let task = tokio::spawn(appender(handle, format!("n{i}"), logs.clone()));
        writers.insert(i, task.abort_handle());
    }
    for i in 0..c.len() {
        let process = c.id(i).process();
        c.store(i)
            .drain(false, Duration::from_secs(60))
            .await
            .unwrap();
        let record = record_now(&c, "log");
        assert!(
            !record.reserves_on(&process),
            "node {i} still holds a replica"
        );
        // The rest keep every replica: it was handed off, not dropped.
        let (_, nodes) = repaired(&c, "log").await;
        assert!(!nodes.contains(&i));
        if let Some(task) = writers.remove(&i) {
            task.abort();
        }
        c.restart(i).await;
        let all: Vec<usize> = (0..c.len()).collect();
        let ready = c
            .wait_until(Duration::from_secs(60), |c| {
                c.converged(&all)
                    && (0..c.len()).all(|i| c.control(i).node_lease_valid())
                    && full_control(c)
                    && (0..c.len())
                        .all(|i| c.store(i).table().budgets.contains_key(&c.id(i).process()))
            })
            .await;
        assert!(ready, "node {i} never came back");
        let handle = kv(&c, i, "log").await;
        let task = tokio::spawn(appender(handle, format!("n{i}r"), logs.clone()));
        writers.insert(i, task.abort_handle());
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    for task in writers.values() {
        task.abort();
    }
    let (_, nodes) = repaired(&c, "log").await;
    let acked = check_appends(&kv(&c, nodes[0], "log").await, &logs).await;
    assert!(acked >= 200, "only {acked} appends acknowledged");
    no_leaked_reservation(&c);
}

#[tokio::test(start_paused = true)]
async fn leaving_with_no_spare_node_needs_shrink() {
    let mut c = cluster(3, 75).await;
    c.store(0)
        .create("ns", NamespaceKind::Kv, spec(Duration::from_secs(30)))
        .await
        .unwrap();
    let (record, _) = repaired(&c, "ns").await;
    let h = kv(&c, 0, "ns").await;
    h.put(b"k", Bytes::from_static(b"v1")).await.unwrap();

    // Every node holds a replica already: no node can take node 2's.
    let leaving = 2;
    let process = c.id(leaving).process();
    let refused = c.store(leaving).drain(false, Duration::from_secs(60)).await;
    assert_eq!(refused, Err(StoreError::NoReplacementTarget));
    let after = record_now(&c, "ns");
    assert_eq!(after.voters, record.voters);
    let cleared = c
        .store(0)
        .wait_for_table(Duration::from_secs(5), |t| {
            !t.draining.contains_key(&process)
        })
        .await;
    assert!(cleared, "still marked as leaving");

    // With shrink, it leaves anyway: the namespace runs on two voters.
    c.store(leaving)
        .drain(true, Duration::from_secs(60))
        .await
        .unwrap();
    let short = record_now(&c, "ns");
    assert_eq!(short.voters.len(), 2);
    assert!(!short.reserves_on(&process));
    h.put(b"k", Bytes::from_static(b"v2")).await.unwrap();
    c.kill(leaving);
    h.put(b"k", Bytes::from_static(b"v3")).await.unwrap();

    // When the node returns, the namespace grows back to three replicas.
    c.restart(leaving).await;
    let (grown, nodes) = repaired(&c, "ns").await;
    assert_eq!(grown.voters.len(), 3);
    assert!(nodes.contains(&leaving));
    let local = kv(&c, leaving, "ns").await;
    assert_eq!(local.get(b"k").await.unwrap().unwrap().value, "v3");
    no_leaked_reservation(&c);
}

#[tokio::test(start_paused = true)]
async fn force_recover_is_refused_while_a_majority_is_alive() {
    let c = cluster(5, 76).await;
    c.store(0)
        .create("ns", NamespaceKind::Kv, spec(Duration::from_secs(60)))
        .await
        .unwrap();
    let (record, nodes) = repaired(&c, "ns").await;

    // A healthy namespace.
    let healthy = c.store(0).force_recover("ns").await;
    assert!(
        matches!(healthy, Err(StoreError::RecoveryRefused(_))),
        "{healthy:?}"
    );

    // One replica cut off: the others still form a majority.
    let control_leader = c.control_leaders()[0];
    let cut = *nodes.iter().find(|&&v| v != control_leader).unwrap();
    let others: Vec<usize> = (0..c.len()).filter(|&i| i != cut).collect();
    c.partition(&[cut], &others);
    tokio::time::sleep(Duration::from_secs(5)).await;
    let from_majority = c.store(control_leader).force_recover("ns").await;
    assert!(
        matches!(from_majority, Err(StoreError::RecoveryRefused(_))),
        "{from_majority:?}"
    );
    // From the cut-off side, the control leader is out of reach.
    let from_minority = c.store(cut).force_recover("ns").await;
    assert!(from_minority.is_err(), "{from_minority:?}");
    c.heal();
    let (after, _) = repaired(&c, "ns").await;
    assert_eq!(after.epoch, record.epoch);
    assert_eq!(after.voters, record.voters);
}

#[tokio::test(start_paused = true)]
async fn after_majority_loss_old_voters_stop_before_the_recovered_group_writes() {
    let c = cluster(5, 77).await;
    let control_voters: BTreeSet<usize> = {
        let l = c.control_leaders()[0];
        let ids = c.control(l).status().voters;
        (0..c.len())
            .filter(|&i| ids.contains(&c.control(i).id()))
            .collect()
    };
    // A namespace two of whose replicas can be lost with at most one control voter, so the
    // control group keeps its majority.
    let mut picked = None;
    for n in 0..6 {
        let name = format!("ns{n}");
        c.store(0)
            .create(&name, NamespaceKind::Kv, spec(Duration::from_secs(60)))
            .await
            .unwrap();
        let (_, nodes) = repaired(&c, &name).await;
        let mut lost: Vec<usize> = nodes
            .iter()
            .copied()
            .filter(|i| !control_voters.contains(i))
            .collect();
        lost.extend(nodes.iter().copied().filter(|i| control_voters.contains(i)));
        lost.truncate(2);
        if lost.iter().filter(|i| control_voters.contains(i)).count() <= 1 {
            let survivor = *nodes.iter().find(|i| !lost.contains(i)).unwrap();
            picked = Some((name, lost, survivor));
            break;
        }
    }
    let (name, lost, survivor) = picked.expect("a namespace with a usable placement");
    let (record, _) = repaired(&c, &name).await;
    let before = kv(&c, survivor, &name).await;
    for i in 0..16u32 {
        before
            .put(
                format!("before/{i}").as_bytes(),
                Bytes::from(vec![7u8; 4 << 10]),
            )
            .await
            .unwrap();
    }
    let (_, _) = repaired(&c, &name).await;

    // The two lost replicas are cut off together: still a majority of the old group, so
    // they go on acknowledging writes until their node leases run out.
    let rest: Vec<usize> = (0..c.len()).filter(|i| !lost.contains(i)).collect();
    let old_side = kv(&c, lost[0], &name).await;
    let old_acks: Arc<Mutex<Vec<Instant>>> = Arc::default();
    let writer = {
        let acks = old_acks.clone();
        tokio::spawn(async move {
            for n in 0u64..u64::MAX {
                if old_side
                    .put(format!("old/{n}").as_bytes(), Bytes::from_static(b"x"))
                    .await
                    .is_ok()
                {
                    acks.lock().unwrap().push(Instant::now());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    c.partition(&lost, &rest);
    // Writes from the majority side stall: one replica of three is left there.
    let stalled = kv(&c, survivor, &name).await;
    let attempt = stalled.put(b"during", Bytes::from_static(b"x")).await;
    assert_eq!(attempt, Err(KvError::Timeout));

    let recovery = c.store(rest[0]).force_recover(&name).await.unwrap();
    assert!(recovery.epoch > record.epoch);
    let first_new = loop {
        if stalled
            .put(b"after", Bytes::from_static(b"y"))
            .await
            .is_ok()
        {
            break Instant::now();
        }
    };
    writer.abort();
    let old_acks = old_acks.lock().unwrap().clone();
    assert!(
        !old_acks.is_empty(),
        "the old majority never acknowledged a write"
    );
    let last_old = *old_acks.last().unwrap();
    assert!(
        last_old < first_new,
        "an old voter acknowledged a write after the recovered group took one"
    );
    // Everything the survivor held is kept.
    for i in 0..16u32 {
        let got = stalled.get(format!("before/{i}").as_bytes()).await.unwrap();
        assert_eq!(got.unwrap().value.len(), 4 << 10);
    }

    // Repair adds replicas back on the majority side; the old voters, evicted, stop.
    c.heal();
    let (after, nodes) = repaired(&c, &name).await;
    assert_eq!(after.epoch, recovery.epoch);
    assert!(nodes.iter().all(|i| !lost.contains(i)), "{nodes:?}");
    let id = record.id;
    let stopped = c
        .wait_until(Duration::from_secs(60), |c| {
            lost.iter()
                .all(|&i| !c.store(i).replica_states().contains_key(&id))
        })
        .await;
    // Once an old voter's node hears of the new epoch (after the partition heals and
    // gossip merges again), its replica stops.
    assert!(stopped, "an old voter kept its replica");
    for &i in &lost {
        assert!(
            !c.control(i).node_lease_valid(),
            "evicted node {i} holds a node lease"
        );
    }
    assert_eq!(stalled.get(b"after").await.unwrap().unwrap().value, "y");
}
