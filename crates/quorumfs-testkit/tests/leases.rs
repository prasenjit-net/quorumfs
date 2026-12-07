//! Milestone M3 exit tests: leases and fencing tokens in a simulated cluster.
//!
//! All under paused tokio time. Every node runs a contender that leads one lease name over
//! and over, holds it for a while, and releases it. A sampler checks every 20 ms of simulated
//! time that:
//!
//! - every replica's applied record of the lease only moves to higher tokens, and a token
//!   always names the same holder;
//! - every grant a contender gets has a token no grant had before;
//! - at most one process believes it holds the lease, and its token is the highest one
//!   committed: no holder believes in a lease the control leader may have granted to someone
//!   else.
//!
//! Faults stay within the timing assumptions: clock drift of at most 1% and pauses shorter
//! than `lease_margin − 2·ttl·drift`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use quorumfs_control::{Control, ControlError, ControlSettings, Lease};
use quorumfs_membership::ProcessId;
use quorumfs_testkit::{ClusterOptions, Metrics, SimCluster, SimTransport};
use tokio::task::AbortHandle;

const NAME: &str = "job";
const TTL: Duration = Duration::from_secs(2);
const MARGIN: Duration = Duration::from_millis(500);
/// Longest pause injected: below `MARGIN − 2·node_lease_ttl·1%` (60 ms).
const MAX_PAUSE: Duration = Duration::from_millis(300);
const TICK: Duration = Duration::from_millis(20);

fn settings() -> ControlSettings {
    ControlSettings {
        replace_after: Duration::from_secs(5),
        node_lease_ttl: Duration::from_secs(3),
        lease_margin: MARGIN,
        ..ControlSettings::new("sim")
    }
}

async fn cluster(nodes: usize, seed: u64) -> SimCluster {
    let c = SimCluster::start(ClusterOptions {
        nodes,
        seed,
        control: Some(settings()),
        ..ClusterOptions::default()
    })
    .await;
    assert!(
        c.wait_until(Duration::from_secs(60), ready).await,
        "the control group never reached 3 voters with every node lease held:{}",
        describe(&c)
    );
    c
}

fn describe(c: &SimCluster) -> String {
    (0..c.len())
        .map(|i| {
            let s = c.control(i).status();
            format!(
                "\n  node {i}: id {:#x} term {} leader {:?} voters {:?} learners {:?} node lease {}",
                s.id,
                s.term,
                s.leader,
                s.voters,
                s.learners,
                c.control(i).node_lease_valid()
            )
        })
        .chain((0..c.len()).map(|i| {
            let seen: Vec<String> = c
                .membership(i)
                .members()
                .into_iter()
                .map(|m| format!("{} raft {:?}", m.id, m.meta.and_then(|m| m.raft_id)))
                .collect();
            let ids = c.control(i).read(|s| format!("{:?}", s.core().ids));
            format!("\n  node {i} sees {seen:?} ids {ids}")
        }))
        .collect()
}

/// One leader with 3 voters, no learners, every voter agreeing; every node holds its node
/// lease. From here, any single fault leaves a majority.
fn ready(c: &SimCluster) -> bool {
    let [leader] = c.control_leaders()[..] else {
        return false;
    };
    let status = c.control(leader).status();
    status.voters.len() == 3
        && status.learners.is_empty()
        && (0..c.len()).all(|i| {
            let s = c.control(i).status();
            c.control(i).node_lease_valid()
                && (!status.voters.contains(&s.id) || s.voters == status.voters)
        })
}

/// SplitMix64, for drawing faults.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn millis(&mut self, min: u64, max: u64) -> Duration {
        Duration::from_millis(min + self.below(max - min + 1))
    }
}

type Slot = Arc<Mutex<Option<Arc<Lease<SimTransport>>>>>;

/// Lead, hold for a while (or until lost), release, rest; until this process stops.
async fn contend(
    control: Arc<Control<SimTransport>>,
    slot: Slot,
    grants: Arc<Mutex<Vec<(ProcessId, u64)>>>,
    seed: u64,
) {
    let mut rng = Rng(quorumfs_testkit::seed(seed));
    loop {
        let lease = match control.lead(NAME, TTL).await {
            Ok(lease) => Arc::new(lease),
            Err(ControlError::Shutdown) => return,
            Err(e) => panic!("lead failed: {e}"),
        };
        grants
            .lock()
            .unwrap()
            .push((control.process(), lease.fencing_token()));
        *slot.lock().unwrap() = Some(lease.clone());
        let hold = rng.millis(500, 6000);
        let release = tokio::select! {
            () = lease.lost() => false,
            () = tokio::time::sleep(hold) => true,
        };
        *slot.lock().unwrap() = None;
        if release {
            let _ = lease.release().await;
        }
        drop(lease);
        tokio::time::sleep(rng.millis(0, 1000)).await;
    }
}

/// The contenders and everything the sampler has seen.
struct Run {
    slots: Vec<Slot>,
    tasks: Vec<Option<AbortHandle>>,
    grants: Arc<Mutex<Vec<(ProcessId, u64)>>>,
    /// The highest token known to be committed.
    committed: u64,
    /// Each token's holder, from the replicas' records.
    holders: BTreeMap<u64, ProcessId>,
    /// Each node's last applied token, reset when it restarts.
    applied: Vec<u64>,
    /// Ticks on which some process held the lease.
    held_ticks: u64,
    seed: u64,
}

impl Run {
    fn start(c: &SimCluster, seed: u64) -> Self {
        let mut run = Self {
            slots: (0..c.len()).map(|_| Slot::default()).collect(),
            tasks: vec![None; c.len()],
            grants: Arc::default(),
            committed: 0,
            holders: BTreeMap::new(),
            applied: vec![0; c.len()],
            held_ticks: 0,
            seed,
        };
        for i in 0..c.len() {
            run.spawn(c, i);
        }
        run
    }

    fn spawn(&mut self, c: &SimCluster, i: usize) {
        self.seed = self.seed.wrapping_add(1);
        self.tasks[i] = Some(
            tokio::spawn(contend(
                c.control_handle(i),
                self.slots[i].clone(),
                self.grants.clone(),
                self.seed,
            ))
            .abort_handle(),
        );
    }

    fn kill(&mut self, c: &mut SimCluster, i: usize) {
        if let Some(task) = self.tasks[i].take() {
            task.abort();
        }
        c.kill(i);
        *self.slots[i].lock().unwrap() = None;
    }

    async fn restart(&mut self, c: &mut SimCluster, i: usize) {
        self.kill(c, i);
        c.restart(i).await;
        self.applied[i] = 0;
        self.spawn(c, i);
    }

    /// The node whose contender holds a lease handle, if any.
    fn holder(&self) -> Option<usize> {
        (0..self.slots.len()).find(|&i| {
            self.slots[i]
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|l| l.is_held())
        })
    }

    fn sample(&mut self, c: &SimCluster) {
        for i in (0..c.len()).filter(|&i| c.is_running(i)) {
            let Some(record) = c.control(i).lease_record(NAME) else {
                continue;
            };
            assert!(
                record.token >= self.applied[i],
                "node {i} applied token {:#x} after {:#x}",
                record.token,
                self.applied[i]
            );
            self.applied[i] = record.token;
            let holder = *self.holders.entry(record.token).or_insert(record.holder);
            assert_eq!(
                holder, record.holder,
                "token {:#x} names two holders",
                record.token
            );
            self.committed = self.committed.max(record.token);
        }
        // A paused process counts too: its handle still believes what it believed.
        let believers: Vec<(usize, u64)> = (0..c.len())
            .filter_map(|i| {
                let slot = self.slots[i].lock().unwrap();
                let lease = slot.as_ref()?;
                lease.is_held().then(|| (i, lease.fencing_token()))
            })
            .collect();
        // A grant is committed before its holder hears of it.
        for &(_, token) in &believers {
            self.committed = self.committed.max(token);
        }
        for &(i, token) in &believers {
            assert_eq!(
                token, self.committed,
                "node {i} believes it holds token {token:#x}, but {:#x} was granted: {believers:?}",
                self.committed
            );
        }
        assert!(believers.len() <= 1, "two believers: {believers:?}");
        if !believers.is_empty() {
            self.held_ticks += 1;
        }
    }

    /// Run for `d`, sampling every tick.
    async fn run_for(&mut self, c: &SimCluster, d: Duration) {
        let end = tokio::time::Instant::now() + d;
        while tokio::time::Instant::now() < end {
            tokio::time::sleep(TICK).await;
            self.sample(c);
        }
    }

    /// Check the grants every contender got; returns how many.
    fn check_grants(&self) -> usize {
        let grants = self.grants.lock().unwrap();
        let mut seen = BTreeMap::new();
        let mut last: BTreeMap<ProcessId, u64> = BTreeMap::new();
        for &(process, token) in grants.iter() {
            assert!(
                seen.insert(token, process).is_none(),
                "token {token:#x} granted twice"
            );
            if let Some(&holder) = self.holders.get(&token) {
                assert_eq!(holder, process, "token {token:#x} went to another process");
            }
            let previous = last.insert(process, token).unwrap_or(0);
            assert!(
                token > previous,
                "{process} got token {token:#x} after {previous:#x}"
            );
        }
        grants.len()
    }

    fn stop(&mut self) {
        for task in self.tasks.iter_mut().filter_map(Option::take) {
            task.abort();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn fencing_tokens_strictly_increase_under_partitions_and_leader_changes() {
    let metrics = Metrics::capture();
    let mut c = cluster(5, 31).await;
    let mut run = Run::start(&c, 31);
    let mut rng = Rng(quorumfs_testkit::seed(31));
    run.run_for(&c, Duration::from_secs(5)).await;
    for _ in 0..24 {
        match rng.below(4) {
            // Cut the control leader off from everyone.
            0 => {
                if let [leader] = c.control_leaders()[..] {
                    let rest: Vec<usize> = (0..c.len()).filter(|&i| i != leader).collect();
                    c.partition(&[leader], &rest);
                    run.run_for(&c, rng.millis(3000, 8000)).await;
                    c.heal();
                }
            }
            // Split 2 / 3 at random.
            1 => {
                let first = rng.below(5) as usize;
                let second = (first + 1 + rng.below(4) as usize) % 5;
                let rest: Vec<usize> = (0..c.len())
                    .filter(|&i| i != first && i != second)
                    .collect();
                c.partition(&[first, second], &rest);
                run.run_for(&c, rng.millis(3000, 8000)).await;
                c.heal();
            }
            // Crash the control leader.
            2 => {
                if let [leader] = c.control_leaders()[..] {
                    run.kill(&mut c, leader);
                    run.run_for(&c, rng.millis(1000, 4000)).await;
                    run.restart(&mut c, leader).await;
                }
            }
            // Crash the holder.
            _ => {
                if let Some(holder) = run.holder() {
                    run.kill(&mut c, holder);
                    run.run_for(&c, rng.millis(1000, 4000)).await;
                    run.restart(&mut c, holder).await;
                }
            }
        }
        run.run_for(&c, rng.millis(2000, 4000)).await;
    }
    run.stop();
    let grants = run.check_grants();
    assert!(grants >= 20, "only {grants} grants");
    assert!(
        run.held_ticks > 1000,
        "held for only {} ticks",
        run.held_ticks
    );
    // The faults moved the control group's leadership, and leases kept being renewed.
    let elections = metrics.counter("quorumfs_raft_elections_total", &[("group", "control")]);
    assert!(elections >= 2, "{elections} control elections");
    let renewed = |lease| {
        metrics.counter(
            "quorumfs_lease_renewals_total",
            &[("lease", lease), ("result", "ok")],
        )
    };
    assert!(renewed("node") > 100 && renewed("named") > 10);
}

#[tokio::test(start_paused = true)]
async fn no_holder_outlives_its_lease_under_drift_and_pauses() {
    let c = cluster(5, 32).await;
    // Fast and slow clocks side by side, at the 1% bound.
    for (i, drift) in [0.01, -0.01, 0.005, -0.005, 0.0].into_iter().enumerate() {
        c.node(i).clock.set_drift(drift);
    }
    let mut run = Run::start(&c, 32);
    let mut rng = Rng(quorumfs_testkit::seed(32));
    run.run_for(&c, Duration::from_secs(5)).await;
    for _ in 0..60 {
        let victim = match rng.below(4) {
            0 => run.holder(),
            1 => c.control_leaders().first().copied(),
            2 => Some(rng.below(5) as usize),
            // Cut the holder off long enough to lose the lease.
            _ => {
                if let Some(holder) = run.holder() {
                    let rest: Vec<usize> = (0..c.len()).filter(|&i| i != holder).collect();
                    c.partition(&[holder], &rest);
                    run.run_for(&c, rng.millis(2000, 5000)).await;
                    c.heal();
                }
                None
            }
        };
        if let Some(victim) = victim {
            c.pause(victim);
            run.run_for(&c, rng.millis(50, MAX_PAUSE.as_millis() as u64))
                .await;
            c.resume(victim);
        }
        run.run_for(&c, rng.millis(500, 2500)).await;
    }
    // Whatever happened, the lease can still be had.
    run.run_for(&c, Duration::from_secs(10)).await;
    run.stop();
    let grants = run.check_grants();
    assert!(grants >= 20, "only {grants} grants");
    assert!(
        run.held_ticks > 2000,
        "held for only {} ticks",
        run.held_ticks
    );
}

#[tokio::test(start_paused = true)]
async fn release_hands_the_lease_over_at_once() {
    let c = cluster(3, 33).await;
    let first = c.control(1).lead(NAME, TTL).await.unwrap();
    assert!(first.is_held());
    let control = c.control_handle(2);
    let waiting = tokio::spawn(async move {
        let lease = control.lead(NAME, TTL).await.unwrap();
        (tokio::time::Instant::now(), lease)
    });
    // Held well past the TTL: the waiter keeps waiting.
    tokio::time::sleep(TTL * 3).await;
    assert!(first.is_held());
    assert!(!waiting.is_finished());

    let released_at = tokio::time::Instant::now();
    first.release().await.unwrap();
    assert!(!first.is_held());
    let (granted_at, second) = waiting.await.unwrap();
    assert!(
        granted_at - released_at < TTL,
        "took {:?}",
        granted_at - released_at
    );
    assert!(second.fencing_token() > first.fencing_token());
    assert!(second.is_held());
}

#[tokio::test(start_paused = true)]
async fn a_late_release_of_an_old_token_leaves_the_new_holder_alone() {
    let c = cluster(3, 35).await;
    let first = c.control(1).lead(NAME, TTL).await.unwrap();
    first.release().await.unwrap();
    let second = c.control(2).lead(NAME, TTL).await.unwrap();
    // Renewed a few times, so its holder counts well past the grant.
    tokio::time::sleep(TTL * 3 / 4).await;
    assert!(second.is_held());
    // The same release again, as a retry whose first reply was lost would send it.
    first.release().await.unwrap();
    let control = c.control_handle(0);
    let waiting = tokio::spawn(async move { control.lead(NAME, TTL).await.unwrap() });
    // A TTL after the grant has passed, but not one after the last renewal.
    tokio::time::sleep(TTL / 2).await;
    assert!(
        !waiting.is_finished(),
        "granted to another while the holder still holds it"
    );
    assert!(second.is_held());
    second.release().await.unwrap();
    let third = waiting.await.unwrap();
    assert!(third.fencing_token() > second.fencing_token());
}

#[tokio::test(start_paused = true)]
async fn leading_again_replaces_the_handle_with_a_higher_token() {
    let c = cluster(3, 34).await;
    let first = c.control(1).lead(NAME, TTL).await.unwrap();
    let second = c.control(1).lead(NAME, TTL).await.unwrap();
    assert!(!first.is_held(), "the old handle is lost");
    assert!(second.is_held());
    assert!(second.fencing_token() > first.fencing_token());
    // The old handle stays lost while the new one is renewed.
    tokio::time::sleep(TTL * 3).await;
    assert!(!first.is_held());
    assert!(second.is_held());
    first.lost().await;
}

#[tokio::test(start_paused = true)]
async fn a_cut_off_holder_loses_the_lease_for_good() {
    let metrics = Metrics::capture();
    let c = cluster(3, 35).await;
    let lease = c.control(1).lead(NAME, TTL).await.unwrap();
    c.partition(&[1], &[0, 2]);
    let cut_at = tokio::time::Instant::now();
    lease.lost().await;
    assert!(
        cut_at.elapsed() <= TTL,
        "still held {:?} after the cut",
        cut_at.elapsed()
    );
    // Someone else takes it; healing doesn't bring the old lease back.
    let other = c.control(2).lead(NAME, TTL).await.unwrap();
    assert!(other.fencing_token() > lease.fencing_token());
    c.heal();
    tokio::time::sleep(TTL * 2).await;
    assert!(!lease.is_held());
    assert!(other.is_held());
    assert_eq!(metrics.counter("quorumfs_leases_lost_total", &[]), 1);
    let failed = &[("lease", "named"), ("result", "failed")];
    assert!(metrics.counter("quorumfs_lease_renewals_total", failed) >= 1);
}

#[tokio::test(start_paused = true)]
async fn leaving_releases_the_nodes_leases() {
    let c = cluster(4, 36).await;
    // A node that isn't a voter, so leaving needs no replacement.
    let voters = c.control(c.control_leaders()[0]).status().voters;
    let leaver = (0..c.len())
        .find(|&i| !voters.contains(&c.control(i).id()))
        .unwrap();
    let other = (leaver + 1) % c.len();
    let lease = c.control(leaver).lead(NAME, TTL).await.unwrap();
    c.control(leaver)
        .leave(false, Duration::from_secs(30))
        .await
        .unwrap();
    assert!(!lease.is_held());
    let left_at = tokio::time::Instant::now();
    let next = c.control(other).lead(NAME, TTL).await.unwrap();
    assert!(left_at.elapsed() < TTL, "the lease wasn't released");
    assert!(next.fencing_token() > lease.fencing_token());
}

#[tokio::test(start_paused = true)]
async fn a_ttl_within_the_margin_is_refused() {
    let c = cluster(3, 37).await;
    let refused = c.control(0).lead(NAME, MARGIN).await;
    assert!(
        matches!(refused, Err(ControlError::Config(_))),
        "{refused:?}"
    );
}
