//! Milestone M12 exit tests: notifications in a simulated cluster, under lost messages,
//! pauses, partitions, restarts and clock drift.
//!
//! All under paused tokio time. Every node runs notifications unless a test says
//! otherwise; none runs a control group, which notifications don't use.

use std::collections::BTreeSet;
use std::time::Duration;

use quorumfs_notify::{Delivery, Filter, Notification, NotifyError, NotifySettings};
use quorumfs_testkit::{ClusterOptions, Faults, Metrics, NotifyLog, SimCluster};

const MEMORY: u64 = 16 << 20;

async fn cluster(nodes: usize, seed: u64, faults: Faults) -> SimCluster {
    cluster_with(ClusterOptions {
        nodes,
        seed,
        faults,
        ..ClusterOptions::default()
    })
    .await
}

async fn cluster_with(options: ClusterOptions) -> SimCluster {
    let c = SimCluster::start(ClusterOptions {
        notifications: Some(
            options
                .notifications
                .clone()
                .unwrap_or_else(|| NotifySettings::new(MEMORY)),
        ),
        ..options
    })
    .await;
    let all: Vec<usize> = (0..c.len()).collect();
    assert!(
        c.wait_until(Duration::from_secs(60), |c| c.converged(&all))
            .await,
        "membership never converged"
    );
    c
}

/// Whether `publisher` holds `subs` registered subscriptions of host `subscriber`'s
/// process.
fn registered(c: &SimCluster, publisher: usize, subscriber: usize, subs: usize) -> bool {
    let process = c.notify(subscriber).process();
    c.notify(publisher)
        .registrations()
        .get(&process)
        .is_some_and(|ids| ids.len() == subs)
}

/// Wait until every host in `publishers` has `subs` subscriptions of each host in
/// `subscribers` registered.
async fn wait_registered(c: &SimCluster, publishers: &[usize], subscribers: &[usize], subs: usize) {
    let done = c
        .wait_until(Duration::from_secs(30), |c| {
            publishers
                .iter()
                .all(|p| subscribers.iter().all(|s| registered(c, *p, *s, subs)))
        })
        .await;
    assert!(done, "registrations never reached the publishers");
}

/// A small seeded generator for the tests' own choices.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(quorumfs_testkit::seed(seed) | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[tokio::test(start_paused = true)]
async fn one_to_one_reaches_exactly_one_subscription_and_rotates() {
    let c = cluster(5, 1, Faults::default()).await;
    let log = NotifyLog::new(&c);
    let all: Vec<usize> = (0..5).collect();
    let mut followers = Vec::new();
    for i in &all {
        let sub = c.notify(*i).subscribe("jobs", Filter::all()).unwrap();
        followers.push(log.follow(&c, *i, sub));
    }
    wait_registered(&c, &[0, 1], &all, 1).await;

    let mut ids = Vec::new();
    for n in 0..100 {
        let publisher = n % 2;
        let job = Notification::one_to_one(format!("job {n}")).attr("n", n.to_string());
        ids.push(log.publish(&c, publisher, "jobs", job).unwrap());
    }
    let done = c
        .wait_until(Duration::from_secs(10), |_| {
            ids.iter().all(|id| log.receipts_of(*id).len() == 1)
        })
        .await;
    assert!(done, "{} of 100 received", log.receipts().len());
    log.check().unwrap();
    // Offers rotate: every subscription got some.
    let hosts: BTreeSet<usize> = log.receipts().iter().map(|r| r.host).collect();
    assert_eq!(hosts, all.iter().copied().collect());
    // Nothing is held once delivered.
    assert!(
        c.wait_until(Duration::from_secs(1), |c| c.notify(0).stats().held == 0)
            .await
    );
}

#[tokio::test(start_paused = true)]
async fn one_to_one_is_at_most_once_under_lost_and_duplicated_messages() {
    let metrics = Metrics::capture();
    let c = cluster(5, 2, Faults::default()).await;
    let log = NotifyLog::new(&c);
    let mut followers = Vec::new();
    for i in 0..5 {
        for _ in 0..2 {
            let sub = c.notify(i).subscribe("jobs", Filter::all()).unwrap();
            followers.push(log.follow(&c, i, sub));
        }
    }
    let all: Vec<usize> = (0..5).collect();
    wait_registered(&c, &all, &all, 2).await;
    // Lose a fifth of every message, duplicate some, and reorder them.
    c.net.set_faults(Faults {
        drop: 0.2,
        duplicate: 0.05,
        min_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(30),
    });
    let mut rng = Rng::new(2);
    let mut ids = Vec::new();
    for n in 0..400 {
        let publisher = rng.below(3) as usize;
        let job = Notification::one_to_one(vec![n as u8]).ttl(Duration::from_secs(20));
        ids.push(log.publish(&c, publisher, "jobs", job).unwrap());
        tokio::time::sleep(Duration::from_millis(rng.below(20))).await;
    }
    // Wait until every publisher is done with them: delivered or expired.
    let settled = c
        .wait_until(Duration::from_secs(40), |c| {
            (0..3).all(|p| c.notify(p).stats().held == 0)
        })
        .await;
    assert!(settled);
    log.check().unwrap();
    let received: BTreeSet<_> = log.receipts().iter().map(|r| r.id).collect();
    assert!(
        received.len() > ids.len() * 3 / 4,
        "only {} received",
        received.len()
    );
    let unknown = metrics.counter(
        "quorumfs_notifications_delivered_total",
        &[("delivery", "one_to_one"), ("result", "unknown")],
    );
    let not_sent = metrics.counter(
        "quorumfs_notifications_delivered_total",
        &[("delivery", "one_to_one"), ("result", "not_sent")],
    );
    assert!(
        unknown > 0 && not_sent > 0,
        "unknown {unknown}, not sent {not_sent}"
    );
}

#[tokio::test(start_paused = true)]
async fn one_to_many_reaches_every_matching_subscription_including_late_ones() {
    let c = cluster(4, 3, Faults::default()).await;
    let log = NotifyLog::new(&c);
    let tenant = Filter::all().eq("tenant", "42");
    let f1 = log.follow(
        &c,
        1,
        c.notify(1).subscribe("events", tenant.clone()).unwrap(),
    );
    let other = Filter::all().eq("tenant", "7");
    let f2 = log.follow(&c, 2, c.notify(2).subscribe("events", other).unwrap());
    let own = log.follow(
        &c,
        0,
        c.notify(0)
            .subscribe("events", Filter::all().exists("tenant"))
            .unwrap(),
    );
    wait_registered(&c, &[0], &[0, 1, 2], 1).await;

    let hint = Notification::one_to_many("warm up")
        .attr("tenant", "42")
        .ttl(Duration::from_secs(20));
    let id = log.publish(&c, 0, "events", hint).unwrap();
    // Another name with the same attributes reaches none of them.
    let elsewhere = Notification::one_to_many("x")
        .attr("tenant", "42")
        .ttl(Duration::from_secs(20));
    log.publish(&c, 0, "other", elsewhere).unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;

    // A subscription made after the publish, and a second one on the same node.
    let late = c.notify(3).subscribe("events", tenant.clone()).unwrap();
    let late_id = late.id();
    let f3 = log.follow(&c, 3, late);
    let f1b = log.follow(
        &c,
        1,
        c.notify(1).subscribe("events", Filter::all()).unwrap(),
    );
    let done = c
        .wait_until(Duration::from_secs(10), |_| log.receipts_of(id).len() == 4)
        .await;
    assert!(done, "{:?}", log.receipts_of(id));
    tokio::time::sleep(Duration::from_secs(5)).await;
    log.check().unwrap();
    let hosts: Vec<(usize, u64)> = log.receipts().iter().map(|r| (r.host, r.sub)).collect();
    assert_eq!(hosts.len(), 4, "{hosts:?}");
    assert!(hosts.contains(&(3, late_id)));
    assert!(!hosts.iter().any(|(h, _)| *h == 2));
    // Held until its TTL ends, then gone.
    assert_eq!(c.notify(0).stats().held, 2);
    tokio::time::sleep(Duration::from_secs(15)).await;
    assert_eq!(c.notify(0).stats().held, 0);
    let after = log.follow(
        &c,
        2,
        c.notify(2).subscribe("events", Filter::all()).unwrap(),
    );
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(log.receipts_of(id).len(), 4, "nothing after the TTL ends");
    drop((f1, f2, f3, f1b, own, after));
}

#[tokio::test(start_paused = true)]
async fn a_healed_partition_brings_one_to_many_before_its_ttl_ends_only() {
    let c = cluster(4, 4, Faults::default()).await;
    let log = NotifyLog::new(&c);
    let _f = log.follow(
        &c,
        3,
        c.notify(3).subscribe("events", Filter::all()).unwrap(),
    );
    wait_registered(&c, &[0], &[3], 1).await;

    c.partition(&[3], &[0, 1, 2]);
    // The publisher drops the registration: three renewals missed, or SWIM's verdict.
    assert!(
        c.wait_until(Duration::from_secs(20), |c| !registered(c, 0, 3, 1))
            .await
    );
    let long = log
        .publish(
            &c,
            0,
            "events",
            Notification::one_to_many("long").ttl(Duration::from_secs(60)),
        )
        .unwrap();
    let short = log
        .publish(
            &c,
            0,
            "events",
            Notification::one_to_many("short").ttl(Duration::from_secs(5)),
        )
        .unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(log.receipts().is_empty());
    c.heal();
    let done = c
        .wait_until(Duration::from_secs(30), |_| {
            log.receipts_of(long).len() == 1
        })
        .await;
    assert!(
        done,
        "the partitioned subscriber never got it after healing"
    );
    assert!(log.receipts_of(short).is_empty());
    log.check().unwrap();
}

#[tokio::test(start_paused = true)]
async fn no_subscription_receives_a_notification_after_its_ttl_with_clock_drift() {
    let c = cluster(
        5,
        5,
        Faults {
            max_delay: Duration::from_millis(40),
            ..Faults::default()
        },
    )
    .await;
    for i in 0..5 {
        // ±1%: the most the timing assumptions allow.
        c.node(i)
            .clock
            .set_drift(if i % 2 == 0 { 0.01 } else { -0.01 });
    }
    let log = NotifyLog::new(&c);
    let mut rng = Rng::new(5);
    let mut subs = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while tokio::time::Instant::now() < deadline {
        match rng.below(10) {
            // Subscribe somewhere, or drop a subscription.
            0 => {
                let host = rng.below(5) as usize;
                if let Ok(sub) = c.notify(host).subscribe("n", Filter::all()) {
                    subs.push(log.follow(&c, host, sub));
                }
            }
            1 if !subs.is_empty() => {
                let at = rng.below(subs.len() as u64) as usize;
                subs.swap_remove(at).abort();
            }
            _ => {
                let host = rng.below(5) as usize;
                let ttl = Duration::from_millis(20 + rng.below(2_000));
                let n = if rng.below(2) == 0 {
                    Notification::one_to_one("x")
                } else {
                    Notification::one_to_many("x")
                };
                log.publish(&c, host, "n", n.ttl(ttl)).unwrap();
            }
        }
        tokio::time::sleep(Duration::from_millis(rng.below(30))).await;
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    log.check().unwrap();
    assert!(log.receipts().len() > 500, "only {}", log.receipts().len());
}

#[tokio::test(start_paused = true)]
async fn a_restarted_process_receives_nothing_meant_for_its_previous_life() {
    let metrics = Metrics::capture();
    let mut c = cluster(3, 6, Faults::default()).await;
    let log = NotifyLog::new(&c);
    let old = c.notify(1).subscribe("jobs", Filter::all()).unwrap();
    let old_id = old.id();
    drop(log.follow(&c, 1, old));
    wait_registered(&c, &[0], &[1], 1).await;

    // Restart the subscriber's process on the same address while one-to-one
    // notifications are on their way to it. The new process subscribes too, under the
    // same subscription id, but for another generation of jobs.
    c.restart(1).await;
    let new = c
        .notify(1)
        .subscribe("jobs", Filter::all().eq("gen", "2"))
        .unwrap();
    assert_eq!(new.id(), old_id);
    let _f = log.follow(&c, 1, new);
    for n in 0..300 {
        let job = Notification::one_to_one(vec![n as u8]).attr("gen", "1");
        log.publish(&c, 0, "jobs", job).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_secs(10)).await;
    log.check().unwrap();
    let new_process = c.notify(1).process();
    let misdelivered: Vec<_> = log
        .receipts()
        .into_iter()
        .filter(|r| r.process == new_process)
        .collect();
    assert!(misdelivered.is_empty(), "{misdelivered:?}");
    let refused = metrics.counter(
        "quorumfs_notifications_delivered_total",
        &[("delivery", "one_to_one"), ("result", "refused")],
    );
    assert!(refused > 0, "no delivery reached the new process");
}

#[tokio::test(start_paused = true)]
async fn a_crashed_publishers_notifications_are_never_delivered_later() {
    let mut c = cluster(4, 7, Faults::default()).await;
    let log = NotifyLog::new(&c);
    for n in 0..20 {
        let ttl = Duration::from_secs(120);
        log.publish(&c, 0, "events", Notification::one_to_many(vec![n]).ttl(ttl))
            .unwrap();
        log.publish(&c, 0, "events", Notification::one_to_one(vec![n]).ttl(ttl))
            .unwrap();
    }
    c.kill(0);
    let mut followers = Vec::new();
    for i in 1..4 {
        followers.push(log.follow(
            &c,
            i,
            c.notify(i).subscribe("events", Filter::all()).unwrap(),
        ));
    }
    tokio::time::sleep(Duration::from_secs(10)).await;
    c.restart(0).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(log.receipts().is_empty(), "{:?}", log.receipts());
}

#[tokio::test(start_paused = true)]
async fn a_paused_publisher_never_delivers_after_the_ttl() {
    let c = cluster(3, 8, Faults::default()).await;
    let log = NotifyLog::new(&c);
    let _f = log.follow(
        &c,
        1,
        c.notify(1).subscribe("events", Filter::all()).unwrap(),
    );
    wait_registered(&c, &[0], &[1], 1).await;
    c.pause(0);
    // Published while paused: the publisher's own clock keeps running.
    for n in 0..10 {
        let ttl = Duration::from_secs(2);
        log.publish(&c, 0, "events", Notification::one_to_many(vec![n]).ttl(ttl))
            .unwrap();
        log.publish(&c, 0, "events", Notification::one_to_one(vec![n]).ttl(ttl))
            .unwrap();
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    c.resume(0);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(log.receipts().is_empty(), "{:?}", log.receipts());
    assert_eq!(c.notify(0).stats().held, 0);
}

#[tokio::test(start_paused = true)]
async fn memory_and_buffer_limits() {
    let c = cluster_with(ClusterOptions {
        nodes: 3,
        seed: 9,
        notifications: Some(NotifySettings::new(1 << 20)),
        ..ClusterOptions::default()
    })
    .await;
    // Publishing past the memory budget is refused; nothing held is dropped for it.
    let n = c.notify(0);
    let mut held = 0;
    let refused = loop {
        match n.publish("x", Notification::one_to_many(vec![0; 4 << 10])) {
            Ok(_) => held += 1,
            Err(e) => break e,
        }
    };
    assert_eq!(refused, NotifyError::Overloaded);
    assert_eq!(n.stats().held, held);
    assert!(n.stats().held_bytes <= 1 << 20);
    assert_eq!(
        n.publish("x", Notification::one_to_one(vec![0; 64 << 10 | 1])),
        Err(NotifyError::TooLarge)
    );

    // A full buffer refuses one-to-one, which goes to another subscription instead.
    let log = NotifyLog::new(&c);
    let mut full = c.notify(1).subscribe("jobs", Filter::all()).unwrap();
    let _reader = log.follow(&c, 2, c.notify(2).subscribe("jobs", Filter::all()).unwrap());
    wait_registered(&c, &[1], &[1, 2], 1).await;
    // Offers rotate between the two, so twice the buffer and more fills it.
    let total = 2 * quorumfs_notify::BUFFER_NOTIFICATIONS + 500;
    let mut ids = Vec::new();
    for i in 0..total {
        let job = Notification::one_to_one(vec![1]).ttl(Duration::from_secs(60));
        ids.push(c.notify(1).publish("jobs", job).unwrap());
        if i % 50 == 0 {
            tokio::task::yield_now().await;
        }
    }
    assert!(
        c.wait_until(Duration::from_secs(20), |c| c.notify(1).stats().held == 0)
            .await
    );
    let mut buffered = 0;
    while let Ok(Some(_)) = full.try_recv() {
        buffered += 1;
    }
    assert_eq!(buffered, quorumfs_notify::BUFFER_NOTIFICATIONS);
    assert_eq!(buffered + log.receipts().len(), total);

    // A full buffer drops its oldest one-to-many to make room for the newest.
    let mut seqs = Vec::new();
    for _ in 0..total {
        let hint = Notification::one_to_many(vec![2]).ttl(Duration::from_secs(60));
        seqs.push(c.notify(2).publish("jobs", hint).unwrap().seq());
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    let mut got = Vec::new();
    while let Ok(Some(r)) = full.try_recv() {
        got.push(r.id.seq());
    }
    assert_eq!(
        got,
        seqs[seqs.len() - quorumfs_notify::BUFFER_NOTIFICATIONS..]
    );
}

#[tokio::test(start_paused = true)]
async fn nodes_with_and_without_notifications_share_a_cluster() {
    let c = cluster_with(ClusterOptions {
        nodes: 4,
        seed: 10,
        notifications_off: [2].into(),
        ..ClusterOptions::default()
    })
    .await;
    assert!(!c.runs_notifications(2));
    let log = NotifyLog::new(&c);
    let _a = log.follow(
        &c,
        0,
        c.notify(0).subscribe("mixed", Filter::all()).unwrap(),
    );
    let _b = log.follow(
        &c,
        3,
        c.notify(3).subscribe("mixed", Filter::all()).unwrap(),
    );
    wait_registered(&c, &[1], &[0, 3], 1).await;
    // One name, both deliveries, different TTLs.
    let many = log
        .publish(
            &c,
            1,
            "mixed",
            Notification::one_to_many("m").ttl(Duration::from_secs(5)),
        )
        .unwrap();
    let one = log
        .publish(
            &c,
            1,
            "mixed",
            Notification::one_to_one("o").ttl(Duration::from_secs(50)),
        )
        .unwrap();
    let done = c
        .wait_until(Duration::from_secs(5), |_| {
            log.receipts_of(many).len() == 2 && log.receipts_of(one).len() == 1
        })
        .await;
    assert!(done, "{:?}", log.receipts());
    log.check().unwrap();
    // The node without them never registers anywhere.
    assert!(!c.notify(1).registrations().contains_key(&c.id(2).process()));
}

#[tokio::test(start_paused = true)]
async fn leaving_ends_subscriptions_and_takes_back_registrations() {
    let c = cluster(3, 11, Faults::default()).await;
    let mut sub = c.notify(1).subscribe("events", Filter::all()).unwrap();
    wait_registered(&c, &[0, 2], &[1], 1).await;
    c.notify(1)
        .publish(
            "events",
            Notification::one_to_many("held").ttl(Duration::from_secs(60)),
        )
        .unwrap();
    c.notify(1).leave().await;
    assert_eq!(c.notify(1).stats().held, 0);
    assert!(matches!(
        sub.recv().await,
        Err(NotifyError::Shutdown) | Ok(_)
    ));
    assert_eq!(sub.recv().await, Err(NotifyError::Shutdown));
    // Peers drop its registration at once, without waiting for it to lapse.
    assert!(!registered(&c, 0, 1, 1) && !registered(&c, 2, 1, 1));
    assert_eq!(
        c.notify(1).subscribe("events", Filter::all()).err(),
        Some(NotifyError::Shutdown)
    );
    let n = Notification::one_to_one("x");
    assert_eq!(n.delivery(), Delivery::OneToOne);
    assert_eq!(c.notify(1).publish("events", n), Err(NotifyError::Shutdown));
}
