//! Milestone M8 exit tests: the full key-value API in a simulated cluster.
//!
//! All under paused tokio time. Nodes live in zones `i % 3`; node 0 bootstraps.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_control::ControlSettings;
use quorumfs_kv::{Compare, Kv, KvError, KvEvent, Op, OpResult, ReadMode, Version};
use quorumfs_membership::{Extension, ProcessId, Profile};
use quorumfs_store::{Namespace, NamespaceKind, NamespaceSpec, StoreNodeSettings};
use quorumfs_testkit::{ClusterOptions, Metrics, SimCluster, SimTransport};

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
                && c.control_leaders()
                    .iter()
                    .any(|&l| c.control(l).status().voters.len() == nodes.min(3))
        })
        .await;
    assert!(ready, "the store never registered every node");
    c
}

fn spec(max_bytes: u64) -> NamespaceSpec {
    NamespaceSpec {
        // Short, so a killed replica is replaced within the test.
        replace_after: Duration::from_secs(4),
        ..NamespaceSpec::new(NamespaceKind::Kv, max_bytes)
    }
}

async fn open(c: &SimCluster, node: usize, name: &str) -> Namespace<SimTransport> {
    c.store(node).open(name, NamespaceKind::Kv).await.unwrap()
}

async fn kv(c: &SimCluster, node: usize, name: &str) -> Kv<SimTransport> {
    Kv::new(open(c, node, name).await).unwrap()
}

/// The simulated node a process runs on.
fn node_of(c: &SimCluster, process: &ProcessId) -> usize {
    (0..c.len())
        .find(|&i| c.node(i).gossip == process.addr)
        .expect("a simulated node")
}

mod support;
use support::lin::{self, leader};

#[tokio::test(start_paused = true)]
async fn kv_histories_are_linearizable_under_faults() {
    let mut c = cluster(5, 81).await;
    let ns = c
        .store(0)
        .create("lin", NamespaceKind::Kv, spec(16 << 20))
        .await
        .unwrap();
    leader(&c, ns.record().id).await;
    // Clients on nodes 0, 1 and 2; faults on 2, 3 and 4.
    let (calls, clients) = lin::start_clients(&c, &[0, 1, 2], "lin").await;
    lin::faults(&mut c, ns.record().id, [2, 3, 4]).await;
    let (reads, writes) = lin::finish(&calls, &clients);
    assert!(reads >= 500, "only {reads} reads checked");
    assert!(writes >= 300, "only {writes} writes acknowledged");
}

// ---- Fencing ----

#[tokio::test(start_paused = true)]
async fn a_paused_former_lease_holder_is_fenced_after_a_new_holder_writes() {
    const TTL: Duration = Duration::from_secs(4);
    let metrics = Metrics::capture();
    let c = cluster(5, 82).await;
    let ns = c
        .store(0)
        .create("jobs", NamespaceKind::Kv, spec(1 << 20))
        .await
        .unwrap();
    let record = ns.record().clone();
    leader(&c, record.id).await;
    // The first holder runs on a node with no replica, so pausing it leaves the namespace
    // whole.
    let replicas: BTreeSet<usize> = record.voters.values().map(|p| node_of(&c, p)).collect();
    let old = (1..5)
        .find(|i| !replicas.contains(i))
        .expect("a node with no replica");
    let new = (1..5).find(|&i| i != old).unwrap();

    let first = c.control(old).lead("scheduler", TTL).await.unwrap();
    let old_kv = kv(&c, old, "jobs").await;
    let fence = || (first.name().to_owned(), first.fencing_token());
    old_kv
        .put_fenced(fence(), b"jobs/current", Bytes::from("old-1"))
        .await
        .unwrap();

    // The holder pauses past its lease; another node takes the lease and writes.
    c.pause(old);
    let second = loop {
        match c.control(new).lead("scheduler", TTL).await {
            Ok(lease) => break lease,
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    };
    assert!(second.fencing_token() > first.fencing_token());
    let new_kv = kv(&c, new, "jobs").await;
    new_kv
        .put_fenced(
            (second.name().to_owned(), second.fencing_token()),
            b"jobs/current",
            Bytes::from("new-1"),
        )
        .await
        .unwrap();

    // The old holder wakes up and writes as if it still led: refused, alone or in a
    // transaction, and nothing changes.
    c.resume(old);
    let refused = old_kv
        .put_fenced(fence(), b"jobs/current", Bytes::from("old-2"))
        .await;
    assert_eq!(refused, Err(KvError::Fenced));
    let refused = old_kv
        .txn()
        .then(Op::put("jobs/other", "old-3"))
        .fenced(fence())
        .commit()
        .await;
    assert_eq!(refused, Err(KvError::Fenced));
    // Counted once each, by the node that wrote.
    let rejected = &[("kind", "kv")];
    assert_eq!(
        metrics.counter("quorumfs_fenced_writes_rejected_total", rejected),
        2
    );
    let current = new_kv.get(b"jobs/current").await.unwrap().unwrap();
    assert_eq!(current.value, Bytes::from("new-1"));
    assert_eq!(new_kv.get(b"jobs/other").await.unwrap(), None);
    // Unfenced writes, and the new holder's, still go through.
    old_kv.put(b"jobs/log", Bytes::from("x")).await.unwrap();
    new_kv
        .put_fenced(
            (second.name().to_owned(), second.fencing_token()),
            b"jobs/current",
            Bytes::from("new-2"),
        )
        .await
        .unwrap();
}

// ---- The API ----

#[tokio::test(start_paused = true)]
async fn conditional_writes_transactions_ranges_and_limits() {
    let c = cluster(3, 83).await;
    let spec = NamespaceSpec {
        max_write_bytes: 1024,
        max_log_bytes: 1 << 20,
        ..spec(2048)
    };
    let ns = c
        .store(0)
        .create("api", NamespaceKind::Kv, spec)
        .await
        .unwrap();
    leader(&c, ns.record().id).await;
    let kv = kv(&c, 1, "api").await;

    // put_if: create only if absent, then compare-and-set.
    let v1 = kv.put_if(b"lock", None, Bytes::from("a")).await.unwrap();
    assert_eq!(
        kv.put_if(b"lock", None, Bytes::from("b")).await,
        Err(KvError::VersionMismatch { current: v1 })
    );
    let v2 = kv
        .put_if(b"lock", Some(v1), Bytes::from("c"))
        .await
        .unwrap();
    assert!(v2 > v1);
    assert_eq!(
        kv.put_if(b"lock", Some(v1), Bytes::from("d")).await,
        Err(KvError::VersionMismatch { current: v2 })
    );
    // delete_if.
    assert_eq!(
        kv.delete_if(b"lock", v1).await,
        Err(KvError::VersionMismatch { current: v2 })
    );
    let gone = kv.delete_if(b"lock", v2).await.unwrap();
    assert!(gone > v2);
    assert_eq!(kv.get(b"lock").await.unwrap(), None);
    assert_eq!(
        kv.put_if(b"lock", Some(v2), Bytes::from("e")).await,
        Err(KvError::VersionMismatch {
            current: Version::ABSENT
        })
    );

    // A transaction: all of it at one revision, or the other branch.
    let va = kv.put(b"acct/a", Bytes::from("100")).await.unwrap();
    kv.put(b"acct/pending", Bytes::from("x")).await.unwrap();
    let r = kv
        .txn()
        .when(Compare::version("acct/a", va))
        .when(Compare::missing("acct/lock"))
        .then(Op::put("acct/a", "90"))
        .then(Op::put("acct/b", "10"))
        .then(Op::delete("acct/pending"))
        .then(Op::get("acct/a"))
        .otherwise(Op::get("acct/a"))
        .commit()
        .await
        .unwrap();
    assert!(r.succeeded);
    let at = Version(r.revision);
    assert_eq!(
        r.responses,
        vec![
            OpResult::Written(at),
            OpResult::Written(at),
            OpResult::Deleted(at),
            OpResult::Get(Some(quorumfs_kv::KvEntry {
                value: Bytes::from("90"),
                version: at
            })),
        ]
    );
    // The same conditions fail now, and only the `otherwise` ops run.
    let r = kv
        .txn()
        .when(Compare::version("acct/a", va))
        .then(Op::put("acct/a", "0"))
        .otherwise(Op::get("acct/a"))
        .commit()
        .await
        .unwrap();
    assert!(!r.succeeded);
    assert!(matches!(&r.responses[..], [OpResult::Get(Some(e))] if e.value == "90"));
    // Value compares.
    let r = kv
        .txn()
        .when(Compare::value("acct/b", "10"))
        .then(Op::append("acct/b", "0"))
        .commit()
        .await
        .unwrap();
    assert!(r.succeeded);
    assert_eq!(
        kv.get(b"acct/b").await.unwrap().unwrap().value,
        Bytes::from("100")
    );

    // Ranges: half-open, inclusive, unbounded, paged.
    for k in ["r/a", "r/b", "r/c", "r/d"] {
        kv.put(k.as_bytes(), Bytes::from("v")).await.unwrap();
    }
    let keys = |page: &quorumfs_kv::KvPage| -> Vec<String> {
        page.entries
            .iter()
            .map(|(k, _)| String::from_utf8(k.to_vec()).unwrap())
            .collect()
    };
    let page = kv.range("r/b".."r/d", None, 10).await.unwrap();
    assert_eq!(keys(&page), ["r/b", "r/c"]);
    let page = kv.range("r/b"..="r/d", None, 10).await.unwrap();
    assert_eq!(keys(&page), ["r/b", "r/c", "r/d"]);
    let page = kv.range("r/c".., None, 10).await.unwrap();
    assert_eq!(keys(&page), ["r/c", "r/d"]);
    let page = kv.range("r/a".."r/z", None, 2).await.unwrap();
    assert_eq!(keys(&page), ["r/a", "r/b"]);
    let page = kv
        .range("r/a".."r/z", page.cursor.as_deref(), 2)
        .await
        .unwrap();
    assert_eq!(keys(&page), ["r/c", "r/d"]);
    assert_eq!(page.cursor, None);

    // Read modes all see a completed write.
    let v = kv.put(b"mode", Bytes::from("m")).await.unwrap();
    for mode in [ReadMode::Linearizable, ReadMode::Lease] {
        let e = kv.get_with(b"mode", mode).await.unwrap().unwrap();
        assert_eq!(e.version, v, "{mode:?}");
    }

    // Limits and key rules, typed.
    assert_eq!(
        kv.put(b"", Bytes::from("x")).await,
        Err(KvError::InvalidKey)
    );
    assert_eq!(
        kv.put(&[b'k'; 1025], Bytes::from("x")).await,
        Err(KvError::InvalidKey)
    );
    assert_eq!(
        kv.put(b"big", Bytes::from(vec![0u8; 1100])).await,
        Err(KvError::TooLarge)
    );
    assert_eq!(
        kv.txn()
            .then(Op::put("t1", vec![0u8; 600]))
            .then(Op::put("t2", vec![0u8; 600]))
            .commit()
            .await,
        Err(KvError::TooLarge)
    );
    // Fill up to the quota: a transaction over it changes nothing.
    let mut n = 0;
    loop {
        match kv
            .put(format!("fill/{n}").as_bytes(), Bytes::from(vec![1u8; 200]))
            .await
        {
            Ok(_) => n += 1,
            Err(e) => {
                assert_eq!(e, KvError::QuotaExceeded);
                break;
            }
        }
    }
    assert!(n >= 5, "{n}");
    let before = kv.scan(b"", None, 100).await.unwrap();
    assert_eq!(
        kv.txn()
            .then(Op::delete("fill/0"))
            .then(Op::put("fill/x", vec![2u8; 200]))
            .then(Op::put("fill/y", vec![2u8; 300]))
            .commit()
            .await,
        Err(KvError::QuotaExceeded)
    );
    let after = kv.scan(b"", None, 100).await.unwrap();
    assert_eq!(before.entries, after.entries);
    // Freeing room in the same transaction makes it fit: the size after all ops counts.
    kv.txn()
        .then(Op::delete("fill/0"))
        .then(Op::put("fill/x", vec![2u8; 150]))
        .commit()
        .await
        .unwrap();
}

// ---- Watches ----

#[tokio::test(start_paused = true)]
async fn watches_deliver_every_change_in_order_across_replica_failures() {
    let mut c = cluster(5, 84).await;
    let ns = c
        .store(0)
        .create("feed", NamespaceKind::Kv, spec(16 << 20))
        .await
        .unwrap();
    let record = ns.record().clone();
    leader(&c, record.id).await;
    // The watcher and the writer run on the two nodes with no replica. The watch is
    // served by a replica in the watcher's zone if there is one: that replica fails.
    let replicas: Vec<usize> = record.voters.values().map(|p| node_of(&c, p)).collect();
    let spare: Vec<usize> = (0..5).filter(|i| !replicas.contains(i)).collect();
    let (watcher_node, writer_node) = (spare[0], spare[1]);
    let victim = replicas
        .iter()
        .copied()
        .find(|r| r % 3 == watcher_node % 3)
        .unwrap_or(replicas[0]);
    let reader = kv(&c, watcher_node, "feed").await;
    let mut watch = reader.watch(b"w/").await.unwrap();
    let mut other = reader.watch(b"other/").await.unwrap();

    // The writer: puts, appends and transactions under the prefix, and writes outside it.
    let writer = kv(&c, writer_node, "feed").await;
    let acked: Arc<Mutex<Vec<(u64, String)>>> = Default::default();
    let log = acked.clone();
    let writing = tokio::spawn(async move {
        for n in 0u64..u64::MAX {
            let key = format!("w/{}", n % 5);
            let result = match n % 4 {
                0 => writer.put(key.as_bytes(), Bytes::from(n.to_string())).await,
                1 => writer.append(key.as_bytes(), Bytes::from(";")).await,
                2 => writer.put(b"x/outside", Bytes::from(n.to_string())).await,
                _ => writer
                    .txn()
                    .then(Op::put(&key, n.to_string()))
                    .then(Op::put("x/outside", "t"))
                    .commit()
                    .await
                    .map(|r| Version(r.revision)),
            };
            match result {
                Ok(v) if n % 4 != 2 => log.lock().unwrap().push((v.0, key)),
                Ok(_) => {}
                Err(KvError::Shutdown) => return,
                Err(e) => assert_eq!(e, KvError::Timeout),
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });

    // Collect events in the background.
    let seen: Arc<Mutex<Vec<KvEvent>>> = Default::default();
    let events = seen.clone();
    let collecting = tokio::spawn(async move {
        loop {
            let e = watch.next().await.unwrap();
            events.lock().unwrap().push(e);
        }
    });
    tokio::time::sleep(Duration::from_secs(3)).await;
    // The serving replica's node pauses, then is killed for good: the watch moves to
    // another replica and resumes after its last revision.
    c.pause(victim);
    tokio::time::sleep(Duration::from_secs(3)).await;
    c.resume(victim);
    tokio::time::sleep(Duration::from_secs(2)).await;
    c.kill(victim);
    tokio::time::sleep(Duration::from_secs(8)).await;
    writing.abort();
    // Let the watch catch up with the last acknowledged write.
    let last = acked.lock().unwrap().last().map(|(v, _)| *v).unwrap();
    let caught_up = c
        .wait_until(Duration::from_secs(20), |_| {
            seen.lock()
                .unwrap()
                .last()
                .is_some_and(|e| e.revision() >= last)
        })
        .await;
    assert!(caught_up, "the watch never reached revision {last}");
    collecting.abort();

    let seen = seen.lock().unwrap().clone();
    assert!(
        !seen.iter().any(|e| matches!(e, KvEvent::Resync { .. })),
        "a resync with a large history"
    );
    // In revision order, under the prefix only.
    assert!(seen.windows(2).all(|w| w[0].revision() <= w[1].revision()));
    let watched: BTreeSet<(u64, String)> = seen
        .iter()
        .map(|e| match e {
            KvEvent::Put { revision, key, .. }
            | KvEvent::Append { revision, key, .. }
            | KvEvent::Delete { revision, key } => {
                let key = String::from_utf8(key.to_vec()).unwrap();
                assert!(key.starts_with("w/"), "{key} is outside the prefix");
                (*revision, key)
            }
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(watched.len(), seen.len(), "an event delivered twice");
    // Every acknowledged write under the prefix was delivered.
    let acked = acked.lock().unwrap().clone();
    for (revision, key) in &acked {
        assert!(
            watched.contains(&(*revision, key.clone())),
            "acknowledged write to {key} at {revision} not delivered"
        );
    }
    assert!(
        acked.len() >= 100,
        "only {} writes acknowledged",
        acked.len()
    );
    // A watch with no matching changes still follows along without events.
    let quiet = tokio::time::timeout(Duration::from_secs(3), other.next()).await;
    assert!(quiet.is_err(), "an event outside the prefix: {quiet:?}");
}

#[tokio::test(start_paused = true)]
async fn watch_from_replays_recent_changes_and_resyncs_past_the_history() {
    let c = cluster(3, 85).await;
    // A small log, so the history holds only a few writes.
    let spec = NamespaceSpec {
        max_write_bytes: 512,
        max_log_bytes: 4096,
        ..spec(1 << 20)
    };
    let ns = c
        .store(0)
        .create("small", NamespaceKind::Kv, spec)
        .await
        .unwrap();
    leader(&c, ns.record().id).await;
    let kv = kv(&c, 1, "small").await;
    let mut versions = Vec::new();
    for n in 0..60u64 {
        let v = kv
            .put(
                format!("k/{}", n % 3).as_bytes(),
                Bytes::from(vec![b'x'; 200]),
            )
            .await
            .unwrap();
        versions.push(v.0);
    }
    // Recent changes replay from any revision still held.
    let from = versions[55];
    let mut recent = kv.watch_from(b"k/", from);
    for want in &versions[56..] {
        let e = recent.next().await.unwrap();
        assert_eq!(e.revision(), *want, "{e:?}");
        assert!(matches!(e, KvEvent::Put { .. }));
    }
    // Old ones are gone: a resync, then the changes after the revision it names.
    let mut old = kv.watch_from(b"k/", versions[0]);
    let e = old.next().await.unwrap();
    let KvEvent::Resync { revision: resumed } = e else {
        panic!("expected a resync, got {e:?}");
    };
    assert!(resumed > versions[0]);
    let v = kv.put(b"k/0", Bytes::from("after")).await.unwrap();
    loop {
        let e = old.next().await.unwrap();
        assert!(e.revision() > resumed, "{e:?} is from before the resync");
        if e.revision() == v.0 {
            assert!(
                matches!(&e, KvEvent::Put { value, .. } if value == &Bytes::from("after")),
                "{e:?}"
            );
            break;
        }
    }
    // Deleting the namespace ends a watch.
    c.store(0).delete("small").await.unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Err(e) = old.next().await {
                return e;
            }
        }
    })
    .await
    .expect("the watch never ended");
    assert_eq!(ended, KvError::NotFound);
}
