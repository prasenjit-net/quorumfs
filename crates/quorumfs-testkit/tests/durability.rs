//! Milestone M10 exit tests: durability, upgrades and recovery in a simulated cluster.
//!
//! - A full cluster restart restores namespaces from the snapshot sink, losing only the
//!   writes after the last copy.
//! - The control group recovers from losing its majority for good, with no Raft id,
//!   lease token, namespace replica id or partition epoch reused, in every profile.
//! - A cluster of mixed versions (N and N+1) passes the KV chaos suite, then upgrades
//!   node by node to the newer protocol, after which the older build can't join.
//!
//! All under paused tokio time. Nodes live in zones `i % 3`; node 0 bootstraps. A node
//! "of version N" is one that speaks protocol 1 only, as builds before M10 do.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use quorumfs_cache::{CacheNodeSettings, CacheSpec};
use quorumfs_control::{ControlError, ControlSettings, ExtId, id_epoch};
use quorumfs_kv::Kv;
use quorumfs_membership::{Extension, ProcessId, Profile, ProtoRange};
use quorumfs_store::{
    DirSink, NamespaceKind, NamespaceSpec, SnapshotSink, StoreError, StoreNodeSettings, StoreState,
};
use quorumfs_testkit::{ClusterOptions, SimCluster};
use quorumfs_volume::Volume;
use support::lin::{self, leader};

const BUDGET: u64 = 256 << 20;
const PARTITIONS: u32 = 64;
/// A build before M10: protocol 1 only.
const OLD: ProtoRange = ProtoRange { min: 1, max: 1 };

fn control() -> ControlSettings {
    ControlSettings {
        replace_after: Duration::from_secs(5),
        node_lease_ttl: Duration::from_secs(3),
        lease_margin: Duration::from_millis(500),
        ..ControlSettings::new("sim")
    }
}

fn store(sink: Option<Arc<dyn SnapshotSink>>) -> StoreNodeSettings {
    StoreNodeSettings {
        request_timeout: Duration::from_secs(10),
        sink,
        // Copies are made explicitly, with `sync_sink`.
        sink_every: Duration::from_secs(3600),
        ..StoreNodeSettings::new(BUDGET)
    }
}

fn cache() -> CacheNodeSettings {
    CacheNodeSettings {
        partitions: PARTITIONS,
        failover_grace: Duration::from_millis(30),
        ..CacheNodeSettings::new(64 << 20)
    }
}

fn spec(kind: NamespaceKind, replicas: u8) -> NamespaceSpec {
    NamespaceSpec {
        replicas,
        replace_after: Duration::from_secs(4),
        ..NamespaceSpec::new(kind, 16 << 20)
    }
}

/// A fresh, empty sink directory for one test.
fn sink_dir(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("quorumfs-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Wait until every running node holds a node lease and knows every other, the control
/// group has three voters, and (with `store` or `cache`) every running node's budget is
/// recorded.
async fn ready(c: &SimCluster, store: bool, cache: bool) {
    let running: Vec<usize> = (0..c.len()).filter(|&i| c.is_running(i)).collect();
    let ok = c
        .wait_until(Duration::from_secs(90), |c| {
            c.converged(&running)
                && running.iter().all(|&i| c.control(i).node_lease_valid())
                && c.control_leaders()
                    .iter()
                    .any(|&l| c.control(l).status().voters.len() == 3.min(running.len()))
                && (!store
                    || running
                        .iter()
                        .all(|&i| c.store(i).table().budgets.len() >= running.len()))
                && (!cache
                    || running.iter().all(|&i| {
                        let t = c.cache(i).table();
                        t.partitions == PARTITIONS && t.budgets.len() >= running.len()
                    }))
        })
        .await;
    assert!(ok, "the cluster never became ready");
}

async fn cluster(
    nodes: usize,
    seed: u64,
    profile: Profile,
    sink: Option<Arc<dyn SnapshotSink>>,
    protos: BTreeMap<usize, ProtoRange>,
) -> SimCluster {
    let with_store = profile.contains(Extension::Kv) || profile.contains(Extension::Volumes);
    let with_cache = profile.contains(Extension::Cache);
    let c = SimCluster::start(ClusterOptions {
        nodes,
        seed,
        profile,
        control: Some(control()),
        store: with_store.then(|| store(sink)),
        cache: with_cache.then(cache),
        protos,
        ..ClusterOptions::default()
    })
    .await;
    ready(&c, with_store, with_cache).await;
    c
}

/// The node a control Raft id runs on.
fn node_with_id(c: &SimCluster, id: u64) -> usize {
    (0..c.len())
        .find(|&i| c.is_running(i) && c.control(i).id() == id)
        .expect("a node with that id")
}

/// The node a process runs on.
fn node_of(c: &SimCluster, process: &ProcessId) -> usize {
    (0..c.len())
        .find(|&i| c.node(i).gossip == process.addr)
        .expect("a simulated node")
}

/// The current control leader.
async fn control_leader(c: &SimCluster) -> usize {
    let mut found = None;
    let ok = c
        .wait_until(Duration::from_secs(30), |c| {
            found = c
                .control_leaders()
                .into_iter()
                .find(|&l| c.control(l).node_lease_valid());
            found.is_some()
        })
        .await;
    assert!(ok, "no control leader");
    found.unwrap()
}

// ---- Full restart ----

#[tokio::test(start_paused = true)]
async fn a_full_restart_restores_namespaces_from_the_sink() {
    let dir = sink_dir("full-restart");
    let sink: Arc<dyn SnapshotSink> = Arc::new(DirSink::new(&dir).unwrap());
    let profile = Profile::CORE.with(Extension::Kv).with(Extension::Volumes);
    let mut c = cluster(5, 101, profile, Some(sink.clone()), BTreeMap::new()).await;

    let ns = c
        .store(0)
        .create("config", NamespaceKind::Kv, spec(NamespaceKind::Kv, 3))
        .await
        .unwrap();
    let kv = Kv::new(ns).unwrap();
    let mut kept = BTreeMap::new();
    for i in 0..50u64 {
        let key = format!("k{i:02}");
        let version = kv
            .put(key.as_bytes(), Bytes::from(i.to_string()))
            .await
            .unwrap();
        kept.insert(key, (i.to_string(), version));
    }
    let ns = c
        .store(1)
        .create(
            "files",
            NamespaceKind::Volume,
            spec(NamespaceKind::Volume, 3),
        )
        .await
        .unwrap();
    let volume = Volume::new(ns).unwrap();
    let big = Bytes::from(vec![7u8; 6 << 20]);
    let file_version = volume.write("docs/big.bin", big.clone()).await.unwrap();

    // Each namespace's leader copies it; the other nodes have nothing to copy.
    for i in 0..c.len() {
        c.store(i).sync_sink().await;
    }
    assert_eq!(sink.list().unwrap(), ["config", "files"]);
    // Written after the last copy: lost in a full restart.
    let late = kv.put(b"late", Bytes::from("x")).await.unwrap();

    // Every process stops at once; then a new cluster starts on the same hosts.
    for i in 0..c.len() {
        c.kill(i);
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    c.restart_with(0, true).await;
    for i in 1..c.len() {
        c.restart(i).await;
    }
    ready(&c, true, false).await;
    assert!(c.store(0).table().namespaces.is_empty(), "a new cluster");

    let mut restored = c.store(2).restore_all().await.unwrap();
    restored.sort();
    assert_eq!(restored, ["config", "files"]);
    assert_eq!(
        c.store(3).restore_namespace("config").await.unwrap_err(),
        StoreError::Exists
    );
    assert_eq!(
        c.store(3).restore_namespace("never").await.unwrap_err(),
        StoreError::NotFound
    );
    // Restored on one replica each, then repaired back to three.
    let ok = c
        .wait_until(Duration::from_secs(60), |c| {
            let t = c.store(0).table();
            ["config", "files"].iter().all(|n| {
                t.namespaces
                    .get(*n)
                    .is_some_and(|r| r.voters.len() == 3 && r.change.is_none())
            })
        })
        .await;
    assert!(ok, "the restored namespaces never got their replicas back");

    // Every key as it was, at the same version; the late write is gone; versions go on
    // from the snapshot's.
    let kv = Kv::new(c.store(4).open("config", NamespaceKind::Kv).await.unwrap()).unwrap();
    for (key, (value, version)) in &kept {
        let entry = kv.get(key.as_bytes()).await.unwrap().expect("a kept key");
        assert_eq!(
            (entry.value, entry.version),
            (Bytes::from(value.clone()), *version)
        );
    }
    assert!(kv.get(b"late").await.unwrap().is_none());
    let last = kept.values().map(|(_, v)| *v).max().unwrap();
    let next = kv.put(b"after", Bytes::from("y")).await.unwrap();
    assert!(
        next > last && next.0 >= late.0.min(last.0 + 1),
        "{next:?} after {last:?}"
    );
    let volume = Volume::new(
        c.store(1)
            .open("files", NamespaceKind::Volume)
            .await
            .unwrap(),
    )
    .unwrap();
    let file = volume
        .read("docs/big.bin")
        .await
        .unwrap()
        .expect("the file");
    assert_eq!(file.version(), file_version);
    assert_eq!(file.to_bytes(), big);

    // A deleted namespace's copy goes too, so a later restart doesn't bring it back.
    c.store(0).delete("files").await.unwrap();
    assert_eq!(sink.list().unwrap(), ["config"]);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---- Control group recovery ----

/// Everything handed out under epoch 1 that must never be handed out again.
#[derive(Default)]
struct Issued {
    ids: BTreeSet<u64>,
    tokens: BTreeSet<u64>,
    replicas: BTreeSet<u64>,
    partition_epochs: BTreeSet<u64>,
}

impl Issued {
    /// Everything node `from` (the control leader) knows was handed out.
    fn collect(&mut self, c: &SimCluster, from: usize, store: bool, cache: bool) {
        self.ids.extend(
            c.control(from)
                .read(|s| s.core().ids.values().copied().collect::<Vec<_>>()),
        );
        if store {
            for record in c.store(from).table().namespaces.values() {
                self.replicas.extend(record.voters.keys().copied());
            }
        }
        if cache {
            let table = c.cache(from).table();
            self.partition_epochs
                .extend(table.table.iter().map(|p| p.epoch).filter(|e| *e > 0));
        }
    }
}

/// Lose two of the three control voters for good, while the third was cut off and missed
/// the last entries; recover from it; check that nothing handed out before is handed out
/// again, that every node rejoins, and that the extensions reconcile.
async fn control_recovery(profile: Profile, seed: u64) {
    let with_store = profile.contains(Extension::Kv);
    let with_cache = profile.contains(Extension::Cache);
    let mut c = cluster(7, seed, profile, None, BTreeMap::new()).await;
    let l = control_leader(&c).await;
    let voters: Vec<usize> = c
        .control(l)
        .status()
        .voters
        .iter()
        .map(|id| node_with_id(&c, *id))
        .collect();
    // The survivor is a voter that doesn't lead; the other two are lost.
    let s = *voters.iter().find(|&&v| v != l).unwrap();
    let lost: Vec<usize> = voters.iter().copied().filter(|&v| v != s).collect();
    let others: Vec<usize> = (0..c.len()).filter(|i| !voters.contains(i)).collect();
    let mut issued = Issued::default();

    // Before the cut: a lease, a namespace with at most one replica on a lost node, a
    // cache with entries.
    let first = c
        .control(others[0])
        .lead("app", Duration::from_secs(5))
        .await
        .unwrap();
    issued.tokens.insert(first.fencing_token());
    let mut early = None;
    if with_store {
        // Placement is deterministic: misplaced attempts stay until one fits, shifting
        // the load, then go.
        let mut misplaced = Vec::new();
        for n in 0..10 {
            let name = format!("early-{n}");
            let ns = c
                .store(others[0])
                .create(&name, NamespaceKind::Kv, spec(NamespaceKind::Kv, 3))
                .await
                .unwrap();
            let on_lost = ns
                .record()
                .voters
                .values()
                .filter(|p| lost.contains(&node_of(&c, p)))
                .count();
            if on_lost <= 1 {
                let kv = Kv::new(ns).unwrap();
                for i in 0..10u64 {
                    kv.put(format!("e{i}").as_bytes(), Bytes::from(i.to_string()))
                        .await
                        .unwrap();
                }
                early = Some(name);
                break;
            }
            misplaced.push(name);
        }
        assert!(
            early.is_some(),
            "no placement kept a majority off the lost nodes"
        );
        for name in misplaced {
            c.store(others[0]).delete(&name).await.unwrap();
        }
    }
    let cache_handle = if with_cache {
        let h = c
            .cache(others[0])
            .create(
                "c",
                CacheSpec {
                    replicas: 2,
                    ..CacheSpec::new(8 << 20)
                },
            )
            .await
            .unwrap();
        for i in 0..50u32 {
            h.put(format!("c{i}").as_bytes(), i.to_string())
                .await
                .unwrap();
        }
        Some(h)
    } else {
        None
    };

    // The survivor is cut off; the other two go on without it, briefly.
    let rest: Vec<usize> = (0..c.len()).filter(|&i| i != s).collect();
    c.partition(&[s], &rest);
    let ok = c
        .wait_until(Duration::from_secs(20), |c| {
            c.control_leaders()
                .iter()
                .any(|v| lost.contains(v) && c.control(*v).status().is_leader)
        })
        .await;
    assert!(ok, "the majority side never led");
    let k = *lost
        .iter()
        .find(|&&v| c.control(v).status().is_leader)
        .unwrap();
    let mut late = None;
    if with_store {
        // One replica, on a node that outlives the loss and isn't the survivor.
        let mut misplaced = Vec::new();
        for n in 0..10 {
            let name = format!("late-{n}");
            let ns = c
                .store(k)
                .create(&name, NamespaceKind::Kv, spec(NamespaceKind::Kv, 1))
                .await
                .unwrap();
            let host = node_of(&c, ns.record().voters.values().next().unwrap());
            if !voters.contains(&host) {
                let kv = Kv::new(ns).unwrap();
                for i in 0..5u64 {
                    kv.put(format!("l{i}").as_bytes(), Bytes::from(i.to_string()))
                        .await
                        .unwrap();
                }
                late = Some((name, host));
                break;
            }
            misplaced.push(name);
        }
        assert!(late.is_some(), "no placement of the late namespace fit");
        // Deleted while the survivor was cut off: it never hears of them.
        for name in misplaced {
            c.store(k).delete(&name).await.unwrap();
        }
    }
    let unknown = c
        .control(k)
        .lead("app2", Duration::from_secs(5))
        .await
        .unwrap();
    issued.tokens.insert(unknown.fencing_token());
    // The leader's own views catch up with its state.
    tokio::time::sleep(Duration::from_millis(500)).await;
    issued.collect(&c, k, with_store, with_cache);
    drop((first, unknown));

    // The two voters are lost for good; the survivor rejoins gossip.
    let dead: Vec<ProcessId> = lost.iter().map(|&v| c.id(v).process()).collect();
    for &v in &lost {
        c.kill(v);
    }
    c.heal();
    let ok = c
        .wait_until(Duration::from_secs(60), |c| {
            !c.membership(s)
                .members()
                .iter()
                .any(|m| dead.contains(&m.id.process()))
        })
        .await;
    assert!(ok, "gossip never saw the lost voters go");

    // Not while a named voter is alive, nor without naming enough of them.
    let partial = c.control(s).force_recover(&dead[..1]).await.unwrap_err();
    assert!(
        matches!(partial, ControlError::RecoveryRefused(_)),
        "{partial}"
    );
    let not_voter = c.control(others[0]).force_recover(&dead).await.unwrap_err();
    assert!(
        matches!(not_voter, ControlError::RecoveryRefused(_)),
        "{not_voter}"
    );

    let record = c.control(s).force_recover(&dead).await.unwrap();
    assert_eq!(record.cluster_epoch, 2);
    assert_eq!(c.control(s).id(), 2 << 48);
    // The survivor missed what happened while it was cut off.
    let (knows_app2, knows_late) = c.control(s).read(|st| {
        let late_known = late.as_ref().is_some_and(|(name, _)| {
            st.extension::<StoreState>(ExtId::STORE)
                .is_some_and(|x| x.table().namespaces.contains_key(name))
        });
        (st.lease("app2").is_some(), late_known)
    });
    assert!(
        !knows_app2 && !knows_late,
        "the survivor didn't miss anything"
    );

    // Every node rejoins under epoch 2, and repair brings the group back to three voters.
    let running: Vec<usize> = (0..c.len()).filter(|&i| c.is_running(i)).collect();
    let ok = c
        .wait_until(Duration::from_secs(90), |c| {
            running.iter().all(|&i| id_epoch(c.control(i).id()) == 2)
                && running.iter().all(|&i| c.control(i).node_lease_valid())
                && c.control_leaders()
                    .iter()
                    .any(|&l| c.control(l).status().voters.len() == 3)
        })
        .await;
    assert!(ok, "the nodes never rejoined the recovered control group");
    ready(&c, with_store, with_cache).await;
    let l = control_leader(&c).await;
    let (ids, recoveries, evicted) = c.control(l).read(|s| {
        (
            s.core().ids.clone(),
            s.core().recoveries.len(),
            s.core().evicted.clone(),
        )
    });
    assert_eq!(recoveries, 1);
    assert!(dead.iter().all(|p| evicted.contains(p)));
    for (process, id) in &ids {
        if running.iter().any(|&i| c.id(i).process() == *process) {
            assert_eq!(id_epoch(*id), 2, "{process} kept an epoch-1 id");
            assert!(!issued.ids.contains(id), "id {id} reused");
        }
    }

    // A lease the survivor never heard of is granted again only after the hold, with a
    // token above every earlier one.
    let again = c
        .control(others[1])
        .lead("app2", Duration::from_secs(5))
        .await
        .unwrap();
    let token = again.fencing_token();
    assert_eq!(id_epoch(token), 2);
    assert!(
        issued.tokens.iter().all(|t| token > *t),
        "token {token} reused or lower"
    );

    if let Some((name, host)) = late {
        // The record the survivor missed comes back from the node hosting it, data and
        // all.
        let ok = c
            .wait_until(Duration::from_secs(60), |c| {
                c.store(s).table().namespaces.contains_key(&name)
            })
            .await;
        assert!(ok, "{name}'s record was never restored");
        let kv = Kv::new(
            c.store(others[1])
                .open(&name, NamespaceKind::Kv)
                .await
                .unwrap(),
        )
        .unwrap();
        for i in 0..5u64 {
            let entry = kv.get(format!("l{i}").as_bytes()).await.unwrap();
            assert_eq!(entry.map(|e| e.value), Some(Bytes::from(i.to_string())));
        }
        kv.put(b"after", Bytes::from("1")).await.unwrap();
        assert!(c.store(host).table().namespaces.contains_key(&name));
        // Placements deleted before the loss stay deleted.
        let table = c.store(s).table();
        let names: Vec<&String> = table.namespaces.keys().collect();
        assert_eq!(names.len(), 2, "{names:?}");
    }
    if let Some(name) = early {
        // Repaired back to three replicas, with replica ids of the new epoch.
        let ok = c
            .wait_until(Duration::from_secs(60), |c| {
                c.store(s).table().namespaces.get(&name).is_some_and(|r| {
                    r.voters.len() == 3
                        && r.change.is_none()
                        && r.voters.values().all(|p| !dead.contains(p))
                })
            })
            .await;
        assert!(ok, "{name} was never repaired");
        let record = c.store(s).table().namespaces[&name].clone();
        for id in record.voters.keys() {
            assert!(
                issued.replicas.contains(id) || id_epoch(*id) == 2,
                "replica id {id}"
            );
        }
        let kv = Kv::new(
            c.store(others[2])
                .open(&name, NamespaceKind::Kv)
                .await
                .unwrap(),
        )
        .unwrap();
        leader(&c, record.id).await;
        for i in 0..10u64 {
            let entry = kv.get(format!("e{i}").as_bytes()).await.unwrap();
            assert_eq!(entry.map(|e| e.value), Some(Bytes::from(i.to_string())));
        }
    }
    if let Some(h) = cache_handle {
        // Every partition starts a new lineage under epoch 2; the cache works again.
        let ok = c
            .wait_until(Duration::from_secs(60), |c| {
                let t = c.cache(s).table();
                t.table.iter().all(|p| {
                    !p.copies.is_empty()
                        && id_epoch(p.epoch) == 2
                        && id_epoch(p.lineage) == 2
                        && p.copies.iter().all(|q| !dead.contains(q))
                })
            })
            .await;
        assert!(ok, "the partition table never moved to the new epoch");
        let t = c.cache(s).table();
        assert!(
            t.table
                .iter()
                .all(|p| issued.partition_epochs.iter().all(|e| p.epoch > *e)),
            "a partition epoch went back"
        );
        let mut wrote = 0;
        for i in 0..50u32 {
            let key = format!("n{i}");
            for _ in 0..50 {
                if h.put(key.as_bytes(), "v").await.is_ok() {
                    wrote += 1;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        assert_eq!(wrote, 50);
        let h = c.cache(others[2]).open("c").await.unwrap();
        for i in 0..50u32 {
            let got = h.get(format!("n{i}").as_bytes()).await.unwrap();
            assert_eq!(got.map(|e| e.value), Some(Bytes::from("v")));
        }
    }

    // A lost voter's host starts a new process: it joins under the new epoch.
    c.restart(lost[0]).await;
    let ok = c
        .wait_until(Duration::from_secs(60), |c| {
            id_epoch(c.control(lost[0]).id()) == 2 && c.control(lost[0]).node_lease_valid()
        })
        .await;
    assert!(ok, "a new process never joined");
}

#[tokio::test(start_paused = true)]
async fn control_recovery_in_the_core_profile() {
    control_recovery(Profile::CORE, 201).await;
}

#[tokio::test(start_paused = true)]
async fn control_recovery_with_the_store() {
    control_recovery(Profile::CORE.with(Extension::Kv), 202).await;
}

#[tokio::test(start_paused = true)]
async fn control_recovery_with_the_cache() {
    control_recovery(Profile::CORE.with(Extension::Cache), 203).await;
}

#[tokio::test(start_paused = true)]
async fn control_recovery_with_every_extension() {
    control_recovery(
        Profile::CORE
            .with(Extension::Kv)
            .with(Extension::Volumes)
            .with(Extension::Cache),
        204,
    )
    .await;
}

// ---- Mixed versions and rolling upgrades ----

/// The active protocol version, as the control leader sees it.
async fn active_proto(c: &SimCluster) -> u16 {
    let l = control_leader(c).await;
    c.control(l).active_proto()
}

#[tokio::test(start_paused = true)]
async fn a_mixed_version_cluster_passes_the_chaos_suite_then_upgrades_node_by_node() {
    // Nodes 0 to 2 run version N, 3 and 4 version N+1; node 0 bootstraps.
    let protos = (0..3).map(|i| (i, OLD)).collect();
    let mut c = cluster(5, 301, Profile::CORE.with(Extension::Kv), None, protos).await;
    assert_eq!(active_proto(&c).await, 1);

    let ns = c
        .store(3)
        .create("lin", NamespaceKind::Kv, spec(NamespaceKind::Kv, 3))
        .await
        .unwrap();
    let id = ns.record().id;
    leader(&c, id).await;
    // Clients on both versions; faults on both.
    let (calls, clients) = lin::start_clients(&c, &[0, 3, 1], "lin").await;
    lin::faults(&mut c, id, [2, 3, 4]).await;
    let (reads, writes) = lin::finish(&calls, &clients);
    assert!(reads >= 500, "only {reads} reads checked");
    assert!(writes >= 300, "only {writes} writes acknowledged");
    // Every node speaks 1; nobody moved past it.
    assert_eq!(active_proto(&c).await, 1);

    // Upgrade one node at a time, each once the cluster is healthy again. The version
    // stays at 1 while any node of version N is a member.
    for i in 0..3 {
        c.set_proto(i, ProtoRange::CURRENT);
        c.restart(i).await;
        ready(&c, true, false).await;
        let ok = c
            .wait_until(Duration::from_secs(60), |c| {
                let live: Vec<ProcessId> = (0..c.len())
                    .filter(|&i| c.is_running(i))
                    .map(|i| c.id(i).process())
                    .collect();
                c.store(0).table().namespaces.get("lin").is_some_and(|r| {
                    r.voters.len() == 3
                        && r.change.is_none()
                        && r.voters.values().all(|p| live.contains(p))
                })
            })
            .await;
        assert!(ok, "the namespace never got its replicas back");
        leader(&c, id).await;
        if i < 2 {
            assert_eq!(active_proto(&c).await, 1, "raised with old nodes left");
        }
    }
    let ok = c
        .wait_until(Duration::from_secs(30), |c| {
            c.control_leaders()
                .iter()
                .any(|&l| c.control(l).active_proto() == ProtoRange::CURRENT.max)
        })
        .await;
    assert!(ok, "the protocol was never raised after the last upgrade");

    // The data survived the upgrade, and the namespace takes writes and reads.
    let kv = Kv::new(c.store(1).open("lin", NamespaceKind::Kv).await.unwrap()).unwrap();
    let v = kv.put(b"upgraded", Bytes::from("yes")).await.unwrap();
    assert_eq!(kv.get(b"upgraded").await.unwrap().unwrap().version, v);

    // A node of version N can't join any more: it doesn't speak the active version.
    c.set_proto(1, OLD);
    let refused = c.try_restart(1).await.unwrap_err();
    assert!(matches!(refused, ControlError::Rejected(_)), "{refused}");
    c.set_proto(1, ProtoRange::CURRENT);
    c.restart(1).await;
    ready(&c, true, false).await;
    assert_eq!(active_proto(&c).await, ProtoRange::CURRENT.max);
}

/// The version negotiation in every profile: a cluster with an older node stays at the
/// older version; once that node is gone the version rises, and it can't come back.
#[tokio::test(start_paused = true)]
async fn mixed_versions_negotiate_in_every_profile() {
    let profiles = [
        Profile::CORE,
        Profile::CORE.with(Extension::Cache),
        Profile::CORE.with(Extension::Kv).with(Extension::Volumes),
    ];
    for (n, profile) in profiles.into_iter().enumerate() {
        let protos = BTreeMap::from([(0, OLD)]);
        let mut c = cluster(4, 400 + n as u64, profile, None, protos).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(active_proto(&c).await, 1, "{profile}");
        // Recovery needs protocol 2.
        let l = control_leader(&c).await;
        let voter = c
            .control(l)
            .status()
            .voters
            .iter()
            .map(|id| node_with_id(&c, *id))
            .find(|&v| v != l)
            .unwrap();
        let refused = c.control(voter).force_recover(&[]).await.unwrap_err();
        assert!(
            matches!(refused, ControlError::RecoveryRefused(_)),
            "{refused}"
        );

        c.kill(0);
        let ok = c
            .wait_until(Duration::from_secs(60), |c| {
                c.control_leaders()
                    .iter()
                    .any(|&l| c.control(l).active_proto() == ProtoRange::CURRENT.max)
            })
            .await;
        assert!(ok, "{profile}: never raised once the old node left");
        let refused = c.try_restart(0).await.unwrap_err();
        assert!(
            matches!(refused, ControlError::Rejected(_)),
            "{profile}: {refused}"
        );
        c.set_proto(0, ProtoRange::CURRENT);
        c.restart(0).await;
        let with_store = profile.contains(Extension::Kv);
        ready(&c, with_store, profile.contains(Extension::Cache)).await;
    }
}
