//! Milestone M9 exit tests: volumes in a simulated cluster.
//!
//! All under paused tokio time. Nodes live in zones `i % 3`; node 0 bootstraps.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Buf, Bytes};
use quorumfs_control::ControlSettings;
use quorumfs_kv::Kv;
use quorumfs_membership::{Extension, Profile};
use quorumfs_store::{Namespace, NamespaceKind, NamespaceSpec, StoreError, StoreNodeSettings};
use quorumfs_testkit::{ClusterOptions, SimCluster, SimTransport};
use quorumfs_volume::{FsEvent, Volume, VolumeError, volume_spec};
use tokio::time::Instant;

fn control() -> ControlSettings {
    ControlSettings {
        replace_after: Duration::from_secs(5),
        node_lease_ttl: Duration::from_secs(3),
        lease_margin: Duration::from_millis(500),
        ..ControlSettings::new("sim")
    }
}

async fn cluster(nodes: usize, seed: u64, profile: Profile, budget: u64) -> SimCluster {
    let c = SimCluster::start(ClusterOptions {
        nodes,
        seed,
        profile,
        control: Some(control()),
        store: Some(StoreNodeSettings {
            request_timeout: Duration::from_secs(10),
            ..StoreNodeSettings::new(budget)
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

fn both() -> Profile {
    Profile::CORE.with(Extension::Kv).with(Extension::Volumes)
}

fn spec(max_bytes: u64) -> NamespaceSpec {
    NamespaceSpec {
        replace_after: Duration::from_secs(4),
        ..volume_spec(max_bytes)
    }
}

async fn open(c: &SimCluster, node: usize, name: &str) -> Namespace<SimTransport> {
    c.store(node)
        .open(name, NamespaceKind::Volume)
        .await
        .unwrap()
}

async fn volume(c: &SimCluster, node: usize, name: &str) -> Volume<SimTransport> {
    Volume::new(open(c, node, name).await).unwrap()
}

/// Wait until a replica of `id` leads its group.
async fn leader(c: &SimCluster, id: u64) -> usize {
    let mut found = None;
    let ok = c
        .wait_until(Duration::from_secs(30), |c| {
            found =
                (0..c.len()).find(|&i| c.is_running(i) && !c.is_paused(i) && c.store(i).leads(id));
            found.is_some()
        })
        .await;
    assert!(ok, "namespace {id} never elected a leader");
    found.unwrap()
}

// ---- Profiles and budgets ----

#[tokio::test(start_paused = true)]
async fn each_kind_needs_its_extension_and_both_share_one_budget() {
    // Without volumes, a volume is refused; without KV, a KV namespace is.
    let kv_only = cluster(3, 91, Profile::CORE.with(Extension::Kv), 256 << 20).await;
    let refused = kv_only
        .store(1)
        .create("files", NamespaceKind::Volume, spec(1 << 20))
        .await;
    assert_eq!(refused.err(), Some(StoreError::NotEnabled));
    drop(kv_only);
    let volumes_only = cluster(3, 92, Profile::CORE.with(Extension::Volumes), 256 << 20).await;
    let refused = volumes_only
        .store(1)
        .create(
            "config",
            NamespaceKind::Kv,
            NamespaceSpec::new(NamespaceKind::Kv, 1 << 20),
        )
        .await;
    assert_eq!(refused.err(), Some(StoreError::NotEnabled));
    drop(volumes_only);

    // With both, they coexist and draw on one budget. Each namespace here reserves 32 MiB
    // (16 MiB of data, 16 MiB of log) plus 16 MiB of snapshot headroom per node: a 90 MiB
    // budget takes two of them, whatever their kinds.
    let c = cluster(3, 93, both(), 90 << 20).await;
    let kv_spec = NamespaceSpec {
        max_log_bytes: 16 << 20,
        ..NamespaceSpec::new(NamespaceKind::Kv, 16 << 20)
    };
    let vol_spec = NamespaceSpec {
        max_log_bytes: 16 << 20,
        ..spec(16 << 20)
    };
    let config = c
        .store(0)
        .create("config", NamespaceKind::Kv, kv_spec.clone())
        .await
        .unwrap();
    let files = c
        .store(1)
        .create("files", NamespaceKind::Volume, vol_spec.clone())
        .await
        .unwrap();
    // One name space for both kinds.
    let clash = c
        .store(2)
        .create("files", NamespaceKind::Kv, kv_spec.clone())
        .await;
    assert_eq!(clash.err(), Some(StoreError::ConfigMismatch));
    let wrong = c.store(2).open("config", NamespaceKind::Volume).await;
    assert_eq!(wrong.err(), Some(StoreError::ConfigMismatch));
    // No room for a third, of either kind.
    for (kind, spec) in [
        (NamespaceKind::Kv, kv_spec.clone()),
        (NamespaceKind::Volume, vol_spec.clone()),
    ] {
        let full = c.store(0).create("third", kind, spec).await;
        assert_eq!(full.err(), Some(StoreError::NotEnoughReplicas), "{kind:?}");
    }
    // Both work side by side.
    leader(&c, config.record().id).await;
    leader(&c, files.record().id).await;
    let kv = Kv::new(config).unwrap();
    let vol = Volume::new(files).unwrap();
    kv.put(b"a", Bytes::from("1")).await.unwrap();
    vol.write("a", Bytes::from("2")).await.unwrap();
    assert_eq!(kv.get(b"a").await.unwrap().unwrap().value, Bytes::from("1"));
    assert_eq!(
        vol.read("a").await.unwrap().unwrap().to_bytes(),
        Bytes::from("2")
    );
    // Deleting the KV namespace frees room for another volume.
    c.store(0).delete("config").await.unwrap();
    c.store(2)
        .create("more-files", NamespaceKind::Volume, vol_spec)
        .await
        .unwrap();
}

// ---- The file API ----

#[tokio::test(start_paused = true)]
async fn files_are_written_renamed_listed_watched_and_read_in_pieces() {
    let c = cluster(3, 94, both(), 256 << 20).await;
    let ns = c
        .store(0)
        .create("files", NamespaceKind::Volume, spec(64 << 20))
        .await
        .unwrap();
    leader(&c, ns.record().id).await;
    let vol = volume(&c, 1, "files").await;
    let mut watch = vol.watch("users/").await.unwrap();

    let v1 = vol.write("users/42.json", Bytes::from("{}")).await.unwrap();
    assert_eq!(
        vol.write_if("users/42.json", None, Bytes::from("x")).await,
        Err(VolumeError::VersionMismatch { current: v1 })
    );
    let v2 = vol
        .write_if("users/42.json", Some(v1), Bytes::from("{\"n\":1}"))
        .await
        .unwrap();
    vol.write("users/7.json", Bytes::from("{}")).await.unwrap();
    vol.append("log/today", Bytes::from("a\n")).await.unwrap();
    vol.append("log/today", Bytes::from("b\n")).await.unwrap();
    let moved = vol.rename("users/7.json", "users/8.json").await.unwrap();
    assert_eq!(
        vol.rename("users/7.json", "users/9.json").await,
        Err(VolumeError::NotFound)
    );
    assert_eq!(
        vol.read("log/today").await.unwrap().unwrap().to_bytes(),
        Bytes::from("a\nb\n")
    );
    assert_eq!(vol.read("users/7.json").await.unwrap(), None);
    let content = vol.read("users/8.json").await.unwrap().unwrap();
    assert_eq!(content.version(), moved);
    assert_eq!(
        vol.list("").await.unwrap(),
        ["log/today", "users/42.json", "users/8.json"]
    );
    assert_eq!(
        vol.list("users/").await.unwrap(),
        ["users/42.json", "users/8.json"]
    );
    assert!(vol.delete("users/42.json").await.unwrap() > v2);
    assert_eq!(
        vol.delete("users/42.json").await.unwrap(),
        quorumfs_volume::Version::ABSENT
    );

    // Path rules, checked before sending.
    for bad in ["/abs", "a//b", "a/../b", "dir/", ""] {
        assert_eq!(
            vol.write(bad, Bytes::from("x")).await,
            Err(VolumeError::InvalidPath),
            "{bad:?}"
        );
    }
    assert_eq!(vol.list("//").await, Err(VolumeError::InvalidPath));

    // The watch saw the changes under its prefix, in order.
    let mut seen = Vec::new();
    while seen.len() < 6 {
        seen.push(watch.next().await.unwrap());
    }
    let summary: Vec<(String, bool)> = seen
        .iter()
        .map(|e| match e {
            FsEvent::Written { path, .. } => (path.clone(), true),
            FsEvent::Deleted { path, .. } => (path.clone(), false),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    let want: Vec<(String, bool)> = [
        ("users/42.json", true),
        ("users/42.json", true),
        ("users/7.json", true),
        ("users/7.json", false),
        ("users/8.json", true),
        ("users/42.json", false),
    ]
    .into_iter()
    .map(|(p, w)| (p.to_owned(), w))
    .collect();
    assert_eq!(summary, want);
    assert!(seen.windows(2).all(|w| w[0].revision() <= w[1].revision()));

    // A file larger than one message is built by appends and read back in pieces, all of
    // one version.
    let piece = vec![7u8; 6 << 20];
    for _ in 0..3 {
        vol.append("big/blob", Bytes::from(piece.clone()))
            .await
            .unwrap();
    }
    let mut big = vol.read("big/blob").await.unwrap().unwrap();
    assert_eq!(big.len(), 18 << 20);
    assert_eq!(big.remaining(), 18 << 20);
    let mut sum = 0u64;
    while big.has_remaining() {
        let chunk = big.chunk();
        sum += chunk.iter().map(|b| u64::from(*b)).sum::<u64>();
        let n = chunk.len();
        big.advance(n);
    }
    assert_eq!(sum, 7 * (18 << 20));
}

// ---- Linearizability ----

/// One observation of one path at a revision: the version seen, 0 if absent.
#[derive(Clone, Debug)]
struct Seen {
    path: usize,
    version: u64,
    /// The value, for reads (lists see only versions).
    value: Option<u64>,
}

#[derive(Clone, Debug)]
enum Kind {
    /// A write of a unique value: its version if acknowledged.
    Write {
        path: usize,
        value: u64,
        version: Option<u64>,
    },
    /// A read of one path, or a listing of the whole volume, at a revision.
    Observe { seen: Vec<Seen>, revision: u64 },
}

#[derive(Clone, Debug)]
struct Call {
    inv: Instant,
    resp: Option<Instant>,
    kind: Kind,
}

const PATHS: usize = 6;

fn path_name(p: usize) -> String {
    format!("dir{}/file{p}", p % 2)
}

/// Check a whole-volume history against one order, revisions: each value has one
/// version, each observation at revision `r` of version `v` has `v <= r` and misses no
/// write to its path with a version in `(v, r]`, a read sees only a write that had
/// started, and a call that ended before another started has no higher revision (a lower
/// one, if the other is a write). Returns the observations checked.
fn check(calls: &[Call]) -> usize {
    let mut version_of: HashMap<(usize, u64), u64> = HashMap::new();
    let mut started: HashMap<(usize, u64), Instant> = HashMap::new();
    for c in calls {
        if let Kind::Write {
            path,
            value,
            version,
        } = c.kind
        {
            started.insert((path, value), c.inv);
            if let Some(v) = version {
                version_of.insert((path, value), v);
            }
        }
    }
    // Reads tell the versions of writes that timed out.
    for c in calls {
        if let (Kind::Observe { seen, .. }, Some(_)) = (&c.kind, c.resp) {
            for s in seen.iter().filter(|s| s.version > 0) {
                if let Some(value) = s.value {
                    let v = *version_of.entry((s.path, value)).or_insert(s.version);
                    assert_eq!(
                        v, s.version,
                        "path {}: value {value} has two versions",
                        s.path
                    );
                }
            }
        }
    }
    let mut value_at: HashMap<(usize, u64), u64> = HashMap::new();
    let mut writes: BTreeMap<usize, BTreeSet<u64>> = BTreeMap::new();
    for ((path, value), version) in &version_of {
        writes.entry(*path).or_default().insert(*version);
        let w = *value_at.entry((*path, *version)).or_insert(*value);
        assert_eq!(w, *value, "path {path}: version {version} has two values");
    }
    let mut points = Vec::new();
    let mut checked = 0;
    for c in calls {
        match &c.kind {
            Kind::Write { path, value, .. } => {
                if let Some(v) = version_of.get(&(*path, *value)) {
                    points.push((c.inv, c.resp, *v, true));
                }
            }
            Kind::Observe { seen, revision } => {
                let Some(resp) = c.resp else { continue };
                for s in seen {
                    assert!(s.version <= *revision, "{s:?} at {revision}");
                    if let Some(value) = s.value.filter(|_| s.version > 0) {
                        let began = started
                            .get(&(s.path, value))
                            .expect("a read saw an unwritten value");
                        assert!(
                            *began < resp,
                            "path {}: read {value} before its write",
                            s.path
                        );
                    }
                    if s.version < *revision
                        && let Some(w) = writes
                            .get(&s.path)
                            .and_then(|w| w.range(s.version + 1..=*revision).next())
                    {
                        panic!(
                            "path {}: version {} seen at revision {revision}, missing the write at {w}",
                            s.path, s.version
                        );
                    }
                    checked += 1;
                }
                points.push((c.inv, Some(resp), *revision, false));
            }
        }
    }
    for a in &points {
        let Some(a_end) = a.1 else { continue };
        for b in points.iter().filter(|b| a_end < b.0) {
            let ok = if b.3 { a.2 < b.2 } else { a.2 <= b.2 };
            assert!(
                ok,
                "revision {} (ended {a_end:?}) then {} (started {:?})",
                a.2, b.2, b.0
            );
        }
    }
    checked
}

/// Read one path at a revision.
async fn observe_one(ns: &Namespace<SimTransport>, path: usize) -> Result<Kind, StoreError> {
    let (found, revision) = ns
        .read(
            path_name(path).as_bytes(),
            quorumfs_store::ReadMode::Linearizable,
        )
        .await?;
    let seen = match found {
        Some(f) => Seen {
            path,
            version: f.version.0,
            value: Some(std::str::from_utf8(&f.to_bytes()).unwrap().parse().unwrap()),
        },
        None => Seen {
            path,
            version: 0,
            value: None,
        },
    };
    Ok(Kind::Observe {
        seen: vec![seen],
        revision,
    })
}

/// List the whole volume, in one page, at a revision.
async fn observe_all(ns: &Namespace<SimTransport>) -> Result<Kind, StoreError> {
    let page = ns
        .list(b"", None, 100, quorumfs_store::ReadMode::Linearizable)
        .await?;
    let listed: HashMap<String, u64> = page
        .keys
        .iter()
        .map(|k| (String::from_utf8(k.key.to_vec()).unwrap(), k.version.0))
        .collect();
    Ok(Kind::Observe {
        seen: (0..PATHS)
            .map(|p| Seen {
                path: p,
                version: listed.get(&path_name(p)).copied().unwrap_or(0),
                value: None,
            })
            .collect(),
        revision: page.revision,
    })
}

#[tokio::test(start_paused = true)]
async fn whole_volume_histories_are_linearizable_under_faults() {
    let mut c = cluster(5, 95, both(), 256 << 20).await;
    let ns = c
        .store(0)
        .create("lin", NamespaceKind::Volume, spec(16 << 20))
        .await
        .unwrap();
    leader(&c, ns.record().id).await;

    let calls: Arc<Mutex<Vec<Call>>> = Default::default();
    let mut clients = Vec::new();
    // Clients on nodes 0, 1 and 2; faults on 2, 3 and 4.
    for task in 0..9u64 {
        let ns = open(&c, (task % 3) as usize, "lin").await;
        let calls = calls.clone();
        clients.push(tokio::spawn(async move {
            let vol = Volume::new(ns.clone()).unwrap();
            let mut rng = task.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            for n in 0u64..u64::MAX {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let path = (rng % PATHS as u64) as usize;
                let value = task * 1_000_000 + n;
                let roll = rng % 10;
                let kind = if roll < 4 {
                    Kind::Write {
                        path,
                        value,
                        version: None,
                    }
                } else {
                    Kind::Observe {
                        seen: Vec::new(),
                        revision: 0,
                    }
                };
                // In the history from the start, as unfinished: the client may be stopped
                // mid-call, and a read may still have seen its write.
                let slot = {
                    let mut calls = calls.lock().unwrap();
                    calls.push(Call {
                        inv: Instant::now(),
                        resp: None,
                        kind,
                    });
                    calls.len() - 1
                };
                let done = match roll {
                    0..=3 => vol
                        .write(&path_name(path), Bytes::from(value.to_string()))
                        .await
                        .map(|v| Kind::Write {
                            path,
                            value,
                            version: Some(v.0),
                        }),
                    4..=7 => observe_one(&ns, path).await,
                    _ => observe_all(&ns).await,
                };
                match done {
                    Ok(kind) => {
                        let mut calls = calls.lock().unwrap();
                        calls[slot].resp = Some(Instant::now());
                        calls[slot].kind = kind;
                    }
                    Err(VolumeError::Shutdown) => return,
                    // A timed-out write may have happened; a timed-out read says nothing.
                    Err(e) => assert_eq!(e, VolumeError::Timeout),
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        }));
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    // A paused node past its node lease, then resumed.
    c.pause(2);
    tokio::time::sleep(Duration::from_secs(6)).await;
    c.resume(2);
    tokio::time::sleep(Duration::from_secs(3)).await;
    // The leader pauses past an election.
    let first = leader(&c, ns.record().id).await;
    c.pause(first);
    tokio::time::sleep(Duration::from_secs(3)).await;
    c.resume(first);
    tokio::time::sleep(Duration::from_secs(3)).await;
    // A crash and a restart.
    c.kill(3);
    tokio::time::sleep(Duration::from_secs(6)).await;
    c.restart(3).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    // A node cut off from everyone.
    let others: Vec<usize> = (0..5).filter(|&i| i != 4).collect();
    c.partition(&[4], &others);
    tokio::time::sleep(Duration::from_secs(6)).await;
    c.heal();
    tokio::time::sleep(Duration::from_secs(6)).await;
    for client in &clients {
        client.abort();
    }
    let calls = calls.lock().unwrap().clone();
    let writes = calls
        .iter()
        .filter(|c| {
            matches!(
                c.kind,
                Kind::Write {
                    version: Some(_),
                    ..
                }
            )
        })
        .count();
    let lists = calls
        .iter()
        .filter(|c| {
            c.resp.is_some() && matches!(&c.kind, Kind::Observe { seen, .. } if seen.len() == PATHS)
        })
        .count();
    let checked = check(&calls);
    assert!(writes >= 300, "only {writes} writes acknowledged");
    assert!(lists >= 50, "only {lists} listings");
    assert!(checked >= 1000, "only {checked} observations checked");
}
