//! The KV chaos suite, shared by test files: clients writing and reading a namespace
//! while nodes pause, crash, restart and get cut off, and a check that the history is
//! linearizable.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_kv::{Kv, KvError, ReadMode, Version};
use quorumfs_store::NamespaceKind;
use quorumfs_testkit::SimCluster;
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// Wait until a replica of `id` leads its group; return its node.
pub(crate) async fn leader(c: &SimCluster, id: u64) -> usize {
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

// ---- Linearizability ----

/// One call in a KV history. Keys are never deleted, and every write puts a unique value.
#[derive(Clone, Debug)]
pub(crate) struct Call {
    pub(crate) key: usize,
    pub(crate) inv: Instant,
    /// `None` if it never returned, or timed out.
    pub(crate) resp: Option<Instant>,
    pub(crate) kind: Kind,
}

#[derive(Clone, Debug)]
pub(crate) enum Kind {
    /// A put or a successful `put_if` of a unique value: its version if acknowledged.
    Write { value: u64, version: Option<u64> },
    /// A linearizable read: what it saw, and the revision it read at.
    Read {
        seen: Option<(u64, u64)>,
        revision: u64,
    },
}

/// Check a namespace history against one total order: revisions. Every value has one
/// version; a read at revision `r` that saw version `v` has `v <= r`, and no write to the
/// key has a version in `(v, r]`; and whenever one call finished before another started,
/// the later one's revision is no lower (higher for a write). Returns the reads checked.
pub(crate) fn check_linearizable(calls: &[Call]) -> usize {
    let mut version_of: HashMap<(usize, u64), u64> = HashMap::new();
    let mut value_at: HashMap<(usize, u64), u64> = HashMap::new();
    let mut started: HashMap<(usize, u64), Instant> = HashMap::new();
    let mut note = |key: usize, value: u64, version: u64| {
        let v = *version_of.entry((key, value)).or_insert(version);
        assert_eq!(v, version, "key {key}: value {value} has two versions");
        let w = *value_at.entry((key, version)).or_insert(value);
        assert_eq!(w, value, "key {key}: version {version} has two values");
    };
    for c in calls {
        match c.kind {
            Kind::Write { value, version } => {
                started.insert((c.key, value), c.inv);
                if let Some(v) = version {
                    note(c.key, value, v);
                }
            }
            Kind::Read {
                seen: Some((value, v)),
                ..
            } => note(c.key, value, v),
            Kind::Read { seen: None, .. } => {}
        }
    }
    // Every write's known version, per key.
    let mut writes: BTreeMap<usize, BTreeSet<u64>> = BTreeMap::new();
    for ((key, _), version) in &version_of {
        writes.entry(*key).or_default().insert(*version);
    }
    // (start, end, revision, is a write) for every call whose revision is known.
    let mut points = Vec::new();
    let mut reads = 0;
    for c in calls {
        match c.kind {
            Kind::Write { value, .. } => {
                if let Some(v) = version_of.get(&(c.key, value)) {
                    points.push((c.inv, c.resp, *v, true));
                }
            }
            Kind::Read { seen, revision } => {
                let Some(resp) = c.resp else { continue };
                let v = seen.map_or(0, |(value, v)| {
                    let began = started
                        .get(&(c.key, value))
                        .expect("a read saw an unwritten value");
                    assert!(
                        *began < resp,
                        "key {}: read {value} before its write",
                        c.key
                    );
                    v
                });
                assert!(
                    v <= revision,
                    "key {}: version {v} read at {revision}",
                    c.key
                );
                if let Some(w) = writes
                    .get(&c.key)
                    .filter(|_| v < revision)
                    .and_then(|w| w.range(v + 1..=revision).next())
                {
                    panic!(
                        "key {}: a read at {revision} saw version {v}, missing the write at {w}",
                        c.key
                    );
                }
                points.push((c.inv, Some(resp), revision, false));
                reads += 1;
            }
        }
    }
    points.sort_by_key(|p| p.0);
    for a in &points {
        let Some(a_end) = a.1 else { continue };
        for b in points.iter().filter(|b| a_end < b.0) {
            let ok = if b.3 { a.2 < b.2 } else { a.2 <= b.2 };
            assert!(
                ok,
                "revision {} (ended {a_end:?}) then revision {} (started {:?})",
                a.2, b.2, b.0
            );
        }
    }
    reads
}

/// The shared history of every client's calls.
pub(crate) type Calls = Arc<Mutex<Vec<Call>>>;

/// Start nine clients of namespace `name`, on `nodes` in turn, each writing and reading
/// four keys until aborted.
pub(crate) async fn start_clients(
    c: &SimCluster,
    nodes: &[usize],
    name: &str,
) -> (Calls, Vec<JoinHandle<()>>) {
    let calls: Arc<Mutex<Vec<Call>>> = Default::default();
    let mut clients = Vec::new();
    // Clients on nodes 0, 1 and 2; faults on 2, 3 and 4.
    for task in 0..9u64 {
        let ns = c
            .store(nodes[task as usize % nodes.len()])
            .open(name, NamespaceKind::Kv)
            .await
            .unwrap();
        let calls = calls.clone();
        clients.push(tokio::spawn(async move {
            let kv = Kv::new(ns.clone()).unwrap();
            let mut rng = task.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            // The last version this client saw of each key, for its put_if calls.
            let mut last: HashMap<usize, Version> = HashMap::new();
            for n in 0u64..u64::MAX {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let key = (rng % 4) as usize;
                let name = format!("lin/{key}");
                let value = task * 1_000_000 + n;
                let roll = rng % 10;
                let inv = Instant::now();
                let kind = if roll < 4 {
                    Kind::Write {
                        value,
                        version: None,
                    }
                } else {
                    Kind::Read {
                        seen: None,
                        revision: 0,
                    }
                };
                // In the history from the start, as unfinished: the client may be stopped
                // mid-call, and a read may still have seen its write.
                let slot = {
                    let mut calls = calls.lock().unwrap();
                    calls.push(Call {
                        key,
                        inv,
                        resp: None,
                        kind,
                    });
                    calls.len() - 1
                };
                let done = match roll {
                    0..=1 => kv
                        .put(name.as_bytes(), Bytes::from(value.to_string()))
                        .await
                        .map(|v| Kind::Write {
                            value,
                            version: Some(v.0),
                        }),
                    2..=3 => {
                        let expected = last.get(&key).copied();
                        match kv
                            .put_if(name.as_bytes(), expected, Bytes::from(value.to_string()))
                            .await
                        {
                            Ok(v) => Ok(Kind::Write {
                                value,
                                version: Some(v.0),
                            }),
                            Err(KvError::VersionMismatch { current }) => {
                                last.insert(key, current);
                                // Not written: drop it from the history.
                                calls.lock().unwrap()[slot].kind = Kind::Read {
                                    seen: None,
                                    revision: 0,
                                };
                                tokio::time::sleep(Duration::from_millis(15)).await;
                                continue;
                            }
                            Err(e) => Err(e),
                        }
                    }
                    _ => ns.get(name.as_bytes(), ReadMode::Linearizable).await.map(
                        |(found, revision)| {
                            let seen = found.map(|(value, version)| {
                                let v: u64 = std::str::from_utf8(&value).unwrap().parse().unwrap();
                                (v, version.0)
                            });
                            if let Some((_, v)) = seen {
                                last.insert(key, Version(v));
                            }
                            Kind::Read { seen, revision }
                        },
                    ),
                };
                match done {
                    Ok(kind) => {
                        if let Kind::Write {
                            version: Some(v), ..
                        } = kind
                        {
                            last.insert(key, Version(v));
                        }
                        let mut calls = calls.lock().unwrap();
                        calls[slot].resp = Some(Instant::now());
                        calls[slot].kind = kind;
                    }
                    Err(KvError::Shutdown) => return,
                    // A timed-out write may have happened; a timed-out read says nothing.
                    Err(e) => assert_eq!(e, KvError::Timeout),
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        }));
    }
    (calls, clients)
}

/// The faults: a node paused past its node lease (`nodes[0]`), the namespace's leader
/// paused past an election, a crash and restart (`nodes[1]`), and a node cut off from
/// everyone (`nodes[2]`).
pub(crate) async fn faults(c: &mut SimCluster, ns: u64, nodes: [usize; 3]) {
    tokio::time::sleep(Duration::from_secs(2)).await;
    // A paused node past its node lease, then resumed.
    c.pause(nodes[0]);
    tokio::time::sleep(Duration::from_secs(6)).await;
    c.resume(nodes[0]);
    tokio::time::sleep(Duration::from_secs(3)).await;
    // The leader pauses past an election.
    let first = leader(c, ns).await;
    c.pause(first);
    tokio::time::sleep(Duration::from_secs(3)).await;
    c.resume(first);
    tokio::time::sleep(Duration::from_secs(3)).await;
    // A crash and a restart: its replica, if any, is replaced.
    c.kill(nodes[1]);
    tokio::time::sleep(Duration::from_secs(6)).await;
    c.restart(nodes[1]).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    // A node cut off from everyone.
    let others: Vec<usize> = (0..c.len()).filter(|&i| i != nodes[2]).collect();
    c.partition(&[nodes[2]], &others);
    tokio::time::sleep(Duration::from_secs(6)).await;
    c.heal();
    tokio::time::sleep(Duration::from_secs(6)).await;
}

/// Stop the clients, check the history, and return (reads checked, writes acknowledged).
pub(crate) fn finish(calls: &Calls, clients: &[JoinHandle<()>]) -> (usize, usize) {
    for client in clients {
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
    let reads = check_linearizable(&calls);
    (reads, writes)
}
