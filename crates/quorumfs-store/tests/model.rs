//! M8 exit: random command sequences, with transactions, fences and retries, applied to a
//! `NamespaceTree` give the same replies, state and watch changes as a plain model.

use std::collections::BTreeMap;

use bytes::Bytes;
use proptest::prelude::*;
use quorumfs_raft::{SnapshotBuilder, SnapshotData, StateMachine};
use quorumfs_store::{
    Change, ClientId, Cmp, Command, Compare, NamespaceKind, NamespaceTree, Outcome, Refusal,
    Replay, StoreOp, StoreReply, TreeLimits, TxnOp, TxnResponse, Version,
};

const MAX_BYTES: u64 = 160;
const MAX_WRITE: u64 = 48;

fn limits() -> TreeLimits {
    TreeLimits {
        kind: NamespaceKind::Kv,
        max_bytes: MAX_BYTES,
        max_write_bytes: MAX_WRITE,
    }
}

// ---- The model ----

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Data {
    /// key → (value, version)
    entries: BTreeMap<Vec<u8>, (Vec<u8>, u64)>,
    used: u64,
}

#[derive(Clone, Debug, Default)]
struct Session {
    acked: u64,
    results: BTreeMap<u64, StoreReply>,
}

#[derive(Debug, Default)]
struct Model {
    data: Data,
    fences: BTreeMap<String, u64>,
    sessions: BTreeMap<ClientId, Session>,
    /// Every change, in order: (revision, key, change).
    changes: Vec<(u64, Vec<u8>, Change)>,
}

fn size(key: &[u8], value: &[u8]) -> u64 {
    (key.len() + value.len()) as u64
}

impl Data {
    fn write(
        &mut self,
        op: &TxnOp,
        rev: u64,
        changes: &mut Vec<(u64, Vec<u8>, Change)>,
    ) -> TxnResponse {
        match op {
            TxnOp::Get { key } => TxnResponse::Get(
                self.entries
                    .get(key.as_ref())
                    .map(|(v, ver)| (Bytes::from(v.clone()), Version(*ver))),
            ),
            TxnOp::Version { key } => TxnResponse::Version(Version(
                self.entries.get(key.as_ref()).map_or(0, |(_, ver)| *ver),
            )),
            TxnOp::Put { key, value } => {
                if let Some((old, _)) = self.entries.get(key.as_ref()) {
                    self.used -= size(key, old);
                }
                self.used += size(key, value);
                self.entries.insert(key.to_vec(), (value.to_vec(), rev));
                changes.push((
                    rev,
                    key.to_vec(),
                    Change::Put {
                        value: value.clone(),
                    },
                ));
                TxnResponse::Written(Version(rev))
            }
            TxnOp::Append { key, data } => {
                let entry = self.entries.entry(key.to_vec()).or_insert_with(|| {
                    self.used += key.len() as u64;
                    (Vec::new(), rev)
                });
                entry.0.extend_from_slice(data);
                entry.1 = rev;
                self.used += data.len() as u64;
                changes.push((rev, key.to_vec(), Change::Append { data: data.clone() }));
                TxnResponse::Written(Version(rev))
            }
            TxnOp::Delete { key } => match self.entries.remove(key.as_ref()) {
                Some((old, _)) => {
                    self.used -= size(key, &old);
                    changes.push((rev, key.to_vec(), Change::Delete));
                    TxnResponse::Deleted(Version(rev))
                }
                None => TxnResponse::Deleted(Version::ABSENT),
            },
        }
    }

    fn holds(&self, c: &Compare) -> bool {
        fn cmp<T: Ord + ?Sized>(cmp: Cmp, a: &T, b: &T) -> bool {
            match cmp {
                Cmp::Equal => a == b,
                Cmp::NotEqual => a != b,
                Cmp::Less => a < b,
                Cmp::Greater => a > b,
            }
        }
        let entry = self.entries.get(c.key().as_ref());
        match c {
            Compare::Version {
                cmp: c, version, ..
            } => cmp(*c, &entry.map_or(0, |(_, v)| *v), &version.0),
            Compare::Value { cmp: c, value, .. } => {
                entry.is_some_and(|(v, _)| cmp(*c, v.as_slice(), value.as_ref()))
            }
        }
    }
}

fn valid(key: &[u8]) -> bool {
    !key.is_empty() && key.len() <= 1024
}

impl Model {
    fn op(&mut self, rev: u64, fence: &Option<(String, u64)>, op: &StoreOp) -> Outcome {
        if !op.keys().iter().all(|k| valid(k)) {
            return Outcome::Refused(Refusal::InvalidKey);
        }
        let data_bytes: u64 = match op {
            StoreOp::Put { key, value } => size(key, value),
            StoreOp::Append { key, data } => size(key, data),
            StoreOp::Delete { key } => key.len() as u64,
            StoreOp::Move { from, to } => size(from, to),
            StoreOp::Txn {
                compare,
                success,
                failure,
            } => {
                let c: u64 = compare
                    .iter()
                    .map(|c| match c {
                        Compare::Version { key, .. } => key.len() as u64,
                        Compare::Value { key, value, .. } => size(key, value),
                    })
                    .sum();
                let o: u64 = success
                    .iter()
                    .chain(failure)
                    .map(|op| match op {
                        TxnOp::Put { key, value: d } | TxnOp::Append { key, data: d } => {
                            size(key, d)
                        }
                        other => other.key().len() as u64,
                    })
                    .sum();
                c + o
            }
        };
        if data_bytes > MAX_WRITE {
            return Outcome::Refused(Refusal::TooLarge);
        }
        if let Some((name, token)) = fence
            && self.fences.get(name).is_some_and(|seen| seen > token)
        {
            return Outcome::Refused(Refusal::Fenced);
        }
        let mut changes = Vec::new();
        let mut data = self.data.clone();
        let outcome = match op {
            StoreOp::Put { key, value } => {
                let r = data.write(&TxnOp::put(key, value.clone()), rev, &mut changes);
                written(r)
            }
            StoreOp::Append { key, data: d } => {
                let r = data.write(&TxnOp::append(key, d.clone()), rev, &mut changes);
                written(r)
            }
            StoreOp::Delete { key } => written(data.write(&TxnOp::delete(key), rev, &mut changes)),
            StoreOp::Txn {
                compare,
                success,
                failure,
            } => {
                let succeeded = compare.iter().all(|c| data.holds(c));
                let ops = if succeeded { success } else { failure };
                let mut responses = Vec::new();
                let mut read = 0;
                for op in ops {
                    let r = data.write(op, rev, &mut changes);
                    if let TxnResponse::Get(Some((v, _))) = &r {
                        read += v.len() as u64;
                    }
                    responses.push(r);
                }
                if read > MAX_WRITE && data.used <= MAX_BYTES {
                    return Outcome::Refused(Refusal::TooLarge);
                }
                Outcome::Txn {
                    succeeded,
                    responses,
                }
            }
            _ => unreachable!(),
        };
        if data.used > MAX_BYTES {
            return Outcome::Refused(Refusal::QuotaExceeded);
        }
        self.data = data;
        if let Some((name, token)) = fence {
            self.fences.insert(name.clone(), *token);
        }
        self.changes.extend(changes);
        outcome
    }

    fn apply(&mut self, rev: u64, c: &Command) -> StoreReply {
        let session = self.sessions.entry(c.client).or_default();
        if c.seq <= session.acked {
            return StoreReply {
                revision: rev,
                outcome: Outcome::Refused(Refusal::Stale),
            };
        }
        if let Some(r) = session.results.get(&c.seq) {
            return r.clone();
        }
        if c.acked > session.acked {
            session.acked = c.acked;
            session.results.retain(|seq, _| *seq > c.acked);
        }
        let reply = StoreReply {
            revision: rev,
            outcome: self.op(rev, &c.fence, &c.op),
        };
        if c.seq > c.acked {
            self.sessions
                .entry(c.client)
                .or_default()
                .results
                .insert(c.seq, reply.clone());
        }
        reply
    }
}

fn written(r: TxnResponse) -> Outcome {
    match r {
        TxnResponse::Written(v) => Outcome::Written(v),
        TxnResponse::Deleted(v) => Outcome::Deleted(v),
        _ => unreachable!(),
    }
}

// ---- Random commands ----

#[derive(Clone, Debug)]
enum Step {
    /// A new command from client 0 or 1, optionally fenced by (lease, token).
    New {
        client: u8,
        op: StoreOp,
        fence: Option<(String, u64)>,
    },
    /// Resend an outstanding command of a client, unchanged.
    Retry { client: u8, pick: usize },
    /// The client gets the result of one of its outstanding commands.
    Complete { client: u8, pick: usize },
}

fn key() -> impl Strategy<Value = Bytes> {
    prop_oneof![
        12 => prop::sample::select(vec!["a", "b", "c", "ab", "b/1", "b/2"]).prop_map(Bytes::from),
        1 => Just(Bytes::new()),
    ]
}

fn value() -> impl Strategy<Value = Bytes> {
    prop::collection::vec(any::<u8>(), 0..24).prop_map(Bytes::from)
}

fn txn_op() -> impl Strategy<Value = TxnOp> {
    prop_oneof![
        key().prop_map(|key| TxnOp::Get { key }),
        (key(), value()).prop_map(|(key, value)| TxnOp::Put { key, value }),
        key().prop_map(|key| TxnOp::Delete { key }),
        (key(), value()).prop_map(|(key, data)| TxnOp::Append { key, data }),
        key().prop_map(|key| TxnOp::Version { key }),
    ]
}

fn cmp() -> impl Strategy<Value = Cmp> {
    prop::sample::select(vec![Cmp::Equal, Cmp::NotEqual, Cmp::Less, Cmp::Greater])
}

fn compare() -> impl Strategy<Value = Compare> {
    prop_oneof![
        (key(), cmp(), 0u64..40).prop_map(|(key, cmp, v)| Compare::Version {
            key,
            cmp,
            version: Version(v),
        }),
        (key(), cmp(), value()).prop_map(|(key, cmp, value)| Compare::Value { key, cmp, value }),
    ]
}

fn op() -> impl Strategy<Value = StoreOp> {
    prop_oneof![
        4 => (key(), value()).prop_map(|(key, value)| StoreOp::Put { key, value }),
        3 => (key(), value()).prop_map(|(key, data)| StoreOp::Append { key, data }),
        2 => key().prop_map(|key| StoreOp::Delete { key }),
        4 => (
            prop::collection::vec(compare(), 0..3),
            prop::collection::vec(txn_op(), 0..4),
            prop::collection::vec(txn_op(), 0..3),
        )
            .prop_map(|(compare, success, failure)| StoreOp::Txn {
                compare,
                success,
                failure,
            }),
    ]
}

fn step() -> impl Strategy<Value = Step> {
    let fence = prop::option::weighted(
        0.3,
        (prop::sample::select(vec!["x", "y"]), 1u64..6).prop_map(|(n, t)| (n.to_owned(), t)),
    );
    prop_oneof![
        6 => (0u8..2, op(), fence).prop_map(|(client, op, fence)| Step::New { client, op, fence }),
        2 => (0u8..2, any::<usize>()).prop_map(|(client, pick)| Step::Retry { client, pick }),
        2 => (0u8..2, any::<usize>()).prop_map(|(client, pick)| Step::Complete { client, pick }),
    ]
}

// ---- The check ----

struct Client {
    id: ClientId,
    next: u64,
    outstanding: BTreeMap<u64, Command>,
    /// The first reply each outstanding command got.
    replies: BTreeMap<u64, StoreReply>,
}

fn check_state(tree: &NamespaceTree, model: &Model) {
    assert_eq!(tree.used(), model.data.used, "bytes used");
    assert_eq!(tree.len(), model.data.entries.len(), "key count");
    for lease in ["x", "y"] {
        assert_eq!(
            tree.fence(lease),
            model.fences.get(lease).copied(),
            "fence {lease}"
        );
    }
    for (key, (value, version)) in &model.data.entries {
        let got = tree.get(key).expect("a key the model holds");
        assert_eq!(
            got.to_bytes().as_ref(),
            value.as_slice(),
            "value of {key:?}"
        );
        assert_eq!(got.version(), Version(*version), "version of {key:?}");
    }
}

fn run(steps: Vec<Step>) {
    let mut tree = NamespaceTree::with_history(limits(), u64::MAX);
    let mut model = Model::default();
    let mut clients: Vec<Client> = (0..2)
        .map(|n| Client {
            id: ClientId { node: n, handle: 9 },
            next: 0,
            outstanding: BTreeMap::new(),
            replies: BTreeMap::new(),
        })
        .collect();
    let mut index = 0u64;
    for step in steps {
        let command = match step {
            Step::New { client, op, fence } => {
                let c = &mut clients[client as usize];
                c.next += 1;
                let seq = c.next;
                let acked = c.outstanding.keys().next().map_or(seq - 1, |s| s - 1);
                let command = Command {
                    client: c.id,
                    seq,
                    acked,
                    fence,
                    op,
                };
                c.outstanding.insert(seq, command.clone());
                command
            }
            Step::Retry { client, pick } => {
                let c = &clients[client as usize];
                let Some(command) = c
                    .outstanding
                    .values()
                    .nth(pick % c.outstanding.len().max(1))
                else {
                    continue;
                };
                command.clone()
            }
            Step::Complete { client, pick } => {
                let c = &mut clients[client as usize];
                let Some(seq) = c.outstanding.keys().nth(pick % c.outstanding.len().max(1)) else {
                    continue;
                };
                let seq = *seq;
                c.outstanding.remove(&seq);
                c.replies.remove(&seq);
                continue;
            }
        };
        index += 1;
        let got = StoreReply::decode(&tree.apply(index, &command.encode()).expect("applies"))
            .expect("a reply");
        let want = model.apply(index, &command);
        assert_eq!(got, want, "reply to {command:?} at {index}");
        // A resent command gets the reply it got the first time.
        let c = &mut clients[command.client.node as usize];
        let first = c.replies.entry(command.seq).or_insert_with(|| got.clone());
        assert_eq!(&got, first, "a retry of {command:?} got another reply");
        check_state(&tree, &model);
    }

    // The watch history holds every change, in order.
    let Replay::Events { events, through } = tree.changes(b"", 0, u64::MAX) else {
        panic!("an unbounded history never resyncs");
    };
    assert_eq!(through, tree.revision());
    let events: Vec<(u64, Vec<u8>, Change)> = events
        .into_iter()
        .map(|e| (e.revision, e.key.to_vec(), e.change))
        .collect();
    assert_eq!(events, model.changes, "watch changes");
    // A prefix sees only its own keys.
    let Replay::Events { events, .. } = tree.changes(b"b/", 0, u64::MAX) else {
        panic!("an unbounded history never resyncs");
    };
    let want: Vec<_> = model
        .changes
        .iter()
        .filter(|(_, k, _)| k.starts_with(b"b/"))
        .collect();
    assert_eq!(events.len(), want.len());

    // A snapshot rebuilds the same state, fences and sessions included.
    let snapshot = tree.snapshot();
    let mut builder = <quorumfs_store::TreeBuilder as Default>::default();
    for record in snapshot.records() {
        builder.push(&record).expect("a record");
    }
    let mut copy = NamespaceTree::new(limits());
    copy.restore(&builder.finish().expect("a snapshot"))
        .expect("restores");
    assert_eq!(copy.state_hash(), tree.state_hash());
    // A restored replica has no history before the snapshot: a watch from before it
    // resyncs.
    if tree.revision() > 0 {
        assert_eq!(
            copy.changes(b"", 0, u64::MAX),
            Replay::Resync {
                revision: tree.revision()
            }
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, ..ProptestConfig::default() })]

    #[test]
    fn random_commands_match_the_model(steps in prop::collection::vec(step(), 1..80)) {
        run(steps);
    }
}

#[test]
fn a_bounded_history_drops_whole_revisions_and_then_resyncs() {
    let mut tree = NamespaceTree::with_history(limits(), 200);
    let client = ClientId { node: 1, handle: 1 };
    for i in 1..=20u64 {
        let command = Command {
            client,
            seq: i,
            acked: i - 1,
            fence: None,
            op: StoreOp::Txn {
                compare: Vec::new(),
                success: vec![TxnOp::put("a", "1234"), TxnOp::put("b", "5678")],
                failure: Vec::new(),
            },
        };
        tree.apply(i, &command.encode()).expect("applies");
    }
    // Old revisions are gone: a watch from them resyncs.
    assert_eq!(
        tree.changes(b"", 1, u64::MAX),
        Replay::Resync { revision: 20 }
    );
    // Recent ones are whole: both keys of each revision.
    let Replay::Events { events, through } = tree.changes(b"", 18, u64::MAX) else {
        panic!("revision 18 is still held");
    };
    assert_eq!(through, 20);
    assert_eq!(events.len(), 4);
    assert!(events.chunks(2).all(|p| p[0].revision == p[1].revision));
    // A small reply stops between revisions.
    let Replay::Events { events, through } = tree.changes(b"", 18, 1) else {
        panic!("revision 18 is still held");
    };
    assert_eq!((events.len(), through), (2, 19));
}
