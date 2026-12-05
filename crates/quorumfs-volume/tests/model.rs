//! M9 exit: random file operations, as the volume API sends them, applied to a volume's
//! state machine match a model `BTreeMap`, invalid paths included.

use std::collections::BTreeMap;

use bytes::Bytes;
use proptest::prelude::*;
use quorumfs_raft::{SnapshotBuilder, SnapshotData, StateMachine};
use quorumfs_store::{
    ClientId, Command, Compare, NamespaceKind, NamespaceTree, Outcome, Refusal, StoreOp,
    StoreReply, TreeBuilder, TreeLimits, TxnOp, TxnResponse, Version,
};
use quorumfs_volume::check_path;

const MAX_BYTES: u64 = 240;
const MAX_WRITE: u64 = 64;

/// A file call.
#[derive(Clone, Debug)]
enum Call {
    Write(String, Vec<u8>),
    WriteIf(String, Option<u64>, Vec<u8>),
    Append(String, Vec<u8>),
    Rename(String, String),
    Delete(String),
}

/// What the call should do, per the model.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Effect {
    Version(u64),
    Mismatch(u64),
    InvalidPath,
    TooLarge,
    Quota,
    NotFound,
}

/// The command the volume API sends for `call`.
fn op(call: &Call) -> StoreOp {
    let key = |p: &String| Bytes::from(p.clone());
    match call {
        Call::Write(p, d) => StoreOp::Put {
            key: key(p),
            value: Bytes::from(d.clone()),
        },
        Call::WriteIf(p, expected, d) => StoreOp::Txn {
            compare: vec![Compare::version(p, Version(expected.unwrap_or(0)))],
            success: vec![TxnOp::put(p, d.clone())],
            failure: vec![TxnOp::version(p)],
        },
        Call::Append(p, d) => StoreOp::Append {
            key: key(p),
            data: Bytes::from(d.clone()),
        },
        Call::Rename(f, t) => StoreOp::Move {
            from: key(f),
            to: key(t),
        },
        Call::Delete(p) => StoreOp::Delete { key: key(p) },
    }
}

/// The reply, as the volume API reports it.
fn result_of(reply: &StoreReply) -> Effect {
    match &reply.outcome {
        Outcome::Written(v) | Outcome::Deleted(v) | Outcome::Moved(v) => Effect::Version(v.0),
        Outcome::Txn {
            succeeded: true,
            responses,
        } => match responses[..] {
            [TxnResponse::Written(v)] => Effect::Version(v.0),
            _ => panic!("{responses:?}"),
        },
        Outcome::Txn { responses, .. } => match responses[..] {
            [TxnResponse::Version(v)] => Effect::Mismatch(v.0),
            _ => panic!("{responses:?}"),
        },
        Outcome::Refused(Refusal::InvalidKey) => Effect::InvalidPath,
        Outcome::Refused(Refusal::TooLarge) => Effect::TooLarge,
        Outcome::Refused(Refusal::QuotaExceeded) => Effect::Quota,
        Outcome::Refused(Refusal::NotFound) => Effect::NotFound,
        other => panic!("{other:?}"),
    }
}

/// The model: path → (contents, version).
#[derive(Debug, Default)]
struct Files {
    files: BTreeMap<String, (Vec<u8>, u64)>,
}

impl Files {
    fn used(&self) -> u64 {
        self.files
            .iter()
            .map(|(p, (d, _))| (p.len() + d.len()) as u64)
            .sum()
    }

    fn apply(&mut self, rev: u64, call: &Call) -> Effect {
        let paths: Vec<&String> = match call {
            Call::Write(p, _) | Call::WriteIf(p, ..) | Call::Append(p, _) | Call::Delete(p) => {
                vec![p]
            }
            Call::Rename(f, t) => vec![f, t],
        };
        if paths.iter().any(|p| check_path(p).is_err()) {
            return Effect::InvalidPath;
        }
        let data = match call {
            Call::Write(p, d) | Call::Append(p, d) => p.len() + d.len(),
            // The compare, the put and the version read each name the path.
            Call::WriteIf(p, _, d) => 3 * p.len() + d.len(),
            Call::Rename(f, t) => f.len() + t.len(),
            Call::Delete(p) => p.len(),
        };
        if data as u64 > MAX_WRITE {
            return Effect::TooLarge;
        }
        let before = self.files.clone();
        let result = match call {
            Call::Write(p, d) => {
                self.files.insert(p.clone(), (d.clone(), rev));
                Effect::Version(rev)
            }
            Call::WriteIf(p, expected, d) => {
                let current = self.files.get(p).map_or(0, |(_, v)| *v);
                if current != expected.unwrap_or(0) {
                    return Effect::Mismatch(current);
                }
                self.files.insert(p.clone(), (d.clone(), rev));
                Effect::Version(rev)
            }
            Call::Append(p, d) => {
                let file = self.files.entry(p.clone()).or_default();
                file.0.extend_from_slice(d);
                file.1 = rev;
                Effect::Version(rev)
            }
            Call::Rename(f, t) => {
                let Some((d, _)) = self.files.remove(f) else {
                    return Effect::NotFound;
                };
                self.files.insert(t.clone(), (d, rev));
                Effect::Version(rev)
            }
            Call::Delete(p) => match self.files.remove(p) {
                Some(_) => Effect::Version(rev),
                None => Effect::Version(0),
            },
        };
        if self.used() > MAX_BYTES {
            self.files = before;
            return Effect::Quota;
        }
        result
    }
}

fn path() -> impl Strategy<Value = String> {
    prop_oneof![
        10 => prop::sample::select(vec![
            "a", "b", "logs/today", "logs/old", "users/1.json", "users/2.json", "users",
        ]).prop_map(str::to_owned),
        1 => prop::sample::select(vec!["/a", "logs/", "a//b", "./a", "users/..", ""])
            .prop_map(str::to_owned),
    ]
}

fn data() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..40)
}

fn call() -> impl Strategy<Value = Call> {
    prop_oneof![
        4 => (path(), data()).prop_map(|(p, d)| Call::Write(p, d)),
        2 => (path(), prop::option::of(0u64..30), data())
            .prop_map(|(p, v, d)| Call::WriteIf(p, v, d)),
        3 => (path(), data()).prop_map(|(p, d)| Call::Append(p, d)),
        2 => (path(), path()).prop_map(|(f, t)| Call::Rename(f, t)),
        2 => path().prop_map(Call::Delete),
    ]
}

fn run(calls: Vec<Call>) {
    let mut tree = NamespaceTree::new(TreeLimits {
        kind: NamespaceKind::Volume,
        max_bytes: MAX_BYTES,
        max_write_bytes: MAX_WRITE,
    });
    let mut model = Files::default();
    let client = ClientId { node: 1, handle: 1 };
    for (n, call) in calls.iter().enumerate() {
        let index = n as u64 + 1;
        let command = Command {
            client,
            seq: index,
            acked: index - 1,
            fence: None,
            op: op(call),
        };
        let reply = StoreReply::decode(&tree.apply(index, &command.encode()).unwrap()).unwrap();
        assert_eq!(
            result_of(&reply),
            model.apply(index, call),
            "{call:?} at {index}"
        );
        // Same files, contents and versions.
        assert_eq!(tree.len(), model.files.len());
        assert_eq!(tree.used(), model.used());
        for (p, (d, v)) in &model.files {
            let got = tree.get(p.as_bytes()).expect("a file the model holds");
            assert_eq!(
                (got.to_bytes().as_ref(), got.version()),
                (d.as_slice(), Version(*v))
            );
        }
        // Listings are prefix scans.
        for prefix in ["", "logs/", "users", "users/"] {
            let (page, more) = tree.scan(prefix.as_bytes(), None, 100);
            assert!(!more);
            let listed: Vec<&[u8]> = page.iter().map(|(k, _)| k.as_ref()).collect();
            let want: Vec<&[u8]> = model
                .files
                .keys()
                .filter(|p| p.starts_with(prefix))
                .map(|p| p.as_bytes())
                .collect();
            assert_eq!(listed, want, "list {prefix:?}");
        }
    }
    // Every stored path is valid, and a snapshot restores the same volume.
    for (p, _) in tree.scan(b"", None, usize::MAX).0 {
        assert!(check_path(std::str::from_utf8(&p).unwrap()).is_ok());
    }
    let mut builder = TreeBuilder::default();
    for record in tree.snapshot().records() {
        builder.push(&record).unwrap();
    }
    let mut copy = NamespaceTree::new(TreeLimits {
        kind: NamespaceKind::Volume,
        max_bytes: MAX_BYTES,
        max_write_bytes: MAX_WRITE,
    });
    copy.restore(&builder.finish().unwrap()).unwrap();
    assert_eq!(copy.state_hash(), tree.state_hash());
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, ..ProptestConfig::default() })]

    #[test]
    fn random_file_operations_match_a_model(calls in prop::collection::vec(call(), 1..60)) {
        run(calls);
    }
}
