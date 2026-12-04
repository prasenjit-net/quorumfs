//! The namespace state machine: an ordered map from keys to chunked values, with the
//! session table that applies retried commands once, and the fence table.
//!
//! Every replica applies the same commands in the same order and reaches the same state
//! and replies: apply depends only on the command, the state and the limits fixed when the
//! namespace was created. Snapshots are O(1) clones of persistent maps, streamed as records.

use std::ops::Bound;

use bytes::{Bytes, BytesMut};
use imbl::{OrdMap, Vector};
use quorumfs_raft::{ApplyError, SnapshotBuilder, SnapshotData, StateMachine};
use serde::{Deserialize, Serialize};

use crate::config::{MAX_KEY_BYTES, NamespaceKind, Version};

/// A value with more chunks than this is merged into one chunk.
pub const MAX_CHUNKS: usize = 64;

/// The largest piece of a value in one snapshot record.
const RECORD_PIECE: usize = 1 << 20;

/// The snapshot record format.
const SNAPSHOT_FORMAT: u16 = 1;

/// Who sent a command: the node's handle on the store, with a node part so a node's
/// sessions can be dropped together once it leaves.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ClientId {
    /// The sending node's control Raft id.
    pub node: u64,
    /// Random, per process.
    pub handle: u64,
}

/// A namespace log entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    /// The sender.
    pub client: ClientId,
    /// Per client, increasing; resent unchanged on retry.
    pub seq: u64,
    /// Every seq up to this one has its result at the client: the session table may drop
    /// their results.
    pub acked: u64,
    /// A lease name and fencing token, checked against the fence table.
    pub fence: Option<(String, u64)>,
    /// What to do.
    pub op: StoreOp,
}

impl Command {
    /// The log encoding.
    pub fn encode(&self) -> Vec<u8> {
        postcard::to_stdvec(self).expect("commands encode")
    }

    /// The bytes of keys and data the command carries, checked against `max_write_bytes`.
    pub fn data_bytes(&self) -> u64 {
        self.op.data_bytes()
    }
}

/// A change to a namespace. Variants are append-only: postcard encodes the variant index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreOp {
    /// Replace or create `key`.
    Put {
        /// The key.
        key: Bytes,
        /// The new value.
        value: Bytes,
    },
    /// Append to `key`'s value, creating it if absent.
    Append {
        /// The key.
        key: Bytes,
        /// The data to append.
        data: Bytes,
    },
    /// Remove `key`.
    Delete {
        /// The key.
        key: Bytes,
    },
    /// Move `from` to `to`, atomically, replacing whatever `to` held.
    Move {
        /// The key moved.
        from: Bytes,
        /// Its new key.
        to: Bytes,
    },
}

impl StoreOp {
    fn data_bytes(&self) -> u64 {
        let n = match self {
            StoreOp::Put { key, value } => key.len() + value.len(),
            StoreOp::Append { key, data } => key.len() + data.len(),
            StoreOp::Delete { key } => key.len(),
            StoreOp::Move { from, to } => from.len() + to.len(),
        };
        n as u64
    }
}

/// What a command did.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    /// A put or append: the key's new version.
    Written(Version),
    /// A delete: its revision, or [`Version::ABSENT`] if the key was absent.
    Deleted(Version),
    /// A move: the new key's version.
    Moved(Version),
    /// Refused; nothing changed.
    Refused(Refusal),
}

/// Why apply refused a command. Every replica refuses it alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Refusal {
    /// A key breaks the namespace kind's key rules.
    InvalidKey,
    /// The command's data is larger than `max_write_bytes`.
    TooLarge,
    /// The namespace would pass `max_bytes`.
    QuotaExceeded,
    /// The key to move is absent.
    NotFound,
    /// A newer lease holder has written with a higher token.
    Fenced,
    /// The client already acknowledged this seq: a stray resend, applied no more.
    Stale,
    /// The command doesn't decode.
    Malformed,
}

/// A command's reply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreReply {
    /// The revision the command was applied at.
    pub revision: u64,
    /// What it did.
    pub outcome: Outcome,
}

impl StoreReply {
    /// Decode a reply from the log.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        postcard::from_bytes(bytes).ok()
    }
}

/// The limits a namespace's apply checks, fixed when it is created.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TreeLimits {
    /// The key rules.
    pub kind: NamespaceKind,
    /// Cap on keys plus values.
    pub max_bytes: u64,
    /// Largest data in one command.
    pub max_write_bytes: u64,
}

/// A stored value: its chunks, so appends cost what they append.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Value {
    chunks: Vector<Bytes>,
    len: u64,
    version: Version,
}

impl Value {
    /// The value's length in bytes.
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Whether the value is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The revision that last changed it.
    pub fn version(&self) -> Version {
        self.version
    }

    /// Its chunks, in order.
    pub fn chunks(&self) -> impl Iterator<Item = &Bytes> {
        self.chunks.iter()
    }

    /// The whole value as one buffer: free for a single chunk, a copy otherwise.
    pub fn to_bytes(&self) -> Bytes {
        match self.chunks.len() {
            0 => Bytes::new(),
            1 => self.chunks[0].clone(),
            _ => {
                let mut all = BytesMut::with_capacity(self.len as usize);
                for chunk in &self.chunks {
                    all.extend_from_slice(chunk);
                }
                all.freeze()
            }
        }
    }

    fn push(&mut self, data: Bytes) {
        if data.is_empty() {
            return;
        }
        self.len += data.len() as u64;
        self.chunks.push_back(data);
        if self.chunks.len() > MAX_CHUNKS {
            let merged = self.to_bytes();
            self.chunks = Vector::unit(merged);
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Session {
    acked: u64,
    results: OrdMap<u64, StoreReply>,
}

/// A namespace's whole replicated state. Cloning it is O(1), so it is also the snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TreeSnapshot {
    entries: OrdMap<Bytes, Value>,
    sessions: OrdMap<ClientId, Session>,
    fences: OrdMap<String, u64>,
    used: u64,
    revision: u64,
}

/// A namespace's state machine.
#[derive(Debug)]
pub struct NamespaceTree {
    limits: TreeLimits,
    state: TreeSnapshot,
}

/// Whether `key` follows `kind`'s key rules.
pub fn valid_key(kind: NamespaceKind, key: &[u8]) -> bool {
    match kind {
        NamespaceKind::Kv | NamespaceKind::Volume => !key.is_empty() && key.len() <= MAX_KEY_BYTES,
    }
}

fn entry_bytes(key: &[u8], value: &Value) -> u64 {
    key.len() as u64 + value.len
}

impl NamespaceTree {
    /// An empty namespace with `limits`.
    pub fn new(limits: TreeLimits) -> Self {
        Self {
            limits,
            state: TreeSnapshot::default(),
        }
    }

    /// The revision of the last applied command.
    pub fn revision(&self) -> u64 {
        self.state.revision
    }

    /// Bytes of keys plus values held.
    pub fn used(&self) -> u64 {
        self.state.used
    }

    /// Number of keys.
    pub fn len(&self) -> usize {
        self.state.entries.len()
    }

    /// Whether the namespace holds no keys.
    pub fn is_empty(&self) -> bool {
        self.state.entries.is_empty()
    }

    /// The value at `key`.
    pub fn get(&self, key: &[u8]) -> Option<&Value> {
        self.state.entries.get(key)
    }

    /// Up to `limit` entries whose keys start with `prefix`, in key order, after `after`
    /// if given; and whether more follow.
    pub fn scan(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> (Vec<(Bytes, &Value)>, bool) {
        let start = match after {
            Some(after) if after >= prefix => Bound::Excluded(after),
            _ => Bound::Included(prefix),
        };
        let mut matching = self
            .state
            .entries
            .range::<_, [u8]>((start, Bound::Unbounded))
            .take_while(|(k, _)| k.starts_with(prefix));
        let page: Vec<(Bytes, &Value)> = matching
            .by_ref()
            .take(limit)
            .map(|(k, v)| (k.clone(), v))
            .collect();
        let more = matching.next().is_some();
        (page, more)
    }

    /// A hash of the whole replicated state, equal on replicas at equal revisions.
    pub fn state_hash(&self) -> u64 {
        let mut h = Fnv::new();
        let s = &self.state;
        h.u64(s.revision);
        h.u64(s.used);
        h.u64(s.entries.len() as u64);
        for (key, value) in &s.entries {
            h.bytes(key);
            h.u64(value.version.0);
            h.u64(value.len);
            for chunk in &value.chunks {
                h.raw(chunk);
            }
        }
        for (client, session) in &s.sessions {
            h.u64(client.node);
            h.u64(client.handle);
            h.u64(session.acked);
            for (seq, reply) in &session.results {
                h.u64(*seq);
                h.bytes(&postcard::to_stdvec(reply).expect("replies encode"));
            }
        }
        for (name, token) in &s.fences {
            h.bytes(name.as_bytes());
            h.u64(*token);
        }
        h.finish()
    }

    fn apply_command(&mut self, index: u64, command: Command) -> StoreReply {
        let Command {
            client,
            seq,
            acked,
            fence,
            op,
        } = command;
        let session = self.state.sessions.entry(client).or_default();
        if seq <= session.acked {
            return StoreReply {
                revision: index,
                outcome: Outcome::Refused(Refusal::Stale),
            };
        }
        if let Some(reply) = session.results.get(&seq) {
            return reply.clone();
        }
        if acked > session.acked {
            session.acked = acked;
            session.results = session.results.split(&acked).1;
        }
        let outcome = self.apply_op(index, fence, op);
        let reply = StoreReply {
            revision: index,
            outcome,
        };
        if seq > acked {
            let session = self.state.sessions.entry(client).or_default();
            session.results.insert(seq, reply.clone());
        }
        reply
    }

    fn apply_op(&mut self, index: u64, fence: Option<(String, u64)>, op: StoreOp) -> Outcome {
        let kind = self.limits.kind;
        let keys_ok = match &op {
            StoreOp::Put { key, .. } | StoreOp::Append { key, .. } | StoreOp::Delete { key } => {
                valid_key(kind, key)
            }
            StoreOp::Move { from, to } => valid_key(kind, from) && valid_key(kind, to),
        };
        if !keys_ok {
            return Outcome::Refused(Refusal::InvalidKey);
        }
        if op.data_bytes() > self.limits.max_write_bytes {
            return Outcome::Refused(Refusal::TooLarge);
        }
        if let Some((name, token)) = fence {
            if self
                .state
                .fences
                .get(&name)
                .is_some_and(|seen| *seen > token)
            {
                return Outcome::Refused(Refusal::Fenced);
            }
            self.state.fences.insert(name, token);
        }
        let version = Version(index);
        let s = &mut self.state;
        match op {
            StoreOp::Put { key, value } => {
                let old = s.entries.get(&key).map_or(0, |v| entry_bytes(&key, v));
                let used = s.used - old + key.len() as u64 + value.len() as u64;
                if used > self.limits.max_bytes {
                    return Outcome::Refused(Refusal::QuotaExceeded);
                }
                let mut stored = Value {
                    chunks: Vector::new(),
                    len: 0,
                    version,
                };
                stored.push(value);
                s.entries.insert(key, stored);
                s.used = used;
                Outcome::Written(version)
            }
            StoreOp::Append { key, data } => {
                let existing = s.entries.get(&key).cloned();
                let added = data.len() as u64
                    + if existing.is_none() {
                        key.len() as u64
                    } else {
                        0
                    };
                let used = s.used + added;
                if used > self.limits.max_bytes {
                    return Outcome::Refused(Refusal::QuotaExceeded);
                }
                let mut value = existing.unwrap_or(Value {
                    chunks: Vector::new(),
                    len: 0,
                    version,
                });
                value.push(data);
                value.version = version;
                s.entries.insert(key, value);
                s.used = used;
                Outcome::Written(version)
            }
            StoreOp::Delete { key } => match s.entries.remove(&key) {
                Some(old) => {
                    s.used -= entry_bytes(&key, &old);
                    Outcome::Deleted(version)
                }
                None => Outcome::Deleted(Version::ABSENT),
            },
            StoreOp::Move { from, to } => {
                let Some(moved) = s.entries.get(&from).cloned() else {
                    return Outcome::Refused(Refusal::NotFound);
                };
                let replaced = if from == to {
                    0
                } else {
                    s.entries.get(&to).map_or(0, |v| entry_bytes(&to, v))
                };
                let used =
                    s.used - entry_bytes(&from, &moved) - replaced + entry_bytes(&to, &moved);
                if used > self.limits.max_bytes {
                    return Outcome::Refused(Refusal::QuotaExceeded);
                }
                s.entries.remove(&from);
                s.entries.insert(to, Value { version, ..moved });
                s.used = used;
                Outcome::Moved(version)
            }
        }
    }
}

impl StateMachine for NamespaceTree {
    type Snapshot = TreeSnapshot;

    fn apply(&mut self, index: u64, command: &[u8]) -> Result<Vec<u8>, ApplyError> {
        let reply = match postcard::from_bytes::<Command>(command) {
            Ok(command) => {
                self.state.revision = index;
                self.apply_command(index, command)
            }
            Err(_) => StoreReply {
                revision: index,
                outcome: Outcome::Refused(Refusal::Malformed),
            },
        };
        Ok(postcard::to_stdvec(&reply).expect("replies encode"))
    }

    fn snapshot(&self) -> TreeSnapshot {
        self.state.clone()
    }

    fn restore(&mut self, snapshot: &TreeSnapshot) -> Result<(), ApplyError> {
        self.state = snapshot.clone();
        Ok(())
    }
}

/// One record of a streamed snapshot. Variants are append-only.
#[derive(Serialize, Deserialize)]
enum Record {
    Header {
        format: u16,
        revision: u64,
        used: u64,
    },
    /// A key, its version and the first piece of its value.
    Entry {
        key: Bytes,
        version: u64,
        data: Bytes,
    },
    /// The next piece of the previous entry's value.
    More {
        data: Bytes,
    },
    Session {
        client: ClientId,
        acked: u64,
        results: Vec<(u64, StoreReply)>,
    },
    Fence {
        name: String,
        token: u64,
    },
}

impl Record {
    fn encode(&self) -> Bytes {
        Bytes::from(postcard::to_stdvec(self).expect("snapshot records encode"))
    }
}

/// A value's records: its pieces of at most [`RECORD_PIECE`] bytes, sharing its buffers.
fn value_records(key: &Bytes, value: &Value) -> Vec<Record> {
    let mut pieces = value.chunks.iter().flat_map(|chunk| {
        (0..chunk.len())
            .step_by(RECORD_PIECE)
            .map(|start| chunk.slice(start..(start + RECORD_PIECE).min(chunk.len())))
    });
    let mut records = vec![Record::Entry {
        key: key.clone(),
        version: value.version.0,
        data: pieces.next().unwrap_or_default(),
    }];
    records.extend(pieces.map(|data| Record::More { data }));
    records
}

impl SnapshotData for TreeSnapshot {
    type Builder = TreeBuilder;

    fn records(&self) -> impl Iterator<Item = Bytes> + Send + '_ {
        let header = Record::Header {
            format: SNAPSHOT_FORMAT,
            revision: self.revision,
            used: self.used,
        };
        std::iter::once(header)
            .chain(
                self.entries
                    .iter()
                    .flat_map(|(key, value)| value_records(key, value)),
            )
            .chain(self.sessions.iter().map(|(client, session)| {
                Record::Session {
                    client: *client,
                    acked: session.acked,
                    results: session
                        .results
                        .iter()
                        .map(|(seq, reply)| (*seq, reply.clone()))
                        .collect(),
                }
            }))
            .chain(self.fences.iter().map(|(name, token)| Record::Fence {
                name: name.clone(),
                token: *token,
            }))
            .map(|record| record.encode())
    }
}

/// Rebuilds a [`TreeSnapshot`] from its records.
#[derive(Default)]
pub struct TreeBuilder {
    state: TreeSnapshot,
    header: bool,
    last: Option<Bytes>,
}

impl SnapshotBuilder<TreeSnapshot> for TreeBuilder {
    fn push(&mut self, record: &[u8]) -> Result<(), ApplyError> {
        let record: Record = postcard::from_bytes(record)
            .map_err(|e| ApplyError(format!("undecodable snapshot record: {e}")))?;
        if !self.header && !matches!(record, Record::Header { .. }) {
            return Err(ApplyError("snapshot records before the header".into()));
        }
        let s = &mut self.state;
        match record {
            Record::Header {
                format,
                revision,
                used,
            } => {
                if format != SNAPSHOT_FORMAT || self.header {
                    return Err(ApplyError(format!("bad snapshot header (format {format})")));
                }
                self.header = true;
                s.revision = revision;
                s.used = used;
            }
            Record::Entry { key, version, data } => {
                let mut value = Value {
                    chunks: Vector::new(),
                    len: 0,
                    version: Version(version),
                };
                value.push(data);
                s.entries.insert(key.clone(), value);
                self.last = Some(key);
            }
            Record::More { data } => {
                let value = self
                    .last
                    .as_ref()
                    .and_then(|key| s.entries.get_mut(key))
                    .ok_or_else(|| ApplyError("snapshot piece with no entry".into()))?;
                value.push(data);
            }
            Record::Session {
                client,
                acked,
                results,
            } => {
                s.sessions.insert(
                    client,
                    Session {
                        acked,
                        results: results.into_iter().collect(),
                    },
                );
            }
            Record::Fence { name, token } => {
                s.fences.insert(name, token);
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<TreeSnapshot, ApplyError> {
        if !self.header {
            return Err(ApplyError("snapshot without a header".into()));
        }
        let used: u64 = self
            .state
            .entries
            .iter()
            .map(|(k, v)| entry_bytes(k, v))
            .sum();
        if used != self.state.used {
            return Err(ApplyError(format!(
                "snapshot holds {used} bytes, its header says {}",
                self.state.used
            )));
        }
        Ok(self.state)
    }
}

/// 64-bit FNV-1a: deterministic on every platform and version, unlike std's hasher.
struct Fnv(u64);

impl Fnv {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn raw(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 ^= u64::from(*b);
            self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
        }
    }

    fn u64(&mut self, v: u64) {
        self.raw(&v.to_le_bytes());
    }

    fn bytes(&mut self, bytes: &[u8]) {
        self.u64(bytes.len() as u64);
        self.raw(bytes);
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree() -> NamespaceTree {
        NamespaceTree::new(TreeLimits {
            kind: NamespaceKind::Kv,
            max_bytes: 1000,
            max_write_bytes: 200,
        })
    }

    const CLIENT: ClientId = ClientId { node: 1, handle: 7 };

    fn run(t: &mut NamespaceTree, index: u64, seq: u64, acked: u64, op: StoreOp) -> StoreReply {
        let command = Command {
            client: CLIENT,
            seq,
            acked,
            fence: None,
            op,
        };
        let reply = t.apply(index, &command.encode()).unwrap();
        StoreReply::decode(&reply).unwrap()
    }

    fn put(key: &str, value: &str) -> StoreOp {
        StoreOp::Put {
            key: Bytes::copy_from_slice(key.as_bytes()),
            value: Bytes::copy_from_slice(value.as_bytes()),
        }
    }

    fn append(key: &str, data: &str) -> StoreOp {
        StoreOp::Append {
            key: Bytes::copy_from_slice(key.as_bytes()),
            data: Bytes::copy_from_slice(data.as_bytes()),
        }
    }

    fn value(t: &NamespaceTree, key: &str) -> Option<(Vec<u8>, Version)> {
        t.get(key.as_bytes())
            .map(|v| (v.to_bytes().to_vec(), v.version()))
    }

    #[test]
    fn versions_are_revisions_and_deletes_of_absent_keys_succeed() {
        let mut t = tree();
        assert_eq!(
            run(&mut t, 3, 1, 0, put("a", "x")).outcome,
            Outcome::Written(Version(3))
        );
        assert_eq!(value(&t, "a"), Some((b"x".to_vec(), Version(3))));
        assert_eq!(
            run(&mut t, 4, 2, 1, append("a", "y")).outcome,
            Outcome::Written(Version(4))
        );
        assert_eq!(value(&t, "a"), Some((b"xy".to_vec(), Version(4))));
        let del = StoreOp::Delete {
            key: Bytes::from_static(b"a"),
        };
        assert_eq!(
            run(&mut t, 5, 3, 2, del.clone()).outcome,
            Outcome::Deleted(Version(5))
        );
        assert_eq!(
            run(&mut t, 6, 4, 3, del).outcome,
            Outcome::Deleted(Version::ABSENT)
        );
        assert_eq!((t.used(), t.revision()), (0, 6));
    }

    #[test]
    fn a_resent_command_applies_once() {
        let mut t = tree();
        let first = run(&mut t, 1, 1, 0, append("log", "a"));
        // Resent at a later index, unchanged: the stored result, no second append.
        assert_eq!(run(&mut t, 2, 1, 0, append("log", "a")), first);
        assert_eq!(value(&t, "log").unwrap().0, b"a");
        // A move resent after it applied doesn't fail with NotFound.
        let mv = StoreOp::Move {
            from: Bytes::from_static(b"log"),
            to: Bytes::from_static(b"old"),
        };
        let moved = run(&mut t, 3, 2, 1, mv.clone());
        assert_eq!(moved.outcome, Outcome::Moved(Version(3)));
        assert_eq!(run(&mut t, 4, 2, 1, mv), moved);
        // Once acknowledged, the result is dropped, and a stray resend is refused.
        run(&mut t, 5, 3, 2, put("k", "v"));
        assert_eq!(
            run(&mut t, 6, 2, 2, append("old", "b")).outcome,
            Outcome::Refused(Refusal::Stale)
        );
        assert_eq!(value(&t, "old").unwrap().0, b"a");
    }

    #[test]
    fn quota_size_and_key_rules_are_checked_in_apply() {
        let mut t = tree();
        let big = "v".repeat(150);
        for i in 0..8u64 {
            let r = run(&mut t, i + 1, i + 1, i, put(&format!("k{i}"), &big));
            let expected = if (i + 1) * 152 <= 1000 {
                Outcome::Written(Version(i + 1))
            } else {
                Outcome::Refused(Refusal::QuotaExceeded)
            };
            assert_eq!(r.outcome, expected, "put {i}");
        }
        assert!(t.used() <= 1000);
        let huge = "v".repeat(300);
        assert_eq!(
            run(&mut t, 10, 10, 9, put("h", &huge)).outcome,
            Outcome::Refused(Refusal::TooLarge)
        );
        assert_eq!(
            run(&mut t, 11, 11, 10, put("", "x")).outcome,
            Outcome::Refused(Refusal::InvalidKey)
        );
    }

    #[test]
    fn many_appends_merge_into_few_chunks_without_changing_the_value() {
        let mut t = NamespaceTree::new(TreeLimits {
            kind: NamespaceKind::Kv,
            max_bytes: 1 << 20,
            max_write_bytes: 1 << 10,
        });
        let mut expected = Vec::new();
        for i in 0..200u64 {
            let piece = format!("{i},");
            expected.extend_from_slice(piece.as_bytes());
            run(&mut t, i + 1, i + 1, i, append("log", &piece));
        }
        let stored = t.get(b"log").unwrap();
        assert!(stored.chunks().count() <= MAX_CHUNKS);
        assert_eq!(stored.to_bytes(), expected);
    }

    #[test]
    fn scans_are_ordered_paged_and_prefixed() {
        let mut t = tree();
        for (i, k) in ["a/1", "a/2", "a/3", "b/1", "a/0"].iter().enumerate() {
            run(&mut t, i as u64 + 1, i as u64 + 1, i as u64, put(k, "v"));
        }
        let keys = |page: &[(Bytes, &Value)]| -> Vec<String> {
            page.iter()
                .map(|(k, _)| String::from_utf8(k.to_vec()).unwrap())
                .collect()
        };
        let (page, more) = t.scan(b"a/", None, 2);
        assert_eq!(
            (keys(&page), more),
            (vec!["a/0".into(), "a/1".into()], true)
        );
        let (page, more) = t.scan(b"a/", Some(b"a/1"), 10);
        assert_eq!(
            (keys(&page), more),
            (vec!["a/2".into(), "a/3".into()], false)
        );
        assert!(t.scan(b"c", None, 10).0.is_empty());
    }

    #[test]
    fn snapshots_stream_as_records_and_rebuild_the_same_state() {
        let mut t = NamespaceTree::new(TreeLimits {
            kind: NamespaceKind::Kv,
            max_bytes: 64 << 20,
            max_write_bytes: 1 << 20,
        });
        let mut index = 0;
        let mut seq = 0;
        let mut next = |t: &mut NamespaceTree, op| {
            index += 1;
            seq += 1;
            run(t, index, seq, seq - 1, op)
        };
        // A value of 3.5 MiB, from appends: more than one record.
        let mb = "m".repeat(1 << 19);
        for _ in 0..7 {
            next(&mut t, append("big", &mb));
        }
        for i in 0..50 {
            next(&mut t, put(&format!("k{i:03}"), &format!("v{i}")));
        }
        next(&mut t, put("empty", ""));
        let snapshot = t.snapshot();
        let records: Vec<Bytes> = snapshot.records().collect();
        assert!(records.len() > 50 + 4);
        assert!(records.iter().all(|r| r.len() <= RECORD_PIECE + 64));
        let mut builder = TreeBuilder::default();
        for r in &records {
            builder.push(r).unwrap();
        }
        let mut copy = tree();
        copy.restore(&builder.finish().unwrap()).unwrap();
        assert_eq!(copy.state_hash(), t.state_hash());
        assert_eq!(copy.get(b"big").unwrap().len(), 7 << 19);
        // The snapshot is unaffected by later writes.
        next(&mut t, put("k000", "changed"));
        assert_ne!(t.state_hash(), copy.state_hash());
        let mut again = tree();
        again.restore(&snapshot).unwrap();
        assert_eq!(again.state_hash(), copy.state_hash());

        // A truncated stream doesn't rebuild.
        let mut short = TreeBuilder::default();
        for r in &records[..records.len() / 2] {
            short.push(r).unwrap();
        }
        assert!(short.finish().is_err());
    }
}
