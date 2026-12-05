//! Snapshot sinks: where each namespace's leader copies the namespace's snapshot, with its
//! record, so a cluster that lost every replica of it (a full restart: the store keeps
//! everything in memory) can restore it, losing only the writes after the last copy.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use quorumfs_raft::{ApplyError, SnapshotBuilder, SnapshotData};
use serde::{Deserialize, Serialize};

use crate::config::{NamespaceKind, NamespaceSpec};
use crate::tree::{TreeBuilder, TreeSnapshot};

/// Where namespace snapshots are kept outside the cluster: one blob per namespace, by
/// name, each replaced whole. Every node of a cluster must see the same sink, such as a
/// shared directory or an object store bucket.
///
/// Calls block: the store makes them off the async runtime.
pub trait SnapshotSink: Send + Sync + fmt::Debug + 'static {
    /// Store `blob` as namespace `name`'s snapshot, replacing the last one at once: a
    /// reader sees the old blob or the new, whole.
    fn put(&self, name: &str, blob: &[u8]) -> io::Result<()>;

    /// Namespace `name`'s snapshot, if the sink has one.
    fn get(&self, name: &str) -> io::Result<Option<Vec<u8>>>;

    /// Forget namespace `name`'s snapshot, if any.
    fn remove(&self, name: &str) -> io::Result<()>;

    /// The names of the namespaces the sink has snapshots of.
    fn list(&self) -> io::Result<Vec<String>>;
}

/// A [`SnapshotSink`] in a directory: one file per namespace, named after the namespace's
/// name in hex, written to a temporary file first and renamed into place.
#[derive(Clone, Debug)]
pub struct DirSink {
    dir: PathBuf,
}

/// File name suffix of a snapshot in a [`DirSink`].
const SUFFIX: &str = ".qfsnap";

impl DirSink {
    /// A sink in `dir`, created if missing.
    pub fn new(dir: impl Into<PathBuf>) -> io::Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    /// The directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn path(&self, name: &str) -> PathBuf {
        let hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
        self.dir.join(format!("{hex}{SUFFIX}"))
    }
}

fn unhex(s: &str) -> Option<String> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let bytes: Option<Vec<u8>> = (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect();
    String::from_utf8(bytes?).ok()
}

impl SnapshotSink for DirSink {
    fn put(&self, name: &str, blob: &[u8]) -> io::Result<()> {
        // Unique per write, so two writers (an old leader and a new one, or two nodes in
        // one process) never share a temporary file.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = self.path(name);
        let tmp = path.with_extension(format!("tmp-{}-{n}", std::process::id()));
        std::fs::write(&tmp, blob)?;
        if let Err(e) = std::fs::rename(&tmp, &path) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        Ok(())
    }

    fn get(&self, name: &str) -> io::Result<Option<Vec<u8>>> {
        match std::fs::read(self.path(name)) {
            Ok(blob) => Ok(Some(blob)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        match std::fs::remove_file(self.path(name)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let file = entry?.file_name();
            let Some(stem) = file.to_str().and_then(|f| f.strip_suffix(SUFFIX)) else {
                continue;
            };
            names.extend(unhex(stem));
        }
        names.sort();
        Ok(names)
    }
}

/// The first bytes of every sink blob.
const MAGIC: &[u8; 4] = b"QFSS";
/// The sink blob format this build writes. Readers support it and the one before.
pub const SINK_FORMAT: u16 = 1;

/// What a sink blob says about its namespace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Header {
    name: String,
    kind: NamespaceKind,
    spec: NamespaceSpec,
    namespace: u64,
    index: u64,
}

/// A namespace's snapshot as a sink keeps it: its name, kind and settings (its record,
/// less where its replicas were), the log index its state stands at, and its state.
#[derive(Clone, Debug)]
pub struct SinkSnapshot {
    /// The namespace's name.
    pub name: String,
    /// Its kind.
    pub kind: NamespaceKind,
    /// Its settings.
    pub spec: NamespaceSpec,
    /// Its id in the cluster that wrote the snapshot.
    pub namespace: u64,
    /// The log index (revision) the state stands at.
    pub index: u64,
    /// The state.
    pub state: TreeSnapshot,
}

impl SinkSnapshot {
    /// The blob: magic, format, a header, then the state's records, each length-prefixed.
    pub fn encode(&self) -> Vec<u8> {
        let header = Header {
            name: self.name.clone(),
            kind: self.kind,
            spec: self.spec.clone(),
            namespace: self.namespace,
            index: self.index,
        };
        let header = postcard::to_stdvec(&header).expect("sink headers encode");
        let mut blob = Vec::new();
        blob.extend_from_slice(MAGIC);
        blob.extend_from_slice(&SINK_FORMAT.to_le_bytes());
        push_framed(&mut blob, &header);
        for record in self.state.records() {
            push_framed(&mut blob, &record);
        }
        blob
    }

    /// Read a blob [`encode`](Self::encode) wrote.
    pub fn decode(blob: &[u8]) -> Result<Self, ApplyError> {
        let bad = |why: &str| ApplyError(format!("bad sink snapshot: {why}"));
        let rest = blob.strip_prefix(MAGIC).ok_or_else(|| bad("no magic"))?;
        let (format, mut rest) = rest.split_at_checked(2).ok_or_else(|| bad("truncated"))?;
        let format = u16::from_le_bytes([format[0], format[1]]);
        if format != SINK_FORMAT {
            return Err(bad(&format!("unknown format {format}")));
        }
        let header = next_framed(&mut rest)?.ok_or_else(|| bad("no header"))?;
        let header: Header = postcard::from_bytes(header).map_err(|e| bad(&e.to_string()))?;
        let mut builder = TreeBuilder::default();
        while let Some(record) = next_framed(&mut rest)? {
            builder.push(record)?;
        }
        Ok(SinkSnapshot {
            name: header.name,
            kind: header.kind,
            spec: header.spec,
            namespace: header.namespace,
            index: header.index,
            state: builder.finish()?,
        })
    }
}

fn push_framed(blob: &mut Vec<u8>, data: &[u8]) {
    let len = u32::try_from(data.len()).expect("records are under 4 GiB");
    blob.extend_from_slice(&len.to_le_bytes());
    blob.extend_from_slice(data);
}

fn next_framed<'a>(rest: &mut &'a [u8]) -> Result<Option<&'a [u8]>, ApplyError> {
    if rest.is_empty() {
        return Ok(None);
    }
    let truncated = || ApplyError("bad sink snapshot: truncated".into());
    let (len, tail) = rest.split_at_checked(4).ok_or_else(truncated)?;
    let len = u32::from_le_bytes([len[0], len[1], len[2], len[3]]) as usize;
    let (data, tail) = tail.split_at_checked(len).ok_or_else(truncated)?;
    *rest = tail;
    Ok(Some(data))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tree::{ClientId, Command, NamespaceTree, StoreOp, TreeLimits};
    use bytes::Bytes;
    use quorumfs_raft::StateMachine;

    #[test]
    fn a_dir_sink_round_trips_snapshots_by_name() {
        let dir = std::env::temp_dir().join(format!("qfs-sink-unit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let sink = DirSink::new(&dir).unwrap();
        let limits = TreeLimits {
            kind: NamespaceKind::Kv,
            max_bytes: 1 << 20,
            max_write_bytes: 1 << 16,
        };
        let mut tree = NamespaceTree::new(limits);
        for i in 1..=20u64 {
            let command = Command {
                client: ClientId { node: 1, handle: 1 },
                seq: i,
                acked: i - 1,
                fence: None,
                op: StoreOp::Put {
                    key: Bytes::from(format!("k{i}")),
                    value: Bytes::from(vec![i as u8; 100]),
                },
            };
            tree.apply(i, &command.encode()).unwrap();
        }
        let snapshot = SinkSnapshot {
            name: "app/config ü".into(),
            kind: NamespaceKind::Kv,
            spec: crate::NamespaceSpec::new(NamespaceKind::Kv, 1 << 20),
            namespace: 7,
            index: 20,
            state: tree.snapshot(),
        };
        sink.put(&snapshot.name, &snapshot.encode()).unwrap();
        assert_eq!(sink.list().unwrap(), vec!["app/config ü".to_owned()]);
        let back = SinkSnapshot::decode(&sink.get("app/config ü").unwrap().unwrap()).unwrap();
        assert_eq!((back.index, back.namespace), (20, 7));
        let mut copy = NamespaceTree::new(limits);
        copy.restore(&back.state).unwrap();
        assert_eq!(copy.state_hash(), tree.state_hash());
        assert!(sink.get("missing").unwrap().is_none());
        assert!(SinkSnapshot::decode(b"QFSS\x09\x00").is_err());
        sink.remove("app/config ü").unwrap();
        sink.remove("app/config ü").unwrap();
        assert!(sink.list().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
