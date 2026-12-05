//! The quorumfs file API over store namespaces: path rules, `FileContent` and `FsEvent`.
//!
//! A volume is a namespace of kind [`NamespaceKind::Volume`]. Paths are UTF-8 and
//! `/`-separated, with no leading `/`, no empty segments, no `.` or `..` segments, and at
//! most 1,024 bytes; the rules are checked here and again in apply. The namespace is flat:
//! directories are implicit prefixes, and `rename` moves one file.
//!
//! Internal crate: use the `quorumfs` crate with the `volumes` feature.

use bytes::{Buf, Bytes};
use quorumfs_store::{
    Change, ChangeItem, Changes, Compare, MAX_KEY_BYTES, Namespace, NamespaceKind, NamespaceSpec,
    Outcome, StoreOp, TxnOp, TxnResponse, ValueRead, valid_path,
};
use quorumfs_transport::Transport;

pub use quorumfs_store::{ReadMode, StoreError as VolumeError, Version};

/// How many paths one page of a listing asks for.
const LIST_PAGE: u32 = 1000;

/// The settings of a new volume with `max_bytes` of paths plus contents: 3 replicas spread
/// by `zone`, writes up to 8 MiB, linearizable reads.
pub fn volume_spec(max_bytes: u64) -> NamespaceSpec {
    NamespaceSpec::new(NamespaceKind::Volume, max_bytes)
}

/// Check `path` against the volume path rules.
pub fn check_path(path: &str) -> Result<(), VolumeError> {
    if !path.is_empty() && path.len() <= MAX_KEY_BYTES && valid_path(path.as_bytes()) {
        Ok(())
    } else {
        Err(VolumeError::InvalidPath)
    }
}

/// Check a listing or watch prefix: empty, a path, or a path followed by `/`.
pub fn check_prefix(prefix: &str) -> Result<(), VolumeError> {
    if prefix.is_empty() {
        return Ok(());
    }
    check_path(prefix.strip_suffix('/').unwrap_or(prefix))
}

/// A file's contents: a cheap handle on the stored buffers that implements [`Buf`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileContent {
    pieces: Vec<Bytes>,
    len: u64,
    version: Version,
    /// The [`Buf`] cursor: the piece, and the offset in it.
    at: (usize, usize),
}

impl FileContent {
    fn new(read: ValueRead) -> Self {
        let pieces = read.pieces.into_iter().filter(|p| !p.is_empty()).collect();
        Self {
            pieces,
            len: read.len,
            version: read.version,
            at: (0, 0),
        }
    }

    /// The revision that last wrote the file.
    pub fn version(&self) -> Version {
        self.version
    }

    /// The file's length in bytes.
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Whether the file is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The contents not yet consumed through [`Buf`] as one buffer: free if they are in
    /// one piece, a copy otherwise.
    pub fn to_bytes(&self) -> Bytes {
        let (first, offset) = self.at;
        let rest = &self.pieces[first.min(self.pieces.len())..];
        match rest {
            [] => Bytes::new(),
            [only] => only.slice(offset..),
            _ => {
                let mut all = Vec::with_capacity(self.remaining());
                all.extend_from_slice(&rest[0][offset..]);
                for piece in &rest[1..] {
                    all.extend_from_slice(piece);
                }
                Bytes::from(all)
            }
        }
    }
}

impl Buf for FileContent {
    fn remaining(&self) -> usize {
        let (first, offset) = self.at;
        self.pieces
            .iter()
            .skip(first)
            .map(Bytes::len)
            .sum::<usize>()
            .saturating_sub(offset)
    }

    fn chunk(&self) -> &[u8] {
        let (first, offset) = self.at;
        self.pieces.get(first).map_or(&[], |p| &p[offset..])
    }

    fn advance(&mut self, mut cnt: usize) {
        while cnt > 0 {
            let (first, offset) = self.at;
            let Some(piece) = self.pieces.get(first) else {
                panic!("advanced past the end of the file");
            };
            let left = piece.len() - offset;
            if cnt < left {
                self.at.1 += cnt;
                return;
            }
            cnt -= left;
            self.at = (first + 1, 0);
        }
    }
}

/// A change to a watched path, or a gap in the changes.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FsEvent {
    /// `path` was written, appended to, or renamed onto; its version is now
    /// `Version(revision)`.
    Written {
        /// The revision of the write.
        revision: u64,
        /// The path.
        path: String,
    },
    /// `path` was deleted, or renamed away.
    Deleted {
        /// The revision of the delete.
        revision: u64,
        /// The path.
        path: String,
    },
    /// Changes were lost: the replica serving the watch no longer held them, or the
    /// volume was recovered under a new epoch. Re-read the prefix; changes after
    /// `revision` follow.
    Resync {
        /// The revision changes resume after.
        revision: u64,
    },
}

impl FsEvent {
    /// The revision of the change, or the one a resync resumes after.
    pub fn revision(&self) -> u64 {
        match self {
            FsEvent::Written { revision, .. }
            | FsEvent::Deleted { revision, .. }
            | FsEvent::Resync { revision } => *revision,
        }
    }
}

/// A watch on the paths under a prefix, from [`Volume::watch`] or [`Volume::watch_from`].
#[derive(Debug)]
pub struct FsWatch<T: Transport> {
    changes: Changes<T>,
}

impl<T: Transport> FsWatch<T> {
    /// The revision the watch has delivered changes through.
    pub fn revision(&self) -> u64 {
        self.changes.revision()
    }

    /// The next change. Fails only once the volume is gone ([`VolumeError::NotFound`]) or
    /// the node shuts down; other failures are retried.
    pub async fn next(&mut self) -> Result<FsEvent, VolumeError> {
        Ok(match self.changes.next().await? {
            ChangeItem::Resync(revision) => FsEvent::Resync { revision },
            ChangeItem::Change(e) => {
                let path = String::from_utf8_lossy(&e.key).into_owned();
                match e.change {
                    Change::Put { .. } | Change::Append { .. } | Change::Move { .. } => {
                        FsEvent::Written {
                            revision: e.revision,
                            path,
                        }
                    }
                    Change::Delete => FsEvent::Deleted {
                        revision: e.revision,
                        path,
                    },
                }
            }
        })
    }
}

/// A lease's fence: its name and fencing token.
pub type Fence = (String, u64);

/// A handle on a volume. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Volume<T: Transport> {
    ns: Namespace<T>,
}

fn version_of(outcome: Outcome) -> Version {
    match outcome {
        Outcome::Written(v) | Outcome::Deleted(v) | Outcome::Moved(v) => v,
        // `Namespace::execute` turns refusals into errors; transactions aren't sent here.
        Outcome::Refused(_) | Outcome::Txn { .. } => Version::ABSENT,
    }
}

fn path_bytes(path: &str) -> Result<Bytes, VolumeError> {
    check_path(path)?;
    Ok(Bytes::copy_from_slice(path.as_bytes()))
}

impl<T: Transport> Volume<T> {
    /// A handle on `ns`, which must be a volume.
    pub fn new(ns: Namespace<T>) -> Result<Self, VolumeError> {
        if ns.record().kind != NamespaceKind::Volume {
            return Err(VolumeError::ConfigMismatch);
        }
        Ok(Self { ns })
    }

    /// The volume's name.
    pub fn name(&self) -> &str {
        self.ns.name()
    }

    /// The volume's namespace.
    pub fn namespace(&self) -> &Namespace<T> {
        &self.ns
    }

    /// Replace or create the file at `path` with `data`. Returns its new version.
    pub async fn write(&self, path: &str, data: Bytes) -> Result<Version, VolumeError> {
        let key = path_bytes(path)?;
        let reply = self.ns.execute(StoreOp::Put { key, value: data }).await?;
        Ok(version_of(reply.outcome))
    }

    /// Write `path` only if it is at version `expected` (`None`: only if absent). Returns
    /// its new version, or fails with [`VolumeError::VersionMismatch`] carrying its
    /// version.
    pub async fn write_if(
        &self,
        path: &str,
        expected: Option<Version>,
        data: Bytes,
    ) -> Result<Version, VolumeError> {
        let key = path_bytes(path)?;
        let op = StoreOp::Txn {
            compare: vec![Compare::version(&key, expected.unwrap_or(Version::ABSENT))],
            success: vec![TxnOp::Put {
                key: key.clone(),
                value: data,
            }],
            failure: vec![TxnOp::Version { key }],
        };
        let reply = self.ns.execute(op).await?;
        match reply.outcome {
            Outcome::Txn {
                succeeded: true,
                responses,
            } => match responses.first() {
                Some(TxnResponse::Written(v)) => Ok(*v),
                _ => Err(VolumeError::Config("unexpected transaction result".into())),
            },
            Outcome::Txn { responses, .. } => match responses.first() {
                Some(TxnResponse::Version(current)) => {
                    Err(VolumeError::VersionMismatch { current: *current })
                }
                _ => Err(VolumeError::Config("unexpected transaction result".into())),
            },
            _ => Err(VolumeError::Config("unexpected transaction result".into())),
        }
    }

    /// Replace or create `path` as the holder of the lease named in `fence`: refused with
    /// [`VolumeError::Fenced`] if a holder with a higher token has written.
    pub async fn write_fenced(
        &self,
        fence: Fence,
        path: &str,
        data: Bytes,
    ) -> Result<Version, VolumeError> {
        let key = path_bytes(path)?;
        let reply = self
            .ns
            .execute_fenced(StoreOp::Put { key, value: data }, Some(fence))
            .await?;
        Ok(version_of(reply.outcome))
    }

    /// Append `data` to the file at `path`, creating it if absent. Returns its new version.
    pub async fn append(&self, path: &str, data: Bytes) -> Result<Version, VolumeError> {
        let key = path_bytes(path)?;
        let reply = self.ns.execute(StoreOp::Append { key, data }).await?;
        Ok(version_of(reply.outcome))
    }

    /// Move the file at `from` to `to`, atomically, replacing any file at `to`. Fails with
    /// [`VolumeError::NotFound`] if `from` is absent. Returns the file's new version.
    pub async fn rename(&self, from: &str, to: &str) -> Result<Version, VolumeError> {
        let (from, to) = (path_bytes(from)?, path_bytes(to)?);
        let reply = self.ns.execute(StoreOp::Move { from, to }).await?;
        Ok(version_of(reply.outcome))
    }

    /// Delete the file at `path`. Returns the delete's revision, or [`Version::ABSENT`] if
    /// there was no such file.
    pub async fn delete(&self, path: &str) -> Result<Version, VolumeError> {
        let key = path_bytes(path)?;
        let reply = self.ns.execute(StoreOp::Delete { key }).await?;
        Ok(version_of(reply.outcome))
    }

    /// Read the file at `path` with the volume's default read mode.
    pub async fn read(&self, path: &str) -> Result<Option<FileContent>, VolumeError> {
        self.read_with(path, self.ns.record().spec.default_read)
            .await
    }

    /// Read the file at `path` with `mode`. A large file is read in pieces, all of one
    /// version.
    pub async fn read_with(
        &self,
        path: &str,
        mode: ReadMode,
    ) -> Result<Option<FileContent>, VolumeError> {
        check_path(path)?;
        let (found, _) = self.ns.read(path.as_bytes(), mode).await?;
        Ok(found.map(FileContent::new))
    }

    /// Every path that starts with `prefix`, in order, with the volume's default read mode.
    pub async fn list(&self, prefix: &str) -> Result<Vec<String>, VolumeError> {
        self.list_with(prefix, self.ns.record().spec.default_read)
            .await
    }

    /// [`list`](Self::list) with `mode`. A long listing is read in pages, each consistent
    /// at its own revision.
    pub async fn list_with(
        &self,
        prefix: &str,
        mode: ReadMode,
    ) -> Result<Vec<String>, VolumeError> {
        check_prefix(prefix)?;
        let mut paths = Vec::new();
        let mut after: Option<Bytes> = None;
        loop {
            let page = self
                .ns
                .list(prefix.as_bytes(), after.as_deref(), LIST_PAGE, mode)
                .await?;
            after = page.keys.last().map(|k| k.key.clone());
            paths.extend(
                page.keys
                    .into_iter()
                    .map(|k| String::from_utf8_lossy(&k.key).into_owned()),
            );
            if !page.more || after.is_none() {
                return Ok(paths);
            }
        }
    }

    /// Watch the paths under `prefix` from now on.
    pub async fn watch(&self, prefix: &str) -> Result<FsWatch<T>, VolumeError> {
        check_prefix(prefix)?;
        Ok(FsWatch {
            changes: self.ns.watch(prefix.as_bytes()).await?,
        })
    }

    /// Watch the paths under `prefix`, replaying the changes after `revision` first. If
    /// the replica serving the watch no longer holds them, it starts with
    /// [`FsEvent::Resync`].
    pub fn watch_from(&self, prefix: &str, revision: u64) -> Result<FsWatch<T>, VolumeError> {
        check_prefix(prefix)?;
        Ok(FsWatch {
            changes: self.ns.watch_from(prefix.as_bytes(), revision),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_rules() {
        for ok in ["a", "users/42.json", "a/b/c", "dot.file", "..x/y", "a b/ü"] {
            assert_eq!(check_path(ok), Ok(()), "{ok}");
        }
        let long = "x".repeat(1025);
        for bad in [
            "", "/a", "a/", "a//b", "./a", "a/./b", "a/..", "..", ".", &long,
        ] {
            assert_eq!(check_path(bad), Err(VolumeError::InvalidPath), "{bad:?}");
        }
        assert!(!valid_path(&[0xff, b'a']), "not UTF-8");
        for ok in ["", "users/", "users", "a/b/"] {
            assert_eq!(check_prefix(ok), Ok(()), "{ok}");
        }
        for bad in ["/", "a//", "/a/"] {
            assert_eq!(check_prefix(bad), Err(VolumeError::InvalidPath), "{bad:?}");
        }
    }

    #[test]
    fn file_content_is_a_buf_over_its_pieces() {
        let read = ValueRead {
            pieces: vec![
                Bytes::from("hel"),
                Bytes::new(),
                Bytes::from("lo, "),
                Bytes::from("world"),
            ],
            version: Version(7),
            len: 12,
        };
        let mut content = FileContent::new(read);
        assert_eq!((content.len(), content.version()), (12, Version(7)));
        assert_eq!(content.to_bytes(), Bytes::from("hello, world"));
        assert_eq!(content.remaining(), 12);
        assert_eq!(content.chunk(), b"hel");
        content.advance(4);
        assert_eq!(content.chunk(), b"o, ");
        assert_eq!(content.to_bytes(), Bytes::from("o, world"));
        let mut rest = vec![0u8; 8];
        content.copy_to_slice(&mut rest);
        assert_eq!(rest, b"o, world");
        assert_eq!(content.remaining(), 0);
        assert_eq!(content.to_bytes(), Bytes::new());
    }
}
