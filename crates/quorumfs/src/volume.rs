//! Volumes: replicated files (feature `volumes`).

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use quorumfs_store::NamespaceSpec;
use quorumfs_transport::QuicTransport;
use quorumfs_volume::VolumeError;

pub use quorumfs_volume::{FileContent, FsEvent};

use crate::lease::AbortOnDrop;
use crate::runtime::RuntimeHost;
use crate::{Error, Lease, ReadMode, Version};

/// A volume's settings, fixed when it is created. Every node that opens the volume with
/// [`Cluster::volume`](crate::Cluster::volume) must pass the same ones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VolumeConfig {
    pub(crate) spec: NamespaceSpec,
}

impl VolumeConfig {
    /// A volume holding up to `max_bytes` of paths plus contents. Each replica reserves
    /// `max_bytes + max_log_bytes` of its node's `store_memory`, which KV namespaces share.
    pub fn new(max_bytes: u64) -> Self {
        Self {
            spec: quorumfs_volume::volume_spec(max_bytes),
        }
    }

    /// Voters in the volume's Raft group, each on its own node. Default 3; odd numbers
    /// recommended.
    pub fn replicas(mut self, replicas: u8) -> Self {
        self.spec.replicas = replicas;
        self
    }

    /// Largest data in one write: path plus contents. Default 8 MiB, at most 8 MiB.
    pub fn max_write_bytes(mut self, bytes: u64) -> Self {
        self.spec.max_write_bytes = bytes;
        self
    }

    /// Cap on the unpurged log; a snapshot is taken at half of it. Default `max_bytes / 4`,
    /// at least 16 MiB.
    pub fn max_log_bytes(mut self, bytes: u64) -> Self {
        self.spec.max_log_bytes = bytes;
        self
    }

    /// Read mode when the caller doesn't pass one. Default [`ReadMode::Linearizable`].
    pub fn default_read(mut self, mode: ReadMode) -> Self {
        self.spec.default_read = mode;
        self
    }

    /// Node tag the replicas are spread across when possible; `None` turns spreading off.
    /// Default `zone`.
    pub fn spread_by(mut self, tag: Option<String>) -> Self {
        self.spec.spread_by = tag;
        self
    }

    /// How long a replica's node may go without a node lease before the replica is
    /// replaced on another node. A replica whose process restarted is replaced at once.
    /// Default 30 s.
    pub fn replace_after(mut self, grace: std::time::Duration) -> Self {
        self.spec.replace_after = grace;
        self
    }
}

/// A handle on a volume, from [`Cluster::volume`](crate::Cluster::volume). Cheap to clone.
///
/// Paths are UTF-8 and `/`-separated, with no leading `/`, no empty segments, no `.` or
/// `..` segments, and at most 1,024 bytes; anything else fails with [`Error::InvalidPath`].
/// Directories are implicit: [`list`](Self::list) returns every path under a prefix.
///
/// Every call works from any node, and a write returns once a majority of the replicas
/// holds it. Calls retry across leader changes, and a retried write takes effect once; a
/// write that fails with [`Error::Timeout`] may or may not have happened.
#[derive(Clone)]
pub struct Volume {
    inner: quorumfs_volume::Volume<QuicTransport>,
    host: Arc<RuntimeHost>,
}

impl fmt::Debug for Volume {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Volume")
            .field("name", &self.inner.name())
            .finish()
    }
}

impl Volume {
    pub(crate) fn new(
        inner: quorumfs_volume::Volume<QuicTransport>,
        host: Arc<RuntimeHost>,
    ) -> Self {
        Self { inner, host }
    }

    /// The volume's name.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Run `f` on the cluster's runtime, so callers on any runtime (or none) can await it.
    /// Dropping the returned future cancels the call.
    async fn run<R, F, Fut>(&self, f: F) -> Result<R, Error>
    where
        R: Send + 'static,
        F: FnOnce(quorumfs_volume::Volume<QuicTransport>) -> Fut,
        Fut: Future<Output = Result<R, VolumeError>> + Send + 'static,
    {
        let mut task = AbortOnDrop(self.host.handle.spawn(f(self.inner.clone())));
        Ok((&mut task.0)
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))??)
    }

    /// Replace or create the file at `path`. Returns its new version.
    pub async fn write(&self, path: &str, data: impl Into<Bytes>) -> Result<Version, Error> {
        let (path, data) = (path.to_owned(), data.into());
        self.run(move |v| async move { v.write(&path, data).await })
            .await
    }

    /// Write `path` only if it is at version `expected`; `None` writes it only if absent.
    /// Returns its new version, or fails with [`Error::NamespaceVersionMismatch`] carrying
    /// the version it is at.
    pub async fn write_if(
        &self,
        path: &str,
        expected: Option<Version>,
        data: impl Into<Bytes>,
    ) -> Result<Version, Error> {
        let (path, data) = (path.to_owned(), data.into());
        self.run(move |v| async move { v.write_if(&path, expected, data).await })
            .await
    }

    /// Replace or create `path` as the holder of `lease`: refused with [`Error::Fenced`]
    /// if a holder with a higher fencing token has written to the volume. Returns the
    /// file's new version.
    pub async fn write_fenced(
        &self,
        lease: &Lease,
        path: &str,
        data: impl Into<Bytes>,
    ) -> Result<Version, Error> {
        let fence = (lease.name().to_owned(), lease.fencing_token().get());
        let (path, data) = (path.to_owned(), data.into());
        self.run(move |v| async move { v.write_fenced(fence, &path, data).await })
            .await
    }

    /// Append `data` to the file at `path`, creating it if absent. Returns its new version.
    pub async fn append(&self, path: &str, data: impl Into<Bytes>) -> Result<Version, Error> {
        let (path, data) = (path.to_owned(), data.into());
        self.run(move |v| async move { v.append(&path, data).await })
            .await
    }

    /// Move the file at `from` to `to`, atomically, replacing any file at `to`. Fails with
    /// [`Error::NotFound`] if there is no file at `from`. Returns the file's new version.
    pub async fn rename(&self, from: &str, to: &str) -> Result<Version, Error> {
        let (from, to) = (from.to_owned(), to.to_owned());
        self.run(move |v| async move { v.rename(&from, &to).await })
            .await
    }

    /// Delete the file at `path`. Returns the delete's version, or [`Version::ABSENT`] if
    /// there was no such file.
    pub async fn delete(&self, path: &str) -> Result<Version, Error> {
        let path = path.to_owned();
        self.run(move |v| async move { v.delete(&path).await })
            .await
    }

    /// Read the file at `path` with the volume's default read mode.
    pub async fn read(&self, path: &str) -> Result<Option<FileContent>, Error> {
        let path = path.to_owned();
        self.run(move |v| async move { v.read(&path).await }).await
    }

    /// Read the file at `path` with `mode`.
    pub async fn read_with(
        &self,
        path: &str,
        mode: ReadMode,
    ) -> Result<Option<FileContent>, Error> {
        let path = path.to_owned();
        self.run(move |v| async move { v.read_with(&path, mode).await })
            .await
    }

    /// Every path that starts with `prefix`, in order. `prefix` is empty, a path, or a
    /// path followed by `/`.
    pub async fn list(&self, prefix: &str) -> Result<Vec<String>, Error> {
        let prefix = prefix.to_owned();
        self.run(move |v| async move { v.list(&prefix).await })
            .await
    }

    /// Watch the paths under `prefix`: every change after the call, in revision order.
    pub async fn watch(&self, prefix: &str) -> Result<FsWatch, Error> {
        let prefix = prefix.to_owned();
        let watch = self
            .run(move |v| async move { v.watch(&prefix).await })
            .await?;
        Ok(FsWatch::start(watch, &self.host))
    }

    /// Watch the paths under `prefix`, replaying the changes after `revision` first. If
    /// the replica serving the watch no longer holds them, the first event is
    /// [`FsEvent::Resync`]: re-read, then carry on.
    pub fn watch_from(&self, prefix: &str, revision: u64) -> Result<FsWatch, Error> {
        let watch = self.inner.watch_from(prefix, revision)?;
        Ok(FsWatch::start(watch, &self.host))
    }
}

/// A watch on the paths under a prefix, from [`Volume::watch`] or [`Volume::watch_from`].
///
/// Changes arrive in revision order. The watch reads from the closest replica and moves
/// to another if that one fails or is replaced, resuming after the last revision it
/// delivered. Dropping it stops the watch.
pub struct FsWatch {
    rx: tokio::sync::mpsc::Receiver<Result<FsEvent, Error>>,
    _task: AbortOnDrop<()>,
}

impl fmt::Debug for FsWatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FsWatch").finish_non_exhaustive()
    }
}

/// Events a watch buffers ahead of its reader.
const WATCH_BUFFER: usize = 256;

impl FsWatch {
    fn start(mut watch: quorumfs_volume::FsWatch<QuicTransport>, host: &RuntimeHost) -> Self {
        let (tx, rx) = tokio::sync::mpsc::channel(WATCH_BUFFER);
        let task = host.handle.spawn(async move {
            loop {
                let next = watch.next().await.map_err(Error::from);
                let done = next.is_err();
                if tx.send(next).await.is_err() || done {
                    return;
                }
            }
        });
        Self {
            rx,
            _task: AbortOnDrop(task),
        }
    }

    /// The next change. `None` once the watch has ended: after the volume was deleted
    /// ([`Error::NotFound`] is returned first) or the cluster shut down.
    pub async fn next(&mut self) -> Option<Result<FsEvent, Error>> {
        self.rx.recv().await
    }
}
