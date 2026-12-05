use std::fmt;
use std::sync::Arc;

use quorumfs_transport::QuicTransport;

use crate::Error;
use crate::runtime::RuntimeHost;

/// A lease's fencing token. Every grant of every lease gets a higher one, across control
/// leader changes and control-group recovery.
///
/// Pass it with every write to an external system, and have the system reject a token
/// lower than the highest it has seen: a paused former holder that wakes up and writes is
/// then refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FencingToken(u64);

impl FencingToken {
    /// The token as a `u64`, which most stores can compare natively.
    pub fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for FencingToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A spawned task that is aborted when its awaiting future is dropped.
#[derive(Debug)]
pub(crate) struct AbortOnDrop<T>(pub(crate) tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// App-level leadership: a lease held by this process, from [`Cluster::lead`].
///
/// Renewed in the background. Check [`is_held`](Self::is_held) before acting as leader,
/// and pass the [`fencing_token`](Self::fencing_token) with every write that must not
/// come from a former leader. Dropping the handle stops renewing it, and the lease expires
/// after its TTL; [`release`](Self::release) frees it at once.
///
/// [`Cluster::lead`]: crate::Cluster::lead
pub struct Lease {
    inner: Arc<quorumfs_control::Lease<QuicTransport>>,
    host: Arc<RuntimeHost>,
}

impl fmt::Debug for Lease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl Lease {
    pub(crate) fn new(
        inner: quorumfs_control::Lease<QuicTransport>,
        host: Arc<RuntimeHost>,
    ) -> Self {
        Self {
            inner: Arc::new(inner),
            host,
        }
    }

    /// The lease's name.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// This grant's fencing token.
    pub fn fencing_token(&self) -> FencingToken {
        FencingToken(self.inner.fencing_token())
    }

    /// Whether this process still holds the lease. Once `false`, it stays `false`.
    pub fn is_held(&self) -> bool {
        self.inner.is_held()
    }

    /// Resolve once the lease is lost: a renewal failed past the safety margin, the node
    /// lease was lost, the lease was released, or the node left the cluster.
    pub async fn lost(&self) {
        let inner = self.inner.clone();
        // Runs on the node's runtime, whose timers the lease uses. Aborted if this future
        // is dropped, so the task never keeps the lease alive past its handle.
        let mut task = AbortOnDrop(self.host.handle.spawn(async move { inner.lost().await }));
        let _ = (&mut task.0).await;
    }

    /// Free the lease now, so another process can take it without waiting out its TTL.
    pub async fn release(self) -> Result<(), Error> {
        let inner = self.inner.clone();
        self.host
            .handle
            .spawn(async move { inner.release().await })
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        Ok(())
    }
}
