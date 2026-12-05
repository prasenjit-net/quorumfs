use std::sync::Arc;
use std::time::Duration;

use quorumfs_transport::Transport;
use tokio::sync::watch;
use tokio::task::AbortHandle;

use crate::ControlError;
use crate::control::{Inner, NodeLease, RETRY};
use crate::rpc::{Request, Response};

/// A held lease's own state, shared by its handle and its renewal task.
pub(crate) struct LeaseShared {
    pub(crate) name: String,
    pub(crate) token: u64,
    pub(crate) ttl: Duration,
    /// The node lease's epoch when the lease was granted: a lapse of the node lease since
    /// then ends this lease too.
    pub(crate) node_epoch: u64,
    /// Local clock time until which the lease is held; `None` once lost, for good.
    pub(crate) until: watch::Sender<Option<Duration>>,
}

impl LeaseShared {
    pub(crate) fn lose(&self) {
        self.until.send_replace(None);
    }

    /// Hold until `until`, if still held and that is later.
    fn extend(&self, until: Duration) {
        self.until.send_if_modified(|current| match current {
            Some(old) if *old < until => {
                *old = until;
                true
            }
            _ => false,
        });
    }
}

/// A lease held by this process: app-level leadership with a fencing token.
///
/// It is renewed in the background every third of its TTL. It counts as held until
/// `ttl − lease_margin` after the last successful renewal was sent, and never longer than
/// this node's node lease: by then the control leader may grant it to someone else. Once
/// lost, it stays lost; call `lead` again for a new grant, with a higher token.
///
/// Dropping the handle stops the renewals without releasing: the lease expires after its
/// TTL. Call [`release`](Self::release) to free it at once.
pub struct Lease<T: Transport> {
    pub(crate) shared: Arc<LeaseShared>,
    pub(crate) inner: Arc<Inner<T>>,
    pub(crate) renew: AbortHandle,
}

impl<T: Transport> std::fmt::Debug for Lease<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lease")
            .field("name", &self.shared.name)
            .field("token", &self.shared.token)
            .field("held", &self.is_held())
            .finish()
    }
}

impl<T: Transport> Drop for Lease<T> {
    fn drop(&mut self) {
        self.renew.abort();
        self.shared.lose();
    }
}

impl<T: Transport> Lease<T> {
    /// The lease's name.
    pub fn name(&self) -> &str {
        &self.shared.name
    }

    /// The fencing token: higher than every token granted for any lease before this grant.
    /// Pass it with every write to an external system, and have the system reject tokens
    /// lower than the highest it has seen.
    pub fn fencing_token(&self) -> u64 {
        self.shared.token
    }

    /// The local clock time until which the lease is held, or `None` if it is lost.
    fn held_until(&self) -> Option<Duration> {
        let own = (*self.shared.until.borrow())?;
        let NodeLease { until, epoch } = *self.inner.lease.borrow();
        if epoch != self.shared.node_epoch {
            return None;
        }
        Some(own.min(until?))
    }

    /// Whether the lease is held now. Once this returns `false`, it never returns `true`
    /// again.
    pub fn is_held(&self) -> bool {
        match self.held_until() {
            Some(until) if self.inner.clock.now() < until => true,
            _ => {
                self.shared.lose();
                false
            }
        }
    }

    /// Resolve once the lease is lost: a renewal failed past the margin, the node lease was
    /// lost, the lease was released, or this node left.
    pub async fn lost(&self) {
        let mut own = self.shared.until.subscribe();
        let mut node = self.inner.lease.subscribe();
        loop {
            if !self.is_held() {
                return;
            }
            let Some(until) = self.held_until() else {
                return;
            };
            let left = until.saturating_sub(self.inner.clock.now());
            tokio::select! {
                _ = tokio::time::sleep(self.inner.clock.to_runtime(left)) => {}
                changed = own.changed() => if changed.is_err() { return },
                changed = node.changed() => if changed.is_err() { return },
            }
        }
    }

    /// Free the lease now, so another process can take it without waiting out the TTL.
    /// It is lost from the moment this is called.
    pub async fn release(&self) -> Result<(), ControlError> {
        self.renew.abort();
        self.shared.lose();
        let request = Request::Release {
            process: self.inner.process,
            name: self.shared.name.clone(),
            token: self.shared.token,
        };
        // Past the TTL the lease has expired anyway.
        let deadline = self.inner.clock.now() + self.shared.ttl;
        loop {
            match self.inner.request(&request).await {
                Ok(Response::Released | Response::Rejected(_)) => return Ok(()),
                other if self.inner.clock.now() >= deadline => {
                    return Err(ControlError::Unavailable(format!(
                        "releasing {}: {other:?}",
                        self.shared.name
                    )));
                }
                _ => tokio::time::sleep(RETRY).await,
            }
        }
    }
}

/// Renew a lease every third of its TTL until it is lost.
pub(crate) async fn renew<T: Transport>(
    inner: Arc<Inner<T>>,
    shared: Arc<LeaseShared>,
    mut last_sent: Duration,
) {
    let clock = inner.clock.clone();
    let held_for = shared.ttl.saturating_sub(inner.settings.lease_margin);
    let request = Request::RenewNamed {
        process: inner.process,
        name: shared.name.clone(),
        token: shared.token,
    };
    let renewed = metrics::counter!(
        "quorumfs_lease_renewals_total", "lease" => "named", "result" => "ok"
    );
    let failed = metrics::counter!(
        "quorumfs_lease_renewals_total", "lease" => "named", "result" => "failed"
    );
    let lost = metrics::counter!("quorumfs_leases_lost_total");
    loop {
        let wait = (last_sent + shared.ttl / 3).saturating_sub(clock.now());
        tokio::time::sleep(clock.to_runtime(wait)).await;
        loop {
            clock.until_running().await;
            let sent = clock.now();
            // Copied out: the guard must not be held into `lose`.
            let until = *shared.until.borrow();
            match until {
                Some(until) if sent < until => {}
                // Lapsed: a later renewal must not revive it.
                _ => {
                    lost.increment(1);
                    shared.lose();
                    return;
                }
            }
            match inner.request(&request).await {
                Ok(Response::Renewed) => {
                    renewed.increment(1);
                    shared.extend(sent + held_for);
                    last_sent = sent;
                    break;
                }
                Ok(Response::Rejected(reason)) => {
                    tracing::info!(lease = %shared.name, %reason, "lease lost");
                    lost.increment(1);
                    shared.lose();
                    return;
                }
                other => {
                    failed.increment(1);
                    tracing::debug!(lease = %shared.name, ?other, "lease renewal failed");
                    tokio::time::sleep(RETRY).await;
                }
            }
        }
    }
}
