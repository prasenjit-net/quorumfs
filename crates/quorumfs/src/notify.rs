//! Notifications (feature `notifications`): small, best-effort notifications between nodes.

use std::fmt;
use std::sync::Arc;

use quorumfs_notify::NotifyNode;
use quorumfs_transport::QuicTransport;

pub use quorumfs_notify::{Delivery, Filter, Notification, NotificationId, Received};

use crate::Error;
use crate::runtime::RuntimeHost;

/// Publish and subscribe on this node, from [`Cluster::notifications`](crate::Cluster::notifications).
/// Cheap to clone; clones share the node.
///
/// Notifications are best-effort, in memory and at most once: not a message queue. Each one
/// stays in its publisher's memory until it is delivered or its TTL ends, and is lost if
/// the publisher stops first. A change feed that must not lose events is a KV or volume
/// watch. See [`guide::choosing_extensions`](crate::guide::choosing_extensions).
///
/// ```no_run
/// # async fn run(cluster: quorumfs::Cluster) -> Result<(), quorumfs::Error> {
/// use std::time::Duration;
/// use quorumfs::{Filter, Notification};
///
/// let n = cluster.notifications()?;
/// let mut work = n.subscribe("jobs", Filter::all().eq("tenant", "42")).await?;
/// n.publish("jobs", Notification::one_to_one("resize 7.png")
///     .attr("tenant", "42")
///     .ttl(Duration::from_secs(30))).await?;
/// let job = work.recv().await?;
/// println!("{} from {}", String::from_utf8_lossy(&job.payload), job.id.publisher());
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Notifications {
    node: Arc<NotifyNode<QuicTransport>>,
    host: Arc<RuntimeHost>,
}

impl fmt::Debug for Notifications {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Notifications")
            .field("process", &self.node.process())
            .finish_non_exhaustive()
    }
}

impl Notifications {
    pub(crate) fn new(node: Arc<NotifyNode<QuicTransport>>, host: Arc<RuntimeHost>) -> Self {
        Self { node, host }
    }

    /// Publish `notification` to `name`: 1 to 255 bytes, compared exactly. Returns its id
    /// once this node holds it, not once it is delivered.
    ///
    /// - A one-to-one notification goes to exactly one matching subscription, at most
    ///   once; if none matches yet, it waits for one until its TTL ends.
    /// - A one-to-many notification goes to every matching subscription, at most once
    ///   each, until its TTL ends, including subscriptions made after this call.
    ///
    /// Fails with [`Error::Config`] for an invalid name or TTL, [`Error::TooLarge`] for a
    /// payload over 64 KiB or attributes over 32 or 4 KiB, [`Error::Overloaded`] if
    /// this node's `notification_memory` can't hold it (nothing held is dropped for it),
    /// and [`Error::Shutdown`] once the node has left.
    pub async fn publish(
        &self,
        name: &str,
        notification: Notification,
    ) -> Result<NotificationId, Error> {
        Ok(self.node.publish(name, notification)?)
    }

    /// Subscribe to `name`, receiving the notifications published to it whose attributes
    /// match `filter`, from every node. [`Filter::all`] matches every one.
    ///
    /// The subscription is registered with every node at once, and from then on receives
    /// new notifications, the one-to-many notifications whose TTL hasn't ended, and the
    /// one-to-one notifications still waiting for a subscription. Dropping it ends it.
    ///
    /// Fails with [`Error::Config`] for an invalid name or a filter over 16 conditions or
    /// 4 KiB, [`Error::Overloaded`] if this node holds 256 subscriptions already, and
    /// [`Error::Shutdown`] once the node has left.
    pub async fn subscribe(&self, name: &str, filter: Filter) -> Result<Subscription, Error> {
        let inner = self.node.subscribe(name, filter)?;
        Ok(Subscription {
            inner,
            _host: self.host.clone(),
        })
    }
}

/// A subscription to a name, from [`Notifications::subscribe`]. Read it with
/// [`recv`](Self::recv). Dropping it ends it, and the notifications in its buffer are lost.
///
/// Its buffer holds up to 1,024 notifications or 4 MiB. When it is full, a one-to-one
/// notification is offered to another subscription instead, and a one-to-many one takes
/// the place of the oldest one-to-many notification in the buffer.
pub struct Subscription {
    inner: quorumfs_notify::Subscription,
    _host: Arc<RuntimeHost>,
}

impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl Subscription {
    /// The next notification, waiting for one if none is buffered. Never returns one whose
    /// TTL has ended. Fails with [`Error::Shutdown`] once the node has left or stopped.
    ///
    /// Cancel-safe: dropping the future loses nothing.
    pub async fn recv(&mut self) -> Result<Received, Error> {
        Ok(self.inner.recv().await?)
    }

    /// The next notification if one is buffered, without waiting.
    pub fn try_recv(&mut self) -> Result<Option<Received>, Error> {
        Ok(self.inner.try_recv()?)
    }

    /// The name it subscribes to.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Its filter.
    pub fn filter(&self) -> &Filter {
        self.inner.filter()
    }
}
