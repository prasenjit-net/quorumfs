//! A history of notification publishes and receipts, with the checkers of DESIGN.md
//! (Testing strategy): at most once, expiry on the publisher's clock, and per-publisher
//! order of one-to-many notifications.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use quorumfs_membership::ProcessId;
use quorumfs_notify::{Delivery, Notification, NotificationId, NotifyError, Subscription};
use quorumfs_transport::Clock;
use tokio::task::AbortHandle;

use crate::{SimClock, SimCluster};

/// A notification that was published.
#[derive(Clone, Debug)]
pub struct Published {
    /// Its identity.
    pub id: NotificationId,
    /// Its delivery.
    pub delivery: Delivery,
    /// The publishing host.
    pub host: usize,
    /// The name it was published to.
    pub name: String,
    /// The publisher's clock when publish returned.
    pub clock_at: Duration,
    /// Its TTL.
    pub ttl: Duration,
}

/// A notification a subscription received.
#[derive(Clone, Debug)]
pub struct Receipt {
    /// What was received.
    pub id: NotificationId,
    /// The receiving host.
    pub host: usize,
    /// The receiving process.
    pub process: ProcessId,
    /// The subscription's id on that process.
    pub sub: u64,
    /// The publishing host's clock when `recv()` returned it.
    pub publisher_clock: Duration,
}

#[derive(Default)]
struct Log {
    published: BTreeMap<NotificationId, Published>,
    receipts: Vec<Receipt>,
}

/// Every publish and receipt of a simulation. Cheap to clone; clones share the log.
///
/// Hosts are found from a process's gossip address, so the publisher's clock can be read
/// at the moment of each receipt, whatever process runs on the host by then.
#[derive(Clone)]
pub struct NotifyLog {
    log: Arc<Mutex<Log>>,
    clocks: Arc<Vec<Arc<SimClock>>>,
    hosts: Arc<HashMap<SocketAddr, usize>>,
}

impl NotifyLog {
    /// An empty log for `cluster`'s hosts.
    pub fn new(cluster: &SimCluster) -> Self {
        let clocks = (0..cluster.len())
            .map(|i| cluster.node(i).clock.clone())
            .collect();
        let hosts = (0..cluster.len())
            .map(|i| (cluster.node(i).gossip, i))
            .collect();
        Self {
            log: Arc::default(),
            clocks: Arc::new(clocks),
            hosts: Arc::new(hosts),
        }
    }

    fn host_of(&self, process: ProcessId) -> usize {
        self.hosts[&process.addr]
    }

    /// Publish `notification` to `name` from host `host` and record it.
    pub fn publish(
        &self,
        cluster: &SimCluster,
        host: usize,
        name: &str,
        notification: Notification,
    ) -> Result<NotificationId, NotifyError> {
        let delivery = notification.delivery();
        let ttl = notification.time_to_live();
        let id = cluster.notify(host).publish(name, notification)?;
        let clock_at = self.clocks[host].now();
        self.log.lock().expect("notify log lock").published.insert(
            id,
            Published {
                id,
                delivery,
                host,
                name: name.to_owned(),
                clock_at,
                ttl,
            },
        );
        Ok(id)
    }

    /// Record everything `sub`, a subscription of host `host`, receives, until it ends or
    /// the task is aborted.
    pub fn follow(&self, cluster: &SimCluster, host: usize, mut sub: Subscription) -> AbortHandle {
        let process = cluster.notify(host).process();
        let log = self.clone();
        tokio::spawn(async move {
            while let Ok(received) = sub.recv().await {
                let publisher_clock = log.clocks[log.host_of(received.id.publisher())].now();
                log.log
                    .lock()
                    .expect("notify log lock")
                    .receipts
                    .push(Receipt {
                        id: received.id,
                        host,
                        process,
                        sub: sub.id(),
                        publisher_clock,
                    });
            }
        })
        .abort_handle()
    }

    /// Every publish so far.
    pub fn published(&self) -> Vec<Published> {
        let log = self.log.lock().expect("notify log lock");
        log.published.values().cloned().collect()
    }

    /// Every receipt so far, in the order `recv()` returned them.
    pub fn receipts(&self) -> Vec<Receipt> {
        self.log.lock().expect("notify log lock").receipts.clone()
    }

    /// Receipts of notification `id`.
    pub fn receipts_of(&self, id: NotificationId) -> Vec<Receipt> {
        let log = self.log.lock().expect("notify log lock");
        log.receipts
            .iter()
            .filter(|r| r.id == id)
            .cloned()
            .collect()
    }

    /// Run every check.
    pub fn check(&self) -> Result<(), String> {
        self.check_at_most_once()?;
        self.check_expiry()?;
        self.check_order()
    }

    /// Each one-to-one notification is received at most once across all subscriptions,
    /// and each one-to-many notification at most once per subscription. Every receipt
    /// is of a recorded publish.
    pub fn check_at_most_once(&self) -> Result<(), String> {
        let log = self.log.lock().expect("notify log lock");
        let mut seen: HashMap<NotificationId, Vec<(ProcessId, u64)>> = HashMap::new();
        for r in &log.receipts {
            let Some(p) = log.published.get(&r.id) else {
                return Err(format!("{} was received but never published", r.id));
            };
            let subs = seen.entry(r.id).or_default();
            let sub = (r.process, r.sub);
            match p.delivery {
                Delivery::OneToOne if !subs.is_empty() => {
                    return Err(format!(
                        "one-to-one {} received by {:?} and {sub:?}",
                        r.id, subs[0]
                    ));
                }
                _ if subs.contains(&sub) => {
                    return Err(format!("{} received twice by {sub:?}", r.id));
                }
                _ => subs.push(sub),
            }
        }
        Ok(())
    }

    /// No notification is received after its TTL ended, on its publisher's clock.
    pub fn check_expiry(&self) -> Result<(), String> {
        let log = self.log.lock().expect("notify log lock");
        for r in &log.receipts {
            let p = &log.published[&r.id];
            let expires = p.clock_at + p.ttl;
            if r.publisher_clock > expires {
                return Err(format!(
                    "{} received at {:?} on its publisher's clock, after it expired at {:?}",
                    r.id, r.publisher_clock, expires
                ));
            }
        }
        Ok(())
    }

    /// Each subscription receives each publisher's one-to-many notifications in publish
    /// order. One-to-one notifications may come out of order: one offered again, after a
    /// refusal or an offer that wasn't sent, may come after newer ones.
    pub fn check_order(&self) -> Result<(), String> {
        let log = self.log.lock().expect("notify log lock");
        let mut newest: HashMap<(ProcessId, u64, ProcessId), u64> = HashMap::new();
        for r in &log.receipts {
            if log.published[&r.id].delivery != Delivery::OneToMany {
                continue;
            }
            let key = (r.process, r.sub, r.id.publisher());
            let seq = r.id.seq();
            if let Some(prev) = newest.insert(key, seq)
                && prev >= seq
            {
                return Err(format!(
                    "subscription {:?} received seq {seq} after {prev} from {}",
                    (r.process, r.sub),
                    r.id.publisher()
                ));
            }
        }
        Ok(())
    }
}
