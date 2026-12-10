//! A node's notification service: the publisher's held notifications and the registrations
//! of its peers' subscriptions, one ordered sending task per subscriber process, and the
//! handler that registers peers' subscriptions and takes deliveries.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_membership::{Membership, MembershipEvent, ProcessId};
use quorumfs_transport::{Clock, Incoming, Transport, TransportError};
use tokio::sync::{Notify, mpsc};
use tokio::task::AbortHandle;

use crate::model::{
    Delivery, Filter, MAX_SUBSCRIPTIONS, Notification, NotificationId, NotifyError, attr_bytes,
    attrs_fit, check_name,
};
use crate::subscription::{Subscribers, Subscription};
use crate::wire::{NOTIFY_SERVICE, Outcome, Refusal, Request, Response, WireItem, WireSub, encode};

/// Bytes each held notification counts against the memory budget besides its name,
/// attributes and payload.
pub const ENTRY_OVERHEAD: u64 = 256;
/// How often the publisher expires notifications and retries one-to-one offers.
const TICK: Duration = Duration::from_millis(50);
/// Notifications batched into one delivery request, at most.
const MAX_BATCH: usize = 64;
/// Payload and attribute bytes in one delivery request, at most.
const MAX_BATCH_BYTES: usize = 4 << 20;
/// A notification with less time left than this isn't sent: it would expire on the way.
const MIN_SEND_WINDOW: Duration = Duration::from_millis(10);

/// A node's notification settings.
#[derive(Clone, Debug)]
pub struct NotifySettings {
    /// Bytes this node may hold for notifications it published and hasn't delivered yet.
    pub memory: u64,
    /// How often this node renews its registration with every peer.
    pub renew_every: Duration,
    /// How long a publisher keeps a registration that isn't renewed: three renewals,
    /// plus slack.
    pub registration_ttl: Duration,
    /// The longest one delivery or registration request waits for its response.
    pub rpc_timeout: Duration,
    /// How long a one-to-one notification that no subscription took waits before it is
    /// offered again, unless a matching subscription registers first.
    pub retry_after: Duration,
    /// The assumed bound on how much faster or slower a node's clock runs than real time.
    pub max_clock_drift: f64,
}

impl NotifySettings {
    /// Defaults for a node with `memory` bytes.
    pub fn new(memory: u64) -> Self {
        Self {
            memory,
            renew_every: Duration::from_secs(2),
            registration_ttl: Duration::from_secs(7),
            rpc_timeout: Duration::from_secs(1),
            retry_after: Duration::from_millis(250),
            max_clock_drift: 0.01,
        }
    }
}

/// What a node's notification service holds now.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NotifyStats {
    /// Notifications it published that it still holds.
    pub held: usize,
    /// Bytes they count against the budget.
    pub held_bytes: u64,
    /// Its own subscriptions.
    pub subscriptions: usize,
    /// Processes whose subscriptions are registered with it, itself included.
    pub registered: usize,
}

/// A subscription on some process: the process and the subscription's id there.
type Target = (ProcessId, u64);

/// A peer's (or this node's own) registered subscriptions.
struct Registration {
    version: u64,
    /// When it was last renewed, on this node's clock.
    renewed: Duration,
    /// Where the process's transport listens; `None` for this node.
    addr: Option<SocketAddr>,
    subs: Vec<WireSub>,
    /// A one-to-many delivery to it wasn't sent: look again at the next renewal.
    rescan: bool,
}

impl Registration {
    fn matching<'a>(
        &'a self,
        name: &'a str,
        attrs: &'a BTreeMap<String, String>,
    ) -> impl Iterator<Item = u64> + 'a {
        self.subs
            .iter()
            .filter(move |s| s.name == name && s.filter.matches(attrs))
            .map(|s| s.id)
    }
}

/// Where a held notification stands with its subscriptions.
enum Fanout {
    OneToOne {
        /// The subscription it is offered to now.
        offered: Option<Target>,
        /// Subscriptions that refused it or couldn't be reached, until the next retry.
        tried: HashSet<Target>,
        /// Subscriptions that can never take it.
        never: HashSet<Target>,
        /// When to clear `tried` and offer it again, if no subscription took it.
        retry_at: Option<Duration>,
    },
    OneToMany {
        /// Subscriptions that have it, may have it, or refused it.
        done: HashSet<Target>,
        /// Subscriptions it is on its way to.
        sending: HashSet<Target>,
    },
}

struct Held {
    name: String,
    delivery: Delivery,
    attrs: BTreeMap<String, String>,
    payload: Bytes,
    /// When it expires, on this node's clock.
    expires: Duration,
    bytes: u64,
    fanout: Fanout,
}

/// Notifications for one subscriber process, in the order they are to be sent.
struct Job {
    seq: u64,
    subs: Vec<u64>,
}

#[derive(Default)]
struct State {
    stopped: bool,
    next_seq: u64,
    held: BTreeMap<u64, Held>,
    held_bytes: u64,
    registrations: BTreeMap<ProcessId, Registration>,
    senders: HashMap<ProcessId, mpsc::UnboundedSender<Job>>,
    /// Rotates one-to-one offers among matching subscriptions.
    rotation: u64,
    /// The number of the last delivery request sent, to any process.
    requests: u64,
}

/// What became of one offer to one subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Accepted,
    Refused(Refusal),
    /// Never reached the subscription.
    NotSent,
    /// May have reached it.
    Unknown,
}

impl Fate {
    fn label(self) -> &'static str {
        match self {
            Fate::Accepted => "accepted",
            Fate::Refused(_) => "refused",
            Fate::NotSent => "not_sent",
            Fate::Unknown => "unknown",
        }
    }
}

struct Inner<T: Transport> {
    membership: Arc<Membership>,
    transport: T,
    clock: Arc<dyn Clock>,
    settings: NotifySettings,
    process: ProcessId,
    runtime: tokio::runtime::Handle,
    subscribers: Arc<Subscribers>,
    state: Mutex<State>,
    stopped: AtomicBool,
    /// Woken by a one-to-one notification that waits for a retry.
    retry: Notify,
}

/// A node's notification service.
pub struct NotifyNode<T: Transport> {
    inner: Arc<Inner<T>>,
    tasks: Vec<AbortHandle>,
}

impl<T: Transport> std::fmt::Debug for NotifyNode<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NotifyNode")
            .field("process", &self.inner.process)
            .finish_non_exhaustive()
    }
}

impl<T: Transport> Drop for NotifyNode<T> {
    fn drop(&mut self) {
        self.abort();
    }
}

impl<T: Transport> NotifyNode<T> {
    /// Start the service on transport service 6. Must be called inside the tokio runtime
    /// that is to run its tasks.
    pub fn start(
        membership: Arc<Membership>,
        transport: T,
        clock: Arc<dyn Clock>,
        settings: NotifySettings,
    ) -> Result<Self, NotifyError> {
        if !(0.0..0.3).contains(&settings.max_clock_drift) {
            return Err(NotifyError::Config(
                "max_clock_drift must be at least 0 and below 0.3".into(),
            ));
        }
        let incoming = transport
            .serve(NOTIFY_SERVICE)
            .map_err(|e| NotifyError::Config(format!("serving notification traffic: {e}")))?;
        let process = membership.local_id().process();
        let subscribers = Arc::new(Subscribers::new(
            process,
            clock.clone(),
            settings.max_clock_drift,
        ));
        let inner = Arc::new(Inner {
            membership,
            transport,
            clock,
            settings,
            process,
            runtime: tokio::runtime::Handle::current(),
            subscribers,
            state: Mutex::new(State {
                next_seq: 1,
                ..State::default()
            }),
            stopped: AtomicBool::new(false),
            retry: Notify::new(),
        });
        let tasks = vec![
            tokio::spawn(inner.clone().serve(incoming)).abort_handle(),
            tokio::spawn(inner.clone().register_loop()).abort_handle(),
            tokio::spawn(inner.clone().membership_loop()).abort_handle(),
            tokio::spawn(inner.clone().tick_loop()).abort_handle(),
        ];
        Ok(Self { inner, tasks })
    }

    /// This node's process.
    pub fn process(&self) -> ProcessId {
        self.inner.process
    }

    /// Publish `notification` to `name`. Returns once this node holds it, not once it is
    /// delivered.
    ///
    /// Fails with `Config` for an invalid name or TTL, `TooLarge` for a payload or
    /// attributes over their limits, `Overloaded` if this node's memory budget can't hold
    /// it, and `Shutdown` once the node has stopped.
    pub fn publish(
        &self,
        name: &str,
        notification: Notification,
    ) -> Result<NotificationId, NotifyError> {
        check_name(name)?;
        notification.check()?;
        self.inner.publish(name, notification)
    }

    /// Subscribe to `name`, receiving the notifications whose attributes match `filter`.
    /// The subscription is registered with every peer at once; a notification published
    /// before then reaches it only if it is one-to-many and its TTL hasn't ended, or
    /// one-to-one and still waiting for a subscription.
    ///
    /// Fails with `Config` for an invalid name or filter, `Overloaded` if this node holds
    /// 256 subscriptions already, and `Shutdown` once the node has stopped.
    pub fn subscribe(&self, name: &str, filter: Filter) -> Result<Subscription, NotifyError> {
        self.inner.subscribers.subscribe(name, filter)
    }

    /// What the service holds now.
    pub fn stats(&self) -> NotifyStats {
        let state = self.inner.state();
        NotifyStats {
            held: state.held.len(),
            held_bytes: state.held_bytes,
            subscriptions: self.inner.subscribers.count(),
            registered: state.registrations.len(),
        }
    }

    /// The processes whose subscriptions are registered here, with their subscription
    /// ids.
    pub fn registrations(&self) -> BTreeMap<ProcessId, Vec<u64>> {
        self.inner
            .state()
            .registrations
            .iter()
            .map(|(p, r)| (*p, r.subs.iter().map(|s| s.id).collect()))
            .collect()
    }

    /// Leave: end local subscriptions with `Shutdown`, drop held notifications, and send
    /// an empty registration to every peer, waiting for their answers up to the RPC
    /// timeout. Nothing is handed off.
    pub async fn leave(&self) {
        let inner = &self.inner;
        let version = inner.stop();
        let process = inner.process;
        let peers = inner.peers();
        let request = Bytes::from(encode(&Request::Register {
            process,
            version,
            subs: Vec::new(),
        }));
        let sends: Vec<_> = peers
            .into_iter()
            .map(|(_, addr)| {
                let transport = inner.transport.clone();
                let request = request.clone();
                let timeout = inner.settings.rpc_timeout;
                tokio::spawn(async move {
                    let _ = transport
                        .request(addr, NOTIFY_SERVICE, request, timeout)
                        .await;
                })
            })
            .collect();
        for send in sends {
            let _ = send.await;
        }
        self.abort();
    }

    /// Stop at once, without telling peers: subscriptions end with `Shutdown` and held
    /// notifications are dropped.
    pub fn abort(&self) {
        self.inner.stop();
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl<T: Transport> Inner<T> {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("notify state lock")
    }

    /// Stop taking and sending notifications. Returns the version of the empty set.
    fn stop(&self) -> u64 {
        self.stopped.store(true, Ordering::Release);
        let version = self.subscribers.stop();
        let mut state = self.state();
        state.stopped = true;
        state.held.clear();
        state.held_bytes = 0;
        state.registrations.clear();
        state.senders.clear();
        version
    }

    /// Live peers with their transport addresses.
    fn peers(&self) -> Vec<(ProcessId, SocketAddr)> {
        self.membership
            .members()
            .into_iter()
            .filter_map(|m| Some((m.id.process(), m.meta?.data_addr)))
            .collect()
    }

    fn addr_of(&self, process: ProcessId) -> Option<SocketAddr> {
        self.membership
            .members()
            .into_iter()
            .find(|m| m.id.process() == process)
            .and_then(|m| m.meta.map(|meta| meta.data_addr))
    }

    // ---- Publishing ----

    fn publish(
        self: &Arc<Self>,
        name: &str,
        notification: Notification,
    ) -> Result<NotificationId, NotifyError> {
        let now = self.clock.now();
        let mut state = self.state();
        if state.stopped {
            return Err(NotifyError::Shutdown);
        }
        let bytes = (name.len() + notification.payload.len() + attr_bytes(&notification.attrs))
            as u64
            + ENTRY_OVERHEAD;
        if state.held_bytes + bytes > self.settings.memory {
            return Err(NotifyError::Overloaded);
        }
        let seq = state.next_seq;
        state.next_seq += 1;
        let delivery = notification.delivery;
        let fanout = match delivery {
            Delivery::OneToOne => Fanout::OneToOne {
                offered: None,
                tried: HashSet::new(),
                never: HashSet::new(),
                retry_at: None,
            },
            Delivery::OneToMany => Fanout::OneToMany {
                done: HashSet::new(),
                sending: HashSet::new(),
            },
        };
        state.held.insert(
            seq,
            Held {
                name: name.to_owned(),
                delivery,
                attrs: notification.attrs,
                payload: notification.payload,
                expires: now + notification.ttl,
                bytes,
                fanout,
            },
        );
        state.held_bytes += bytes;
        metrics::counter!("quorumfs_notifications_published_total", "delivery" => delivery.label())
            .increment(1);
        self.offer(&mut state, seq, None, now);
        Ok(NotificationId::new(self.process, seq))
    }

    /// Offer notification `seq` to the subscriptions that should have it now, of every
    /// registration or only of `only`'s.
    fn offer(
        self: &Arc<Self>,
        state: &mut State,
        seq: u64,
        only: Option<ProcessId>,
        now: Duration,
    ) {
        let rotation = state.rotation;
        let State {
            held,
            registrations,
            ..
        } = &mut *state;
        let Some(h) = held.get_mut(&seq) else {
            return;
        };
        if h.expires <= now {
            return;
        }
        let mut jobs: Vec<(ProcessId, Vec<u64>)> = Vec::new();
        let mut rotated = false;
        match &mut h.fanout {
            Fanout::OneToMany { done, sending } => {
                for (process, reg) in registrations.iter() {
                    if only.is_some_and(|p| p != *process) {
                        continue;
                    }
                    let subs: Vec<u64> = reg
                        .matching(&h.name, &h.attrs)
                        .filter(|id| {
                            let t = (*process, *id);
                            !done.contains(&t) && !sending.contains(&t)
                        })
                        .collect();
                    if !subs.is_empty() {
                        sending.extend(subs.iter().map(|id| (*process, *id)));
                        jobs.push((*process, subs));
                    }
                }
            }
            Fanout::OneToOne {
                offered,
                tried,
                never,
                retry_at,
            } => {
                if offered.is_some() {
                    return;
                }
                let candidates: Vec<Target> = registrations
                    .iter()
                    .flat_map(|(process, reg)| {
                        reg.matching(&h.name, &h.attrs)
                            .map(move |id| (*process, id))
                    })
                    .filter(|t| !tried.contains(t) && !never.contains(t))
                    .collect();
                if candidates.is_empty() {
                    if retry_at.is_none() {
                        *retry_at = Some(now + self.settings.retry_after);
                        self.retry.notify_one();
                    }
                    return;
                }
                let target = candidates[(rotation % candidates.len() as u64) as usize];
                rotated = true;
                *offered = Some(target);
                jobs.push((target.0, vec![target.1]));
            }
        }
        if rotated {
            state.rotation = state.rotation.wrapping_add(1);
        }
        for (process, subs) in jobs {
            self.enqueue(state, process, Job { seq, subs });
        }
    }

    /// Queue a job on `process`'s sending task, starting it if needed.
    fn enqueue(self: &Arc<Self>, state: &mut State, process: ProcessId, job: Job) {
        let tx = state.senders.entry(process).or_insert_with(|| {
            let (tx, rx) = mpsc::unbounded_channel();
            self.runtime.spawn(self.clone().send_loop(process, rx));
            tx
        });
        if let Err(mpsc::error::SendError(job)) = tx.send(job) {
            // Its task ended; start another.
            state.senders.remove(&process);
            self.enqueue(state, process, job);
        }
    }

    /// Offer every held notification that should reach `process`'s subscriptions, and
    /// every one-to-one notification waiting for a subscription.
    fn offer_all(self: &Arc<Self>, state: &mut State, process: ProcessId, now: Duration) {
        let seqs: Vec<(u64, Delivery)> = state.held.iter().map(|(s, h)| (*s, h.delivery)).collect();
        for (seq, delivery) in seqs {
            match delivery {
                Delivery::OneToOne => self.offer(state, seq, None, now),
                Delivery::OneToMany => self.offer(state, seq, Some(process), now),
            }
        }
    }

    /// Record what became of a job.
    fn settle(self: &Arc<Self>, process: ProcessId, seq: u64, fates: Vec<(u64, Fate)>) {
        let now = self.clock.now();
        let mut state = self.state();
        let mut reoffer = false;
        let mut rescan = false;
        let Some(h) = state.held.get_mut(&seq) else {
            return;
        };
        let delivery = h.delivery;
        let mut delivered = false;
        for (sub, fate) in fates {
            metrics::counter!(
                "quorumfs_notifications_delivered_total",
                "delivery" => delivery.label(),
                "result" => fate.label()
            )
            .increment(1);
            let target = (process, sub);
            match &mut h.fanout {
                Fanout::OneToOne {
                    offered,
                    tried,
                    never,
                    ..
                } => {
                    if *offered != Some(target) {
                        continue;
                    }
                    *offered = None;
                    match fate {
                        Fate::Accepted | Fate::Unknown => delivered = true,
                        Fate::Refused(why) if why.is_final() => {
                            never.insert(target);
                            reoffer = true;
                        }
                        Fate::Refused(_) | Fate::NotSent => {
                            tried.insert(target);
                            reoffer = true;
                        }
                    }
                }
                Fanout::OneToMany { done, sending } => {
                    sending.remove(&target);
                    match fate {
                        Fate::NotSent => rescan = true,
                        _ => {
                            done.insert(target);
                        }
                    }
                }
            }
        }
        if delivered {
            let h = state.held.remove(&seq).expect("held");
            state.held_bytes -= h.bytes;
        } else if reoffer {
            self.offer(&mut state, seq, None, now);
        }
        if rescan && let Some(reg) = state.registrations.get_mut(&process) {
            reg.rescan = true;
        }
    }

    /// A job that wasn't sent, because the notification is about to expire: leave it to
    /// expire.
    fn skip(&self, process: ProcessId, seq: u64, subs: &[u64]) {
        let mut state = self.state();
        let Some(h) = state.held.get_mut(&seq) else {
            return;
        };
        let expires = h.expires;
        match &mut h.fanout {
            Fanout::OneToOne {
                offered, retry_at, ..
            } => {
                if subs.iter().any(|sub| *offered == Some((process, *sub))) {
                    *offered = None;
                    *retry_at = Some(expires);
                }
            }
            Fanout::OneToMany { sending, .. } => {
                for sub in subs {
                    sending.remove(&(process, *sub));
                }
            }
        }
    }

    /// Expire notifications and retry one-to-one offers that are due.
    fn tick(self: &Arc<Self>) -> Option<Duration> {
        let now = self.clock.now();
        let mut state = self.state();
        let expired: Vec<u64> = state
            .held
            .iter()
            .filter(|(_, h)| h.expires <= now)
            .map(|(seq, _)| *seq)
            .collect();
        for seq in expired {
            let h = state.held.remove(&seq).expect("held");
            state.held_bytes -= h.bytes;
            metrics::counter!("quorumfs_notifications_expired_total", "delivery" => h.delivery.label())
                .increment(1);
        }
        let due: Vec<u64> = state
            .held
            .iter_mut()
            .filter_map(|(seq, h)| match &mut h.fanout {
                Fanout::OneToOne {
                    offered: None,
                    tried,
                    retry_at,
                    ..
                } if retry_at.is_some_and(|at| at <= now) && h.expires > now => {
                    tried.clear();
                    *retry_at = None;
                    Some(*seq)
                }
                _ => None,
            })
            .collect();
        for seq in due {
            self.offer(&mut state, seq, None, now);
        }
        // The next time something is due.
        state
            .held
            .values()
            .flat_map(|h| {
                let retry = match &h.fanout {
                    Fanout::OneToOne {
                        offered: None,
                        retry_at,
                        ..
                    } => *retry_at,
                    _ => None,
                };
                [Some(h.expires), retry]
            })
            .flatten()
            .min()
            .map(|at| at.saturating_sub(now))
    }

    async fn tick_loop(self: Arc<Self>) {
        loop {
            self.clock.until_running().await;
            let next = self
                .tick()
                .map_or(TICK, |d| d.clamp(Duration::from_millis(1), TICK));
            tokio::select! {
                _ = tokio::time::sleep(self.clock.to_runtime(next)) => {}
                _ = self.retry.notified() => {}
            }
        }
    }

    /// Send `process`'s jobs, in order, batching what has queued up.
    async fn send_loop(
        self: Arc<Self>,
        process: ProcessId,
        mut jobs: mpsc::UnboundedReceiver<Job>,
    ) {
        let mut queue = std::collections::VecDeque::new();
        while let Some(first) = jobs.recv().await {
            queue.push_back(first);
            while let Ok(job) = jobs.try_recv() {
                queue.push_back(job);
            }
            while !queue.is_empty() {
                self.clock.until_running().await;
                self.send_batch(process, &mut queue).await;
                while let Ok(job) = jobs.try_recv() {
                    queue.push_back(job);
                }
            }
        }
    }

    /// Send one request with the first jobs of `queue`, taking them off it.
    ///
    /// A notification close to its expiry gets a short deadline (see
    /// [`deliver`](Self::deliver)), so it travels alone rather than shortening the
    /// deadline of the others.
    async fn send_batch(
        self: &Arc<Self>,
        process: ProcessId,
        queue: &mut std::collections::VecDeque<Job>,
    ) {
        let now = self.clock.now();
        let short = |left: Duration| left < self.settings.rpc_timeout * 2;
        let mut items: Vec<(Job, WireItem, Duration)> = Vec::new();
        let mut skipped = Vec::new();
        let mut bytes = 0;
        let addr = {
            let state = self.state();
            let Some(reg) = state.registrations.get(&process) else {
                drop(state);
                for job in queue.drain(..) {
                    let fates = job.subs.iter().map(|s| (*s, Fate::NotSent)).collect();
                    self.settle(process, job.seq, fates);
                }
                return;
            };
            let addr = reg.addr;
            while items.len() < MAX_BATCH {
                let Some(job) = queue.front() else {
                    break;
                };
                let Some(h) = state.held.get(&job.seq) else {
                    queue.pop_front();
                    continue;
                };
                let left = h.expires.saturating_sub(now);
                if left < MIN_SEND_WINDOW {
                    skipped.push(queue.pop_front().expect("front"));
                    continue;
                }
                let size = h.payload.len() + attr_bytes(&h.attrs);
                if let Some((_, _, first)) = items.first()
                    && (bytes + size > MAX_BATCH_BYTES || short(*first) || short(left))
                {
                    break;
                }
                bytes += size;
                let job = queue.pop_front().expect("front");
                let item = WireItem {
                    seq: job.seq,
                    delivery: h.delivery,
                    window_ms: 0,
                    attrs: h.attrs.clone(),
                    payload: h.payload.to_vec(),
                    subs: job.subs.clone(),
                };
                items.push((job, item, left));
            }
            addr
        };
        for job in skipped {
            self.skip(process, job.seq, &job.subs);
        }
        if !items.is_empty() {
            self.deliver(process, addr, items).await;
        }
    }

    /// Send one delivery request and settle its jobs.
    async fn deliver(
        self: &Arc<Self>,
        process: ProcessId,
        addr: Option<SocketAddr>,
        mut items: Vec<(Job, WireItem, Duration)>,
    ) {
        let least = items.iter().map(|(_, _, left)| *left).min().expect("items");
        // A request that arrives at all arrives within its deadline, so the receiver may
        // keep a notification for its time left less the deadline: half its time left at
        // most, so it keeps at least the other half.
        let deadline = match addr {
            Some(_) => self.settings.rpc_timeout.min(least / 2),
            None => Duration::ZERO,
        };
        for (_, item, left) in &mut items {
            let window = left.saturating_sub(deadline);
            item.window_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
        }
        let (jobs, wire): (Vec<Job>, Vec<WireItem>) =
            items.into_iter().map(|(job, item, _)| (job, item)).unzip();
        let number = {
            let mut state = self.state();
            state.requests += 1;
            state.requests
        };
        let outcomes = match addr {
            // This node's own subscriptions: no network.
            None => Ok(self
                .subscribers
                .receive(process, self.process, number, wire)),
            Some(addr) => {
                let request = Request::Deliver {
                    target: process,
                    publisher: self.process,
                    request: number,
                    items: wire,
                };
                let result = self
                    .transport
                    .request(
                        addr,
                        NOTIFY_SERVICE,
                        Bytes::from(encode(&request)),
                        deadline,
                    )
                    .await;
                match result {
                    Ok(body) => match postcard::from_bytes::<Response>(&body) {
                        Ok(Response::Delivered(outcomes)) => Ok(outcomes),
                        // Handled, but not as asked: it may have taken some.
                        _ => Err(Fate::Unknown),
                    },
                    Err(e) => Err(transport_fate(&e)),
                }
            }
        };
        for (i, job) in jobs.into_iter().enumerate() {
            let fates = match &outcomes {
                Ok(outcomes) => match outcomes.get(i) {
                    Some(per_sub) if per_sub.len() == job.subs.len() => job
                        .subs
                        .iter()
                        .zip(per_sub)
                        .map(|(sub, o)| {
                            let fate = match o {
                                Outcome::Accepted => Fate::Accepted,
                                Outcome::Refused(why) => Fate::Refused(*why),
                                Outcome::Repeat => Fate::Accepted,
                            };
                            (*sub, fate)
                        })
                        .collect(),
                    _ => job.subs.iter().map(|s| (*s, Fate::Unknown)).collect(),
                },
                Err(fate) => job.subs.iter().map(|s| (*s, *fate)).collect(),
            };
            self.settle(process, job.seq, fates);
        }
    }

    // ---- Registrations ----

    /// Take process `process`'s registration. `addr` is `None` for this node's own.
    fn register(
        self: &Arc<Self>,
        process: ProcessId,
        addr: Option<SocketAddr>,
        version: u64,
        subs: Vec<WireSub>,
    ) {
        let now = self.clock.now();
        let mut state = self.state();
        if state.stopped {
            return;
        }
        let renewal = match state.registrations.get_mut(&process) {
            // Older than the set held: it arrived out of order.
            Some(reg) if reg.version > version => return,
            Some(reg) if reg.version == version => {
                reg.renewed = now;
                Some(std::mem::take(&mut reg.rescan))
            }
            _ => None,
        };
        match renewal {
            // A renewal: look again only if a delivery to it wasn't sent.
            Some(rescan) => {
                if rescan {
                    self.offer_all(&mut state, process, now);
                }
            }
            None if subs.is_empty() => {
                state.registrations.remove(&process);
                state.senders.remove(&process);
            }
            None => {
                state.registrations.insert(
                    process,
                    Registration {
                        version,
                        renewed: now,
                        addr,
                        subs,
                        rescan: false,
                    },
                );
                self.offer_all(&mut state, process, now);
            }
        }
    }

    fn unregister(&self, process: ProcessId) {
        let mut state = self.state();
        state.registrations.remove(&process);
        state.senders.remove(&process);
    }

    /// Register this node's own subscriptions locally.
    fn register_self(self: &Arc<Self>) -> (u64, Vec<WireSub>) {
        let (version, subs) = self.subscribers.registration();
        if version > 0 {
            self.register(self.process, None, version, subs.clone());
        }
        (version, subs)
    }

    /// Send this node's registration to `peers`, without waiting.
    fn send_registration(
        &self,
        version: u64,
        subs: &[WireSub],
        peers: Vec<(ProcessId, SocketAddr)>,
    ) {
        if version == 0 {
            // Never subscribed: there is nothing to register or take back.
            return;
        }
        let request = Bytes::from(encode(&Request::Register {
            process: self.process,
            version,
            subs: subs.to_vec(),
        }));
        for (_, addr) in peers {
            let transport = self.transport.clone();
            let request = request.clone();
            let timeout = self.settings.rpc_timeout;
            // A peer without notifications answers `NoService`: nothing to do.
            tokio::spawn(async move {
                let _ = transport
                    .request(addr, NOTIFY_SERVICE, request, timeout)
                    .await;
            });
        }
    }

    /// Register this node's subscriptions with every peer when they change, and renew
    /// them every `renew_every`; drop registrations that lapsed.
    async fn register_loop(self: Arc<Self>) {
        let renew = self.settings.renew_every;
        loop {
            self.clock.until_running().await;
            if self.stopped.load(Ordering::Acquire) {
                return;
            }
            let (version, subs) = self.register_self();
            self.send_registration(version, &subs, self.peers());
            self.sweep();
            tokio::select! {
                _ = tokio::time::sleep(self.clock.to_runtime(renew)) => {}
                _ = self.subscribers.changed.notified() => {}
            }
        }
    }

    /// Drop registrations not renewed in time, or of processes gossip no longer sees.
    fn sweep(&self) {
        let now = self.clock.now();
        let live: HashSet<ProcessId> = self.peers().into_iter().map(|(p, _)| p).collect();
        let ttl = self.settings.registration_ttl;
        let mut state = self.state();
        let lapsed: Vec<ProcessId> = state
            .registrations
            .iter()
            .filter(|(p, reg)| {
                **p != self.process && (!live.contains(*p) || now.saturating_sub(reg.renewed) > ttl)
            })
            .map(|(p, _)| *p)
            .collect();
        for process in lapsed {
            state.registrations.remove(&process);
            state.senders.remove(&process);
        }
    }

    /// Follow membership: forget processes that are gone, and register with new ones at
    /// once.
    async fn membership_loop(self: Arc<Self>) {
        let mut events = self.membership.subscribe();
        loop {
            let event = match events.recv().await {
                Ok(event) => event,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            };
            let new = match event {
                MembershipEvent::NodeDown(id) => {
                    self.unregister(id.process());
                    None
                }
                MembershipEvent::NodeRestarted { old, new } => {
                    self.unregister(old.process());
                    Some(new.process())
                }
                MembershipEvent::NodeUp(id) | MembershipEvent::NodeRenewed { new: id, .. } => {
                    Some(id.process())
                }
                MembershipEvent::Rejoined { .. } | MembershipEvent::Joined(_) => {
                    let (version, subs) = self.subscribers.registration();
                    self.send_registration(version, &subs, self.peers());
                    None
                }
                _ => None,
            };
            if let Some(process) = new {
                // Its metadata may come a moment later: the renewal covers that.
                if let Some(addr) = self.addr_of(process) {
                    let (version, subs) = self.subscribers.registration();
                    self.send_registration(version, &subs, vec![(process, addr)]);
                }
            }
        }
    }

    // ---- Serving requests ----

    async fn serve(self: Arc<Self>, mut incoming: mpsc::Receiver<Incoming>) {
        while let Some(request) = incoming.recv().await {
            let inner = self.clone();
            tokio::spawn(async move {
                inner.clock.until_running().await;
                let response = match postcard::from_bytes::<Request>(&request.body) {
                    Ok(req) => inner.handle(req),
                    Err(_) => Response::Invalid("undecodable notification request".into()),
                };
                inner.clock.until_running().await;
                request.respond(Bytes::from(encode(&response)));
            });
        }
    }

    fn handle(self: &Arc<Self>, request: Request) -> Response {
        match request {
            Request::Register {
                process,
                version,
                subs,
            } => {
                if process == self.process {
                    return Response::Invalid("a registration from this process".into());
                }
                if subs.len() > MAX_SUBSCRIPTIONS
                    || subs
                        .iter()
                        .any(|s| check_name(&s.name).is_err() || s.filter.check().is_err())
                {
                    return Response::Invalid("a registration over the limits".into());
                }
                // Only processes gossip sees: that also says where to send to.
                if let Some(addr) = self.addr_of(process) {
                    self.register(process, Some(addr), version, subs);
                }
                Response::Registered
            }
            Request::Deliver {
                target,
                publisher,
                request,
                items,
            } => {
                if items.iter().any(|i| {
                    i.payload.len() > crate::model::MAX_PAYLOAD_BYTES || !attrs_fit(&i.attrs)
                }) {
                    return Response::Invalid("a notification over the limits".into());
                }
                Response::Delivered(self.subscribers.receive(target, publisher, request, items))
            }
        }
    }
}

/// What a failed delivery request means for its notifications.
fn transport_fate(e: &TransportError) -> Fate {
    match e {
        // Never handled: the request wasn't fully sent, or no handler took it.
        TransportError::Unreachable(_)
        | TransportError::NoService(_)
        | TransportError::Overloaded
        | TransportError::TooLarge
        | TransportError::Refused(_)
        | TransportError::AlreadyServed(_)
        | TransportError::Tls(_) => Fate::NotSent,
        // Timeout, Lost, Dropped, Protocol, Io, and anything newer: it may have been.
        _ => Fate::Unknown,
    }
}
