//! The receiving side: this node's subscriptions, their buffers, and the [`Subscription`]
//! handle the app reads from.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_membership::ProcessId;
use quorumfs_transport::Clock;
use tokio::sync::Notify;

use crate::model::{
    BUFFER_BYTES, BUFFER_NOTIFICATIONS, Delivery, Filter, MAX_SUBSCRIPTIONS, NotificationId,
    NotifyError, Received, attr_bytes,
};
use crate::wire::{Outcome, Refusal, WireItem, WireSub};

/// A notification waiting in a buffer.
struct Item {
    received: Received,
    /// When it expires, on this node's clock.
    deadline: Duration,
    bytes: usize,
}

/// One subscription's buffer.
#[derive(Default)]
struct Buffer {
    items: VecDeque<Item>,
    bytes: usize,
    /// Why the subscription ended, once it has.
    ended: Option<NotifyError>,
    /// Per publisher, the newest one-to-many notification taken: older ones are refused,
    /// which keeps one-to-many in publish order.
    newest: HashMap<ProcessId, u64>,
}

impl Buffer {
    fn offer(&mut self, item: Item) -> Outcome {
        if self.ended.is_some() {
            return Outcome::Refused(Refusal::Ended);
        }
        let id = item.received.id;
        let many = item.received.delivery == Delivery::OneToMany;
        if many && let Some(newest) = self.newest.get(&id.publisher()) {
            if id.seq() == *newest {
                return Outcome::Repeat;
            }
            if id.seq() < *newest {
                return Outcome::Refused(Refusal::Stale);
            }
        }
        let fits =
            |b: &Self| b.items.len() < BUFFER_NOTIFICATIONS && b.bytes + item.bytes <= BUFFER_BYTES;
        if !fits(self) {
            if item.received.delivery == Delivery::OneToOne {
                return Outcome::Refused(Refusal::Full);
            }
            // One-to-many is for the latest news: drop the oldest one-to-many to make
            // room. One-to-one notifications were promised to this subscription alone.
            while !fits(self) {
                let Some(at) = self
                    .items
                    .iter()
                    .position(|i| i.received.delivery == Delivery::OneToMany)
                else {
                    return Outcome::Refused(Refusal::Full);
                };
                let dropped = self.items.remove(at).expect("found");
                self.bytes -= dropped.bytes;
                dropped_metric("full");
            }
        }
        if many {
            self.newest.insert(id.publisher(), id.seq());
        }
        self.bytes += item.bytes;
        self.items.push_back(item);
        Outcome::Accepted
    }

    /// The next notification still alive at `now`, dropping expired ones.
    fn next(&mut self, now: Duration) -> Option<Received> {
        while let Some(item) = self.items.pop_front() {
            self.bytes -= item.bytes;
            if item.deadline > now {
                return Some(item.received);
            }
            dropped_metric("expired");
        }
        None
    }

    fn end(&mut self, why: NotifyError) {
        if self.ended.is_none() {
            self.ended = Some(why);
            for _ in self.items.drain(..) {
                dropped_metric("ended");
            }
            self.bytes = 0;
        }
    }
}

fn dropped_metric(reason: &'static str) {
    metrics::counter!("quorumfs_notifications_dropped_total", "reason" => reason).increment(1);
}

/// What a subscription shares with its handle.
struct Shared {
    id: u64,
    name: String,
    filter: Filter,
    buffer: Mutex<Buffer>,
    ready: Notify,
}

/// A publisher's last delivery request, as taken.
struct LastRequest {
    request: u64,
    outcomes: Vec<Vec<Outcome>>,
    /// When it was taken, on this node's clock.
    at: Duration,
}

/// How long a publisher's last request is remembered once there are many publishers.
const FORGET_REQUESTS_AFTER: Duration = Duration::from_secs(60);

struct Local {
    next_id: u64,
    /// Grows with every change of the set; 0 until the first subscription.
    version: u64,
    subs: BTreeMap<u64, Arc<Shared>>,
    stopped: bool,
}

/// This node's subscriptions.
pub(crate) struct Subscribers {
    process: ProcessId,
    clock: Arc<dyn Clock>,
    max_clock_drift: f64,
    local: Mutex<Local>,
    /// The last delivery request taken from each publisher, and its answer.
    requests: Mutex<HashMap<ProcessId, LastRequest>>,
    /// Woken when the set changes, so the node registers it with its peers at once.
    pub(crate) changed: Notify,
}

impl Subscribers {
    pub(crate) fn new(process: ProcessId, clock: Arc<dyn Clock>, max_clock_drift: f64) -> Self {
        Self {
            process,
            clock,
            max_clock_drift,
            local: Mutex::new(Local {
                next_id: 1,
                version: 0,
                subs: BTreeMap::new(),
                stopped: false,
            }),
            requests: Mutex::new(HashMap::new()),
            changed: Notify::new(),
        }
    }

    fn local(&self) -> std::sync::MutexGuard<'_, Local> {
        self.local.lock().expect("subscribers lock")
    }

    /// Add a subscription.
    pub(crate) fn subscribe(
        self: &Arc<Self>,
        name: &str,
        filter: Filter,
    ) -> Result<Subscription, NotifyError> {
        crate::model::check_name(name)?;
        filter.check()?;
        let shared = {
            let mut local = self.local();
            if local.stopped {
                return Err(NotifyError::Shutdown);
            }
            if local.subs.len() >= MAX_SUBSCRIPTIONS {
                return Err(NotifyError::Overloaded);
            }
            let id = local.next_id;
            local.next_id += 1;
            local.version += 1;
            let shared = Arc::new(Shared {
                id,
                name: name.to_owned(),
                filter,
                buffer: Mutex::new(Buffer::default()),
                ready: Notify::new(),
            });
            local.subs.insert(id, shared.clone());
            shared
        };
        self.changed.notify_one();
        Ok(Subscription {
            owner: self.clone(),
            shared,
        })
    }

    fn unsubscribe(&self, id: u64) {
        let removed = {
            let mut local = self.local();
            let removed = local.subs.remove(&id);
            if removed.is_some() {
                local.version += 1;
            }
            removed
        };
        if let Some(shared) = removed {
            shared
                .buffer
                .lock()
                .expect("buffer lock")
                .end(NotifyError::Shutdown);
            self.changed.notify_one();
        }
    }

    /// The set to register with peers: its version and subscriptions.
    pub(crate) fn registration(&self) -> (u64, Vec<WireSub>) {
        let local = self.local();
        let subs = local
            .subs
            .values()
            .map(|s| WireSub {
                id: s.id,
                name: s.name.clone(),
                filter: s.filter.clone(),
            })
            .collect();
        (local.version, subs)
    }

    /// End every subscription with `Shutdown` and take no more: the node is stopping.
    /// Returns the version of the (now empty) set.
    pub(crate) fn stop(&self) -> u64 {
        let ended: Vec<Arc<Shared>> = {
            let mut local = self.local();
            local.stopped = true;
            if !local.subs.is_empty() {
                local.version += 1;
            }
            std::mem::take(&mut local.subs).into_values().collect()
        };
        for shared in ended {
            shared
                .buffer
                .lock()
                .expect("buffer lock")
                .end(NotifyError::Shutdown);
            shared.ready.notify_one();
        }
        self.local().version
    }

    /// How many subscriptions this node holds.
    pub(crate) fn count(&self) -> usize {
        self.local().subs.len()
    }

    /// Take delivery request `request` from `publisher`, addressed to process `target`:
    /// per item, per subscription, what each did with it.
    ///
    /// A publisher numbers its requests in the order it sends them, so a repeat of the
    /// last one (a duplicated request) gets the same answer and takes nothing twice, and
    /// an older one (sent before a request already taken, and late) is refused whole.
    pub(crate) fn receive(
        &self,
        target: ProcessId,
        publisher: ProcessId,
        request: u64,
        items: Vec<WireItem>,
    ) -> Vec<Vec<Outcome>> {
        if target != self.process {
            return refuse_all(&items, Refusal::WrongProcess);
        }
        let now = self.clock.now();
        let mut requests = self.requests.lock().expect("requests lock");
        if let Some(last) = requests.get(&publisher) {
            if request == last.request {
                return last.outcomes.clone();
            }
            if request < last.request {
                return refuse_all(&items, Refusal::Late);
            }
        }
        let outcomes = self.take(publisher, items, now);
        if requests.len() >= 64 {
            requests.retain(|_, last| now.saturating_sub(last.at) < FORGET_REQUESTS_AFTER);
        }
        requests.insert(
            publisher,
            LastRequest {
                request,
                outcomes: outcomes.clone(),
                at: now,
            },
        );
        outcomes
    }

    fn take(&self, publisher: ProcessId, items: Vec<WireItem>, now: Duration) -> Vec<Vec<Outcome>> {
        let (subs, stopped) = {
            let local = self.local();
            (local.subs.clone(), local.stopped)
        };
        if stopped {
            return refuse_all(&items, Refusal::Ended);
        }
        // The window was measured on the publisher's clock; this clock may run up to
        // `max_clock_drift` slower than real time, and the publisher's up to as much
        // faster. Shrink it by three times the drift, which also covers the request's
        // deadline having run on the publisher's runtime (DESIGN.md, Delivery).
        let shrink = (1.0 - 3.0 * self.max_clock_drift).clamp(0.0, 1.0);
        items
            .into_iter()
            .map(|item| {
                let window = Duration::from_millis(item.window_ms).mul_f64(shrink);
                if window.is_zero() {
                    return vec![Outcome::Refused(Refusal::Expired); item.subs.len()];
                }
                let payload = Bytes::from(item.payload);
                let bytes = payload.len() + attr_bytes(&item.attrs);
                item.subs
                    .iter()
                    .map(|id| {
                        let Some(shared) = subs.get(id) else {
                            return Outcome::Refused(Refusal::Ended);
                        };
                        let outcome = shared.buffer.lock().expect("buffer lock").offer(Item {
                            received: Received {
                                id: NotificationId::new(publisher, item.seq),
                                delivery: item.delivery,
                                attrs: item.attrs.clone(),
                                payload: payload.clone(),
                            },
                            deadline: now + window,
                            bytes,
                        });
                        if outcome == Outcome::Accepted {
                            shared.ready.notify_one();
                        }
                        outcome
                    })
                    .collect()
            })
            .collect()
    }
}

fn refuse_all(items: &[WireItem], why: Refusal) -> Vec<Vec<Outcome>> {
    items
        .iter()
        .map(|i| vec![Outcome::Refused(why); i.subs.len()])
        .collect()
}

/// A subscription to a name, with a filter. Read it with [`recv`](Self::recv); dropping it
/// ends it, and the notifications in its buffer are lost.
pub struct Subscription {
    owner: Arc<Subscribers>,
    shared: Arc<Shared>,
}

impl std::fmt::Debug for Subscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscription")
            .field("id", &self.shared.id)
            .field("name", &self.shared.name)
            .field("filter", &self.shared.filter)
            .finish_non_exhaustive()
    }
}

impl Subscription {
    /// The next notification, waiting for one if the buffer is empty. Fails with
    /// [`NotifyError::Shutdown`] once the node has stopped or left.
    ///
    /// Cancel-safe: dropping the future loses nothing.
    pub async fn recv(&mut self) -> Result<Received, NotifyError> {
        let shared = self.shared.clone();
        loop {
            let ready = shared.ready.notified();
            if let Some(next) = self.try_recv()? {
                return Ok(next);
            }
            ready.await;
        }
    }

    /// The next notification if one is buffered, without waiting.
    pub fn try_recv(&mut self) -> Result<Option<Received>, NotifyError> {
        let now = self.owner.clock.now();
        let mut buffer = self.shared.buffer.lock().expect("buffer lock");
        if let Some(next) = buffer.next(now) {
            return Ok(Some(next));
        }
        match &buffer.ended {
            Some(why) => Err(why.clone()),
            None => Ok(None),
        }
    }

    /// Its id, unique on this node.
    pub fn id(&self) -> u64 {
        self.shared.id
    }

    /// The name it subscribes to.
    pub fn name(&self) -> &str {
        &self.shared.name
    }

    /// Its filter.
    pub fn filter(&self) -> &Filter {
        &self.shared.filter
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.owner.unsubscribe(self.shared.id);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    /// Tokio's time, so paused tests can move it.
    struct TokioClock(tokio::time::Instant);

    impl Clock for TokioClock {
        fn wall_ms(&self) -> u64 {
            0
        }

        fn now(&self) -> Duration {
            self.0.elapsed()
        }
    }

    fn process(incarnation: u64) -> ProcessId {
        ProcessId {
            addr: "10.0.0.1:7946".parse().unwrap(),
            incarnation,
        }
    }

    const ME: u64 = 1;
    const PUBLISHER: u64 = 9;

    fn item(seq: u64, delivery: Delivery, subs: Vec<u64>, payload: usize) -> WireItem {
        WireItem {
            seq,
            delivery,
            window_ms: 60_000,
            attrs: BTreeMap::new(),
            payload: vec![0; payload],
            subs,
        }
    }

    /// Subscribers of process `ME`, and a way to deliver to them as `PUBLISHER`, each in
    /// a new request.
    struct Fixture {
        s: Arc<Subscribers>,
        requests: AtomicU64,
    }

    impl Fixture {
        fn new() -> Self {
            Self {
                s: Arc::new(Subscribers::new(
                    process(ME),
                    Arc::new(TokioClock(tokio::time::Instant::now())),
                    0.01,
                )),
                requests: AtomicU64::new(0),
            }
        }

        fn deliver(&self, items: Vec<WireItem>) -> Vec<Vec<Outcome>> {
            let n = self.requests.fetch_add(1, Ordering::Relaxed) + 1;
            self.s.receive(process(ME), process(PUBLISHER), n, items)
        }

        fn one(&self, seq: u64, delivery: Delivery, sub: u64) -> Outcome {
            self.deliver(vec![item(seq, delivery, vec![sub], 1)])[0][0]
        }
    }

    #[test]
    fn deliveries_to_another_process_or_unknown_subscriptions_are_refused() {
        let f = Fixture::new();
        let sub = f.s.subscribe("n", Filter::all()).unwrap();
        let items = vec![item(1, Delivery::OneToOne, vec![sub.id()], 1)];
        let out = f.s.receive(process(2), process(PUBLISHER), 1, items);
        assert_eq!(out, vec![vec![Outcome::Refused(Refusal::WrongProcess)]]);
        assert_eq!(
            f.one(1, Delivery::OneToOne, sub.id() + 1),
            Outcome::Refused(Refusal::Ended)
        );
    }

    #[test]
    fn a_repeated_request_takes_nothing_twice_and_a_late_one_nothing() {
        let f = Fixture::new();
        let mut sub = f.s.subscribe("n", Filter::all()).unwrap();
        let id = sub.id();
        let (me, p) = (process(ME), process(PUBLISHER));
        let first = || vec![item(1, Delivery::OneToOne, vec![id], 1)];
        assert_eq!(
            f.s.receive(me, p, 5, first()),
            vec![vec![Outcome::Accepted]]
        );
        // The same request again: the same answer.
        assert_eq!(
            f.s.receive(me, p, 5, first()),
            vec![vec![Outcome::Accepted]]
        );
        let second = vec![item(2, Delivery::OneToOne, vec![id], 1)];
        assert_eq!(f.s.receive(me, p, 7, second), vec![vec![Outcome::Accepted]]);
        // An older request, arriving late.
        let late = vec![item(3, Delivery::OneToOne, vec![id], 1)];
        assert_eq!(
            f.s.receive(me, p, 6, late),
            vec![vec![Outcome::Refused(Refusal::Late)]]
        );
        // Another publisher counts its requests on its own.
        let other = vec![item(1, Delivery::OneToOne, vec![id], 1)];
        assert_eq!(
            f.s.receive(me, process(8), 1, other),
            vec![vec![Outcome::Accepted]]
        );
        let got: Vec<_> = std::iter::from_fn(|| sub.try_recv().unwrap())
            .map(|r| (r.id.publisher().incarnation, r.id.seq()))
            .collect();
        assert_eq!(got, vec![(PUBLISHER, 1), (PUBLISHER, 2), (8, 1)]);
    }

    #[test]
    fn one_to_many_keeps_publish_order_and_one_to_one_need_not() {
        let f = Fixture::new();
        let sub = f.s.subscribe("n", Filter::all()).unwrap();
        let id = sub.id();
        assert_eq!(f.one(5, Delivery::OneToMany, id), Outcome::Accepted);
        assert_eq!(f.one(5, Delivery::OneToMany, id), Outcome::Repeat);
        assert_eq!(
            f.one(4, Delivery::OneToMany, id),
            Outcome::Refused(Refusal::Stale)
        );
        // A one-to-one offered again after another subscription refused it.
        assert_eq!(f.one(3, Delivery::OneToOne, id), Outcome::Accepted);
    }

    #[test]
    fn a_full_buffer_refuses_one_to_one_and_drops_the_oldest_one_to_many() {
        let f = Fixture::new();
        let mut sub = f.s.subscribe("n", Filter::all()).unwrap();
        let id = sub.id();
        assert_eq!(f.one(1, Delivery::OneToOne, id), Outcome::Accepted);
        let many = (2..=BUFFER_NOTIFICATIONS as u64)
            .map(|seq| item(seq, Delivery::OneToMany, vec![id], 1))
            .collect();
        f.deliver(many);
        let next = BUFFER_NOTIFICATIONS as u64 + 1;
        assert_eq!(
            f.one(next, Delivery::OneToOne, id),
            Outcome::Refused(Refusal::Full)
        );
        assert_eq!(f.one(next + 1, Delivery::OneToMany, id), Outcome::Accepted);
        // The one-to-one stays; the oldest one-to-many (seq 2) made room.
        assert_eq!(sub.try_recv().unwrap().unwrap().id.seq(), 1);
        assert_eq!(sub.try_recv().unwrap().unwrap().id.seq(), 3);
    }

    #[test]
    fn a_buffer_is_bounded_by_bytes_too() {
        let f = Fixture::new();
        let sub = f.s.subscribe("n", Filter::all()).unwrap();
        let id = sub.id();
        let size = 64 << 10;
        let fits = BUFFER_BYTES / size;
        let items = (1..=fits as u64)
            .map(|seq| item(seq, Delivery::OneToOne, vec![id], size))
            .collect();
        let out = f.deliver(items);
        assert!(out.iter().all(|o| o == &vec![Outcome::Accepted]));
        let next = vec![item(fits as u64 + 1, Delivery::OneToOne, vec![id], size)];
        assert_eq!(f.deliver(next), vec![vec![Outcome::Refused(Refusal::Full)]]);
    }

    #[tokio::test(start_paused = true)]
    async fn recv_skips_what_expired_and_ends_with_shutdown() {
        let f = Fixture::new();
        let mut sub = f.s.subscribe("n", Filter::all()).unwrap();
        let id = sub.id();
        let mut short = item(1, Delivery::OneToMany, vec![id], 1);
        short.window_ms = 100;
        f.deliver(vec![short, item(2, Delivery::OneToMany, vec![id], 1)]);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(sub.recv().await.unwrap().id.seq(), 2);
        let mut none = item(3, Delivery::OneToMany, vec![id], 1);
        none.window_ms = 0;
        assert_eq!(
            f.deliver(vec![none]),
            vec![vec![Outcome::Refused(Refusal::Expired)]]
        );

        let waiting = tokio::spawn(async move { sub.recv().await });
        tokio::task::yield_now().await;
        f.s.stop();
        assert_eq!(waiting.await.unwrap(), Err(NotifyError::Shutdown));
        assert_eq!(
            f.s.subscribe("n", Filter::all()).err(),
            Some(NotifyError::Shutdown)
        );
    }

    #[test]
    fn subscriptions_are_limited_and_dropping_one_ends_it() {
        let f = Fixture::new();
        let subs: Vec<_> = (0..MAX_SUBSCRIPTIONS)
            .map(|_| f.s.subscribe("n", Filter::all()).unwrap())
            .collect();
        assert_eq!(
            f.s.subscribe("n", Filter::all()).err(),
            Some(NotifyError::Overloaded)
        );
        let (version, _) = f.s.registration();
        drop(subs);
        assert_eq!(f.s.count(), 0);
        assert!(f.s.registration().0 > version);
        assert!(f.s.subscribe("n", Filter::all()).is_ok());
    }
}
