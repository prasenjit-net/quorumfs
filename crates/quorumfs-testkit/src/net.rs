//! A seeded, in-memory network for datagrams and requests, with fault injection.

use std::collections::{HashMap, HashSet};
use std::future::pending;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use quorumfs_transport::{
    DatagramSocket, Handshake, Incoming, IncomingStream, ServiceId, ServiceRouter, Transport,
    TransportError,
};
use tokio::sync::mpsc;

use crate::rng::SplitMix64;

/// What the network does to each message. Applied independently per message and per
/// direction, so random delays also reorder messages.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Faults {
    /// Probability that a message is lost.
    pub drop: f64,
    /// Probability that a message is delivered twice.
    pub duplicate: f64,
    /// Shortest one-way delay.
    pub min_delay: Duration,
    /// Longest one-way delay.
    pub max_delay: Duration,
}

impl Default for Faults {
    /// A clean LAN: nothing lost or duplicated, 1–5 ms delays.
    fn default() -> Self {
        Self {
            drop: 0.0,
            duplicate: 0.0,
            min_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(5),
        }
    }
}

impl Faults {
    /// A lossy network: 5% lost, 2% duplicated, 1–50 ms delays.
    pub fn lossy() -> Self {
        Self {
            drop: 0.05,
            duplicate: 0.02,
            min_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(50),
        }
    }
}

struct Datagrams {
    generation: u64,
    tx: mpsc::UnboundedSender<(SocketAddr, Bytes)>,
}

struct Endpoint {
    generation: u64,
    router: ServiceRouter,
    handshake: Option<Handshake>,
}

struct State {
    rng: SplitMix64,
    faults: Faults,
    datagrams: HashMap<SocketAddr, Datagrams>,
    endpoints: HashMap<SocketAddr, Endpoint>,
    /// Hosts whose processes are paused: they send nothing, and messages to them are lost,
    /// as if their socket buffers overflowed.
    paused: HashSet<IpAddr>,
    /// Directed host pairs that can't talk.
    blocked: HashSet<(IpAddr, IpAddr)>,
    /// Services whose requests are all lost.
    muted: HashSet<ServiceId>,
    next_generation: u64,
    delivered: u64,
    dropped: u64,
    /// Requests that reached a handler, per directed host pair.
    handled: HashMap<(IpAddr, IpAddr), u64>,
}

/// The simulated network. Cheap to clone; clones share it.
///
/// Delivery is driven by tokio timers, so tests run it under paused time
/// (`#[tokio::test(start_paused = true)]`) to go fast. Faults come from a seeded generator.
#[derive(Clone)]
pub struct SimNetwork {
    state: Arc<Mutex<State>>,
}

impl SimNetwork {
    /// A clean network whose faults are drawn from `seed`.
    pub fn new(seed: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                rng: SplitMix64::new(seed),
                faults: Faults::default(),
                datagrams: HashMap::new(),
                endpoints: HashMap::new(),
                paused: HashSet::new(),
                blocked: HashSet::new(),
                muted: HashSet::new(),
                next_generation: 0,
                delivered: 0,
                dropped: 0,
                handled: HashMap::new(),
            })),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("network lock")
    }

    /// Lose every request to `service` from now on, or stop losing them.
    pub fn mute_service(&self, service: ServiceId, muted: bool) {
        let mut state = self.state();
        if muted {
            state.muted.insert(service);
        } else {
            state.muted.remove(&service);
        }
    }

    /// Change the faults applied from now on.
    pub fn set_faults(&self, faults: Faults) {
        self.state().faults = faults;
    }

    /// Cut every link between hosts in `a` and hosts in `b`, both ways.
    pub fn partition(&self, a: &[IpAddr], b: &[IpAddr]) {
        let mut state = self.state();
        for x in a {
            for y in b {
                state.blocked.insert((*x, *y));
                state.blocked.insert((*y, *x));
            }
        }
    }

    /// Remove every partition.
    pub fn heal(&self) {
        self.state().blocked.clear();
    }

    /// Lose every message to `host` until [`SimNetwork::resume`].
    pub fn pause(&self, host: IpAddr) {
        self.state().paused.insert(host);
    }

    /// Deliver messages to `host` again.
    pub fn resume(&self, host: IpAddr) {
        self.state().paused.remove(&host);
    }

    /// Messages delivered and lost so far.
    pub fn stats(&self) -> (u64, u64) {
        let state = self.state();
        (state.delivered, state.dropped)
    }

    /// Bind a datagram socket. Binding an address again replaces the old socket, as a
    /// restarted process would.
    pub fn bind_datagrams(&self, addr: SocketAddr) -> SimSocket {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut state = self.state();
        state.next_generation += 1;
        let generation = state.next_generation;
        state.datagrams.insert(addr, Datagrams { generation, tx });
        SimSocket {
            addr,
            generation,
            net: self.clone(),
            rx: tokio::sync::Mutex::new(rx),
        }
    }

    /// Requests that reached a handler so far, from either host to the other.
    pub fn requests_between(&self, a: IpAddr, b: IpAddr) -> u64 {
        let state = self.state();
        let count = |pair| state.handled.get(&pair).copied().unwrap_or(0);
        count((a, b)) + count((b, a))
    }

    /// Remove the request/response endpoint at `addr`, as a crashed process's port goes
    /// silent: requests to it time out.
    pub fn unbind_transport(&self, addr: SocketAddr) {
        self.state().endpoints.remove(&addr);
    }

    /// Bind a request/response endpoint at `addr` that talks to any endpoint.
    pub fn bind_transport(&self, addr: SocketAddr) -> SimTransport {
        self.bind_transport_with(addr, None)
    }

    /// Bind a request/response endpoint at `addr`. With a [`Handshake`], requests to and
    /// from an endpoint whose handshake is incompatible are refused before any handler sees
    /// them, as QUIC's TLS handshake refuses them.
    pub fn bind_transport_with(
        &self,
        addr: SocketAddr,
        handshake: Option<Handshake>,
    ) -> SimTransport {
        let router = ServiceRouter::new();
        let mut state = self.state();
        state.next_generation += 1;
        let generation = state.next_generation;
        state.endpoints.insert(
            addr,
            Endpoint {
                generation,
                router: router.clone(),
                handshake: handshake.clone(),
            },
        );
        SimTransport {
            inner: Arc::new(TransportInner {
                addr,
                generation,
                net: self.clone(),
                router,
                handshake,
            }),
        }
    }

    /// Decide the fate of one message: `None` if lost, else the delay of each copy.
    fn plan(&self, from: IpAddr, to: IpAddr) -> Option<Vec<Duration>> {
        let mut state = self.state();
        if state.blocked.contains(&(from, to)) || state.paused.contains(&from) {
            state.dropped += 1;
            return None;
        }
        let faults = state.faults;
        if state.rng.chance(faults.drop) {
            state.dropped += 1;
            return None;
        }
        let copies = if state.rng.chance(faults.duplicate) {
            2
        } else {
            1
        };
        Some(
            (0..copies)
                .map(|_| {
                    state
                        .rng
                        .duration_between(faults.min_delay, faults.max_delay)
                })
                .collect(),
        )
    }

    /// Whether a message may arrive now: checked again on arrival, so a partition or pause
    /// that starts mid-flight loses it.
    fn arrives(&self, from: IpAddr, to: IpAddr) -> bool {
        let mut state = self.state();
        let ok = !state.blocked.contains(&(from, to)) && !state.paused.contains(&to);
        if ok {
            state.delivered += 1;
        } else {
            state.dropped += 1;
        }
        ok
    }

    fn send_datagram(&self, from: SocketAddr, to: SocketAddr, data: Bytes) {
        let Some(delays) = self.plan(from.ip(), to.ip()) else {
            return;
        };
        for delay in delays {
            let net = self.clone();
            let data = data.clone();
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                if net.arrives(from.ip(), to.ip())
                    && let Some(d) = net.state().datagrams.get(&to)
                {
                    let _ = d.tx.send((from, data));
                }
            });
        }
    }

    fn endpoint(&self, addr: SocketAddr) -> Option<(ServiceRouter, Option<Handshake>)> {
        self.state()
            .endpoints
            .get(&addr)
            .map(|e| (e.router.clone(), e.handshake.clone()))
    }

    /// Hand a request to `to`'s handler, counting it.
    fn dispatch(
        &self,
        router: &ServiceRouter,
        from: SocketAddr,
        to: SocketAddr,
        service: ServiceId,
        body: Bytes,
    ) -> Result<tokio::sync::oneshot::Receiver<Bytes>, TransportError> {
        let result = router.dispatch(from, service, body);
        if result.is_ok() {
            *self
                .state()
                .handled
                .entry((from.ip(), to.ip()))
                .or_default() += 1;
        }
        result
    }

    /// Wait out one leg of a request: `false` if the message is lost. The requester then
    /// waits for its timeout, as on a real network.
    async fn leg(&self, from: IpAddr, to: IpAddr) -> bool {
        let Some(delays) = self.plan(from, to) else {
            return false;
        };
        tokio::time::sleep(delays[0]).await;
        self.arrives(from, to)
    }
}

/// How far a request got, which decides the error when its deadline passes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    /// No copy of it can reach a handler: lost, refused, or still in flight (and dropped with
    /// the request). [`TransportError::Unreachable`].
    NotSent,
    /// A copy may be with a handler, which hasn't answered.
    /// [`TransportError::Timeout`].
    Sent,
    /// A handler answered and the answer was lost. [`TransportError::Lost`].
    ReplyLost,
}

impl Fate {
    fn timeout_error(self) -> TransportError {
        match self {
            Fate::NotSent => TransportError::Unreachable("the request was lost".into()),
            Fate::Sent => TransportError::Timeout,
            Fate::ReplyLost => TransportError::Lost("the response was lost".into()),
        }
    }
}

/// A datagram socket on the [`SimNetwork`].
pub struct SimSocket {
    addr: SocketAddr,
    generation: u64,
    net: SimNetwork,
    rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<(SocketAddr, Bytes)>>,
}

impl Drop for SimSocket {
    fn drop(&mut self) {
        let mut state = self.net.state();
        if state
            .datagrams
            .get(&self.addr)
            .is_some_and(|d| d.generation == self.generation)
        {
            state.datagrams.remove(&self.addr);
        }
    }
}

impl DatagramSocket for SimSocket {
    fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    async fn send_to(&self, to: SocketAddr, data: Bytes) -> io::Result<()> {
        self.net.send_datagram(self.addr, to, data);
        Ok(())
    }

    async fn recv_from(&self) -> io::Result<(SocketAddr, Bytes)> {
        let mut rx = self.rx.lock().await;
        match rx.recv().await {
            Some(datagram) => Ok(datagram),
            None => pending().await,
        }
    }
}

struct TransportInner {
    addr: SocketAddr,
    generation: u64,
    net: SimNetwork,
    router: ServiceRouter,
    handshake: Option<Handshake>,
}

impl TransportInner {
    fn accepts(&self, peer: &Option<Handshake>) -> bool {
        match (&self.handshake, peer) {
            (Some(ours), Some(theirs)) => ours.compatible(theirs),
            _ => true,
        }
    }
}

impl Drop for TransportInner {
    fn drop(&mut self) {
        let mut state = self.net.state();
        if state
            .endpoints
            .get(&self.addr)
            .is_some_and(|e| e.generation == self.generation)
        {
            state.endpoints.remove(&self.addr);
        }
    }
}

/// A [`Transport`] on the [`SimNetwork`]. Each request and each response is one message,
/// subject to the network's faults; a duplicated request reaches the handler twice.
///
/// A lost message fails the request when its deadline passes, as on a real network, with
/// the error QUIC would give: [`TransportError::Unreachable`] if no copy of the request
/// reached a handler, [`TransportError::Lost`] if the response was lost, and
/// [`TransportError::Timeout`] if the handler didn't answer in time.
#[derive(Clone)]
pub struct SimTransport {
    inner: Arc<TransportInner>,
}

impl SimTransport {
    /// One request and its response. A lost message never returns: the caller's deadline
    /// fires, and `fate` says how far the request got.
    async fn exchange(
        &self,
        to: SocketAddr,
        service: ServiceId,
        body: Bytes,
        fate: &mut Fate,
    ) -> Result<Bytes, TransportError> {
        let net = &self.inner.net;
        let from = self.inner.addr;
        if net.state().muted.contains(&service) {
            net.state().dropped += 1;
            return pending().await;
        }
        let Some(delays) = net.plan(from.ip(), to.ip()) else {
            return pending().await;
        };
        // Extra copies reach the handler too; their responses go nowhere. With one in
        // flight, the request may be handled whatever happens to the first copy.
        if delays.len() > 1 {
            *fate = Fate::Sent;
        }
        for delay in delays.iter().skip(1).copied() {
            let net = net.clone();
            let body = body.clone();
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                if net.arrives(from.ip(), to.ip())
                    && let Some((router, _)) = net.endpoint(to)
                {
                    let _ = net.dispatch(&router, from, to, service, body);
                }
            });
        }
        tokio::time::sleep(delays[0]).await;
        if !net.arrives(from.ip(), to.ip()) {
            return pending().await;
        }
        // Nobody listening: the handshake never completes.
        let Some((router, handshake)) = net.endpoint(to) else {
            return pending().await;
        };
        if !self.inner.accepts(&handshake) {
            if !net.leg(to.ip(), from.ip()).await {
                return pending().await;
            }
            return Err(TransportError::Refused(
                "no common cluster, profile and protocol version".into(),
            ));
        }
        let result = match net.dispatch(&router, from, to, service, body) {
            Ok(reply) => {
                *fate = Fate::Sent;
                reply.await.map_err(|_| TransportError::Dropped)
            }
            Err(e) => Err(e),
        };
        if !net.leg(to.ip(), from.ip()).await {
            if *fate == Fate::Sent {
                *fate = Fate::ReplyLost;
            }
            return pending().await;
        }
        result
    }

    /// A stream: its opening crosses the network like a request, then frames flow in order
    /// with nothing lost or duplicated, as on a QUIC stream, but stall for good if the hosts
    /// are cut off from each other meanwhile. `fate` as for [`exchange`](Self::exchange):
    /// the handler has the stream once its last frame is through.
    async fn stream_exchange(
        &self,
        to: SocketAddr,
        service: ServiceId,
        mut frames: mpsc::Receiver<Bytes>,
        fate: &mut Fate,
    ) -> Result<Bytes, TransportError> {
        let net = &self.inner.net;
        let from = self.inner.addr;
        if net.state().muted.contains(&service) {
            net.state().dropped += 1;
            return pending().await;
        }
        if !net.leg(from.ip(), to.ip()).await {
            return pending().await;
        }
        let Some((router, handshake)) = net.endpoint(to) else {
            return pending().await;
        };
        if !self.inner.accepts(&handshake) {
            if !net.leg(to.ip(), from.ip()).await {
                return pending().await;
            }
            return Err(TransportError::Refused(
                "no common cluster, profile and protocol version".into(),
            ));
        }
        let sink = match router.dispatch_stream(from, service) {
            Ok(sink) => sink,
            Err(e) => {
                if !net.leg(to.ip(), from.ip()).await {
                    return pending().await;
                }
                return Err(e);
            }
        };
        *net.state().handled.entry((from.ip(), to.ip())).or_default() += 1;
        while let Some(frame) = frames.recv().await {
            if frame.len() > quorumfs_transport::MAX_MESSAGE_BYTES {
                return Err(TransportError::TooLarge);
            }
            if !net.arrives(from.ip(), to.ip()) {
                return pending().await;
            }
            if !sink.send(frame).await {
                break;
            }
        }
        sink.finish().await;
        *fate = Fate::Sent;
        let result = sink.reply.await.map_err(|_| TransportError::Dropped);
        if !net.leg(to.ip(), from.ip()).await {
            *fate = Fate::ReplyLost;
            return pending().await;
        }
        result
    }
}

impl Transport for SimTransport {
    fn local_addr(&self) -> SocketAddr {
        self.inner.addr
    }

    async fn request(
        &self,
        to: SocketAddr,
        service: ServiceId,
        body: Bytes,
        timeout: Duration,
    ) -> Result<Bytes, TransportError> {
        if body.len() > quorumfs_transport::MAX_MESSAGE_BYTES {
            return Err(TransportError::TooLarge);
        }
        let mut fate = Fate::NotSent;
        tokio::time::timeout(timeout, self.exchange(to, service, body, &mut fate))
            .await
            .unwrap_or_else(|_| Err(fate.timeout_error()))
    }

    fn serve(&self, service: ServiceId) -> Result<mpsc::Receiver<Incoming>, TransportError> {
        self.inner.router.register(service)
    }

    async fn stream(
        &self,
        to: SocketAddr,
        service: ServiceId,
        frames: mpsc::Receiver<Bytes>,
        timeout: Duration,
    ) -> Result<Bytes, TransportError> {
        let mut fate = Fate::NotSent;
        tokio::time::timeout(
            timeout,
            self.stream_exchange(to, service, frames, &mut fate),
        )
        .await
        .unwrap_or_else(|_| Err(fate.timeout_error()))
    }

    fn serve_streams(
        &self,
        service: ServiceId,
    ) -> Result<mpsc::Receiver<IncomingStream>, TransportError> {
        self.inner.router.register_streams(service)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(host: u8, port: u16) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, host], port))
    }

    async fn echo(t: &SimTransport, service: ServiceId) {
        let mut rx = t.serve(service).unwrap();
        tokio::spawn(async move {
            while let Some(req) = rx.recv().await {
                let body = req.body.clone();
                req.respond(body);
            }
        });
    }

    #[tokio::test(start_paused = true)]
    async fn datagrams_arrive_with_delay() {
        let net = SimNetwork::new(1);
        let a = net.bind_datagrams(addr(1, 1));
        let b = net.bind_datagrams(addr(2, 1));
        let start = tokio::time::Instant::now();
        a.send_to(b.local_addr(), Bytes::from_static(b"hi"))
            .await
            .unwrap();
        let (from, data) = b.recv_from().await.unwrap();
        assert_eq!((from, &data[..]), (a.local_addr(), &b"hi"[..]));
        let took = start.elapsed();
        assert!(took >= Duration::from_millis(1) && took <= Duration::from_millis(5));
    }

    #[tokio::test(start_paused = true)]
    async fn partitions_and_pauses_lose_messages() {
        let net = SimNetwork::new(2);
        let a = net.bind_datagrams(addr(1, 1));
        let b = net.bind_datagrams(addr(2, 1));
        net.partition(&[addr(1, 1).ip()], &[addr(2, 1).ip()]);
        a.send_to(b.local_addr(), Bytes::from_static(b"lost"))
            .await
            .unwrap();
        net.heal();
        net.pause(addr(2, 1).ip());
        a.send_to(b.local_addr(), Bytes::from_static(b"lost too"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        net.resume(addr(2, 1).ip());
        a.send_to(b.local_addr(), Bytes::from_static(b"ok"))
            .await
            .unwrap();
        assert_eq!(&b.recv_from().await.unwrap().1[..], b"ok");
        assert_eq!(net.stats(), (1, 2));
    }

    #[tokio::test(start_paused = true)]
    async fn faults_are_reproducible_from_the_seed() {
        async fn run(seed: u64) -> Vec<Bytes> {
            let net = SimNetwork::new(seed);
            net.set_faults(Faults {
                drop: 0.3,
                duplicate: 0.3,
                min_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(100),
            });
            let a = net.bind_datagrams(addr(1, 1));
            let b = net.bind_datagrams(addr(2, 1));
            for i in 0..50u8 {
                a.send_to(b.local_addr(), Bytes::from(vec![i]))
                    .await
                    .unwrap();
            }
            let mut got = Vec::new();
            while let Ok(Ok((_, d))) =
                tokio::time::timeout(Duration::from_millis(200), b.recv_from()).await
            {
                got.push(d);
            }
            got
        }
        let first = run(7).await;
        assert_eq!(first, run(7).await);
        assert_ne!(first, run(8).await);
        // Some lost, some duplicated, some reordered.
        assert!(first.len() != 50);
        assert!(first.windows(2).any(|w| w[0] > w[1]));
    }

    #[tokio::test(start_paused = true)]
    async fn requests_round_trip_and_time_out() {
        let net = SimNetwork::new(3);
        let a = net.bind_transport(addr(1, 2));
        let b = net.bind_transport(addr(2, 2));
        echo(&b, ServiceId(1)).await;
        let t = Duration::from_secs(1);
        let reply = a.request(b.local_addr(), ServiceId(1), "x".into(), t).await;
        assert_eq!(reply.unwrap(), Bytes::from("x"));
        assert!(matches!(
            a.request(b.local_addr(), ServiceId(2), "x".into(), t).await,
            Err(TransportError::NoService(_))
        ));
        net.partition(&[addr(1, 2).ip()], &[addr(2, 2).ip()]);
        let start = tokio::time::Instant::now();
        assert!(matches!(
            a.request(b.local_addr(), ServiceId(1), "x".into(), t).await,
            Err(TransportError::Unreachable(_))
        ));
        assert_eq!(start.elapsed(), t, "a lost request fails at its deadline");
        net.heal();
        drop(b);
        assert!(matches!(
            a.request(addr(2, 2), ServiceId(1), "x".into(), t).await,
            Err(TransportError::Unreachable(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn lost_requests_lost_replies_and_slow_handlers_are_told_apart() {
        let net = SimNetwork::new(5);
        let a = net.bind_transport(addr(1, 2));
        let b = net.bind_transport(addr(2, 2));
        let mut rx = b.serve(ServiceId(1)).unwrap();
        let t = Duration::from_secs(1);
        let (handled_tx, mut handled) = mpsc::unbounded_channel();
        let (answer_tx, mut answer) = mpsc::unbounded_channel::<bool>();
        tokio::spawn(async move {
            let mut unanswered = Vec::new();
            while let Some(req) = rx.recv().await {
                handled_tx.send(()).unwrap();
                // Answer when told to, or hold the request unanswered.
                if answer.recv().await == Some(true) {
                    req.respond(Bytes::new());
                } else {
                    unanswered.push(req);
                }
            }
        });

        // The response is lost: the handler ran.
        let request = tokio::spawn({
            let a = a.clone();
            async move { a.request(addr(2, 2), ServiceId(1), Bytes::new(), t).await }
        });
        handled.recv().await.unwrap();
        net.partition(&[addr(1, 2).ip()], &[addr(2, 2).ip()]);
        answer_tx.send(true).unwrap();
        let result = request.await.unwrap();
        assert!(matches!(result, Err(TransportError::Lost(_))), "{result:?}");
        net.heal();

        // The handler never answers.
        let request = tokio::spawn({
            let a = a.clone();
            async move { a.request(addr(2, 2), ServiceId(1), Bytes::new(), t).await }
        });
        handled.recv().await.unwrap();
        answer_tx.send(false).unwrap();
        let result = request.await.unwrap();
        assert!(matches!(result, Err(TransportError::Timeout)), "{result:?}");

        // Every request is lost: no handler ever sees it.
        net.mute_service(ServiceId(1), true);
        let result = a.request(addr(2, 2), ServiceId(1), Bytes::new(), t).await;
        assert!(
            matches!(result, Err(TransportError::Unreachable(_))),
            "{result:?}"
        );
        assert!(handled.try_recv().is_err());

        // A duplicate may reach the handler even when the first copy is lost, so a lost
        // duplicated request is not `Unreachable`.
        net.mute_service(ServiceId(1), false);
        net.set_faults(Faults {
            drop: 0.0,
            duplicate: 1.0,
            ..Faults::default()
        });
        net.pause(addr(2, 2).ip());
        let result = a.request(addr(2, 2), ServiceId(1), Bytes::new(), t).await;
        assert!(matches!(result, Err(TransportError::Timeout)), "{result:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn duplicated_requests_reach_the_handler_twice() {
        let net = SimNetwork::new(4);
        net.set_faults(Faults {
            duplicate: 1.0,
            ..Faults::default()
        });
        let a = net.bind_transport(addr(1, 2));
        let b = net.bind_transport(addr(2, 2));
        let mut rx = b.serve(ServiceId(1)).unwrap();
        let handled = tokio::spawn(async move {
            let mut n = 0;
            while let Ok(Some(req)) = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await
            {
                n += 1;
                req.respond(Bytes::new());
            }
            n
        });
        a.request(
            b.local_addr(),
            ServiceId(1),
            Bytes::new(),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(handled.await.unwrap(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn incompatible_handshakes_are_refused_before_any_handler() {
        let net = SimNetwork::new(1);
        let hs = |profile| {
            Some(Handshake {
                cluster_id: "c".into(),
                profile,
                proto_min: 1,
                proto_max: 1,
            })
        };
        let a = net.bind_transport_with(addr(1, 1), hs(0));
        let b = net.bind_transport_with(addr(2, 1), hs(0));
        let c = net.bind_transport_with(addr(3, 1), hs(4));
        let svc = ServiceId(9);
        for t in [&a, &b, &c] {
            echo(t, svc).await;
        }
        let t = Duration::from_secs(1);
        a.request(b.local_addr(), svc, Bytes::from_static(b"x"), t)
            .await
            .unwrap();
        let err = a
            .request(c.local_addr(), svc, Bytes::from_static(b"x"), t)
            .await
            .unwrap_err();
        assert!(matches!(err, TransportError::Refused(_)), "{err}");
        let err = c
            .request(a.local_addr(), svc, Bytes::from_static(b"x"), t)
            .await
            .unwrap_err();
        assert!(matches!(err, TransportError::Refused(_)), "{err}");
        assert_eq!(net.requests_between(addr(1, 1).ip(), addr(2, 1).ip()), 1);
        assert_eq!(net.requests_between(addr(1, 1).ip(), addr(3, 1).ip()), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn streams_deliver_in_order_and_stall_when_cut_off() {
        let net = SimNetwork::new(9);
        let a = net.bind_transport(addr(1, 1));
        let b = net.bind_transport(addr(2, 1));
        let mut streams = b.serve_streams(ServiceId(1)).unwrap();
        tokio::spawn(async move {
            while let Some(mut stream) = streams.recv().await {
                let mut seen = Vec::new();
                while let Ok(Some(frame)) = stream.next().await {
                    seen.extend_from_slice(&frame);
                }
                stream.respond(Bytes::from(seen));
            }
        });
        let send = |frames: Vec<&'static [u8]>| {
            let (tx, rx) = mpsc::channel(1);
            tokio::spawn(async move {
                for f in frames {
                    if tx.send(Bytes::from_static(f)).await.is_err() {
                        return;
                    }
                }
            });
            rx
        };
        let t = Duration::from_secs(1);
        let reply = a
            .stream(
                b.local_addr(),
                ServiceId(1),
                send(vec![b"ab", b"c", b"de"]),
                t,
            )
            .await
            .unwrap();
        assert_eq!(reply, Bytes::from_static(b"abcde"));

        // A stream whose frames can't arrive fails at its deadline; its handler never saw
        // the end of it.
        let (tx, rx) = mpsc::channel(1);
        let pending = tokio::spawn({
            let a = a.clone();
            let to = b.local_addr();
            async move { a.stream(to, ServiceId(1), rx, t).await }
        });
        tx.send(Bytes::from_static(b"x")).await.unwrap();
        net.partition(&[addr(1, 1).ip()], &[addr(2, 1).ip()]);
        let _ = tx.send(Bytes::from_static(b"y")).await;
        drop(tx);
        assert!(matches!(
            pending.await.unwrap(),
            Err(TransportError::Unreachable(_))
        ));
    }
}
