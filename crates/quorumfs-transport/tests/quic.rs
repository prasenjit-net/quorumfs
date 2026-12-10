//! Real-network tests for the QUIC transport, on localhost.

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use quorumfs_transport::{
    Handshake, QuicTransport, ServiceId, TlsConfig, Transport, TransportError,
};
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, ExtendedKeyUsagePurpose, IsCa, KeyPair,
};

const ECHO: ServiceId = ServiceId(7);
const TIMEOUT: Duration = Duration::from_secs(5);

/// A cluster CA that issues node certificates.
struct Ca {
    ca: CertifiedIssuer<'static, KeyPair>,
}

impl Ca {
    fn new() -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        Self {
            ca: CertifiedIssuer::self_signed(params, key).unwrap(),
        }
    }

    fn node_tls(&self, name: &str) -> TlsConfig {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![name.to_owned()]).unwrap();
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let cert = params.signed_by(&key, &self.ca).unwrap();
        TlsConfig::from_pem(cert.pem(), key.serialize_pem(), self.ca.pem()).unwrap()
    }
}

fn localhost() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

async fn node(tls: &TlsConfig) -> QuicTransport {
    QuicTransport::bind(localhost(), tls).await.unwrap()
}

/// Serve `ECHO` on `t`, answering each request with its body reversed.
fn serve_echo(t: &QuicTransport) {
    let mut rx = t.serve(ECHO).unwrap();
    tokio::spawn(async move {
        while let Some(req) = rx.recv().await {
            let mut body = req.body.to_vec();
            body.reverse();
            let mut reply = format!("{}|", req.from).into_bytes();
            reply.extend(body);
            req.respond(reply.into());
        }
    });
}

#[tokio::test]
async fn request_and_response_over_mutual_tls() {
    let ca = Ca::new();
    let a = node(&ca.node_tls("quorumfs")).await;
    let b = node(&ca.node_tls("quorumfs")).await;
    serve_echo(&b);

    for _ in 0..3 {
        let reply = a
            .request(b.local_addr(), ECHO, Bytes::from_static(b"abc"), TIMEOUT)
            .await
            .unwrap();
        // The handler sees the sender's endpoint address.
        assert_eq!(reply, Bytes::from(format!("{}|cba", a.local_addr())));
    }
    // And the other direction, on the same endpoints.
    serve_echo(&a);
    let reply = b
        .request(a.local_addr(), ECHO, Bytes::from_static(b"xy"), TIMEOUT)
        .await
        .unwrap();
    assert_eq!(reply, Bytes::from(format!("{}|yx", b.local_addr())));
}

#[tokio::test]
async fn peers_from_another_ca_are_refused() {
    let ca = Ca::new();
    let other = Ca::new();
    let b = node(&ca.node_tls("quorumfs")).await;
    serve_echo(&b);

    let stranger = node(&other.node_tls("quorumfs")).await;
    let result = stranger
        .request(b.local_addr(), ECHO, Bytes::from_static(b"hi"), TIMEOUT)
        .await;
    assert!(
        matches!(result, Err(TransportError::Unreachable(_))),
        "{result:?}"
    );

    // A trusted client refuses a server from another CA too.
    serve_echo(&stranger);
    let a = node(&ca.node_tls("quorumfs")).await;
    let result = a
        .request(
            stranger.local_addr(),
            ECHO,
            Bytes::from_static(b"hi"),
            TIMEOUT,
        )
        .await;
    assert!(
        matches!(result, Err(TransportError::Unreachable(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn certificates_must_carry_the_server_name() {
    let ca = Ca::new();
    let b = node(&ca.node_tls("someone-else")).await;
    serve_echo(&b);
    let a = node(&ca.node_tls("quorumfs")).await;
    let result = a
        .request(b.local_addr(), ECHO, Bytes::from_static(b"hi"), TIMEOUT)
        .await;
    assert!(
        matches!(result, Err(TransportError::Unreachable(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn missing_service_dropped_request_and_timeout() {
    let ca = Ca::new();
    let a = node(&ca.node_tls("quorumfs")).await;
    let b = node(&ca.node_tls("quorumfs")).await;

    let result = a
        .request(b.local_addr(), ServiceId(99), Bytes::new(), TIMEOUT)
        .await;
    assert!(
        matches!(result, Err(TransportError::NoService(ServiceId(99)))),
        "{result:?}"
    );

    // A handler that drops requests unanswered.
    let mut dropper = b.serve(ServiceId(1)).unwrap();
    tokio::spawn(async move { while dropper.recv().await.is_some() {} });
    let result = a
        .request(b.local_addr(), ServiceId(1), Bytes::new(), TIMEOUT)
        .await;
    assert!(matches!(result, Err(TransportError::Dropped)), "{result:?}");

    // A handler that never answers.
    let mut hoarder = b.serve(ServiceId(2)).unwrap();
    let held = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Some(req) = hoarder.recv().await {
            held.push(req);
        }
    });
    let result = a
        .request(
            b.local_addr(),
            ServiceId(2),
            Bytes::new(),
            Duration::from_millis(200),
        )
        .await;
    assert!(matches!(result, Err(TransportError::Timeout)), "{result:?}");
    held.abort();
}

#[tokio::test]
async fn unreachable_peer() {
    let ca = Ca::new();
    let a = node(&ca.node_tls("quorumfs")).await;
    // Bind and drop a UDP socket to find a port with nobody behind it.
    let free = std::net::UdpSocket::bind(localhost())
        .unwrap()
        .local_addr()
        .unwrap();
    let result = a
        .request(free, ECHO, Bytes::new(), Duration::from_millis(500))
        .await;
    assert!(
        matches!(
            result,
            Err(TransportError::Timeout | TransportError::Unreachable(_))
        ),
        "{result:?}"
    );
}

#[cfg(feature = "dev-insecure")]
#[tokio::test]
async fn insecure_self_signed_nodes_talk() {
    let a = node(&TlsConfig::insecure_self_signed().unwrap()).await;
    let b = node(&TlsConfig::insecure_self_signed().unwrap()).await;
    serve_echo(&b);
    let reply = a
        .request(b.local_addr(), ECHO, Bytes::from_static(b"ok"), TIMEOUT)
        .await
        .unwrap();
    assert!(reply.ends_with(b"|ko"));
}

fn handshake(profile: u8, proto_min: u16, proto_max: u16) -> Handshake {
    Handshake {
        cluster_id: "test".into(),
        profile,
        proto_min,
        proto_max,
    }
}

#[tokio::test]
async fn peers_with_incompatible_handshakes_are_refused() {
    let ca = Ca::new();
    let tls = |h: Handshake| ca.node_tls("quorumfs").handshake(&h);
    let core = node(&tls(handshake(0, 1, 1))).await;
    let core_v2 = node(&tls(handshake(0, 1, 2))).await;
    let cache = node(&tls(handshake(4, 1, 1))).await;
    let future = node(&tls(handshake(0, 2, 2))).await;
    for t in [&core, &core_v2, &cache, &future] {
        serve_echo(t);
    }
    let ask = |from: &QuicTransport, to: &QuicTransport| {
        let (from, to) = (from.clone(), to.local_addr());
        async move {
            from.request(to, ECHO, Bytes::from_static(b"x"), TIMEOUT)
                .await
        }
    };

    // Overlapping versions in one profile talk.
    ask(&core, &core_v2).await.unwrap();
    ask(&core_v2, &future).await.unwrap();
    // Another profile, or no common version: refused, both ways.
    for (a, b) in [
        (&core, &cache),
        (&cache, &core),
        (&core, &future),
        (&future, &core),
    ] {
        let err = ask(a, b).await.unwrap_err();
        assert!(matches!(err, TransportError::Refused(_)), "{err}");
    }
}

#[tokio::test]
async fn streams_carry_ordered_frames_with_backpressure() {
    let ca = Ca::new();
    let a = node(&ca.node_tls("quorumfs")).await;
    let b = node(&ca.node_tls("quorumfs")).await;
    // The handler sums frame sizes and checks their order.
    let mut streams = b.serve_streams(ECHO).unwrap();
    tokio::spawn(async move {
        while let Some(mut stream) = streams.recv().await {
            let mut total = 0usize;
            let mut next = 0u8;
            while let Some(frame) = stream.next().await.unwrap() {
                assert!(frame.iter().all(|b| *b == next), "frames out of order");
                next = next.wrapping_add(1);
                total += frame.len();
            }
            stream.respond(Bytes::from(total.to_string()));
        }
    });
    // 40 frames of 1 MiB: more than the stream window holds at once.
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    tokio::spawn(async move {
        for i in 0..40u8 {
            tx.send(Bytes::from(vec![i; 1 << 20])).await.unwrap();
        }
    });
    let reply = a.stream(b.local_addr(), ECHO, rx, TIMEOUT).await.unwrap();
    assert_eq!(reply, Bytes::from((40usize << 20).to_string()));

    // An empty stream, and a stream to a service with no stream handler.
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    drop(tx);
    let reply = a.stream(b.local_addr(), ECHO, rx, TIMEOUT).await.unwrap();
    assert_eq!(reply, Bytes::from_static(b"0"));
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    drop(tx);
    assert!(matches!(
        a.stream(b.local_addr(), ServiceId(9), rx, TIMEOUT).await,
        Err(TransportError::NoService(ServiceId(9)))
    ));
}

#[tokio::test]
async fn a_peer_that_stops_after_the_request_arrived_loses_the_response() {
    let ca = Ca::new();
    let a = node(&ca.node_tls("quorumfs")).await;
    let b = node(&ca.node_tls("quorumfs")).await;
    let to = b.local_addr();
    let mut rx = b.serve(ServiceId(1)).unwrap();
    let request = tokio::spawn({
        let a = a.clone();
        async move { a.request(to, ServiceId(1), Bytes::new(), TIMEOUT).await }
    });
    // The whole request arrived; the peer stops before it answers.
    let incoming = rx.recv().await.unwrap();
    drop(b);
    let result = request.await.unwrap();
    assert!(matches!(result, Err(TransportError::Lost(_))), "{result:?}");
    drop(incoming);
}

#[tokio::test]
async fn a_deadline_before_the_request_is_sent_is_unreachable() {
    let ca = Ca::new();
    let a = node(&ca.node_tls("quorumfs")).await;
    // Nothing listens there, so the handshake never completes.
    let free = std::net::UdpSocket::bind(localhost())
        .unwrap()
        .local_addr()
        .unwrap();
    let result = a
        .request(free, ECHO, Bytes::new(), Duration::from_millis(200))
        .await;
    assert!(
        matches!(result, Err(TransportError::Unreachable(_))),
        "{result:?}"
    );
}
