use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use crate::router::{Incoming, IncomingStream, ServiceRouter};
use crate::tls::TlsConfig;
use crate::{MAX_MESSAGE_BYTES, ServiceId, Transport, TransportError};

/// First byte of every request stream: the framing version.
const FRAME_V1: u8 = 1;
/// First byte of a stream of frames, each prefixed by its length as a big-endian `u32`.
const FRAME_STREAM: u8 = 2;

/// Response status, the first byte of every response stream.
mod status {
    pub(super) const OK: u8 = 0;
    pub(super) const NO_SERVICE: u8 = 1;
    pub(super) const DROPPED: u8 = 2;
    pub(super) const OVERLOADED: u8 = 3;
}

/// [`Transport`] over QUIC with mutual TLS.
///
/// One endpoint both accepts and dials. Each request is one bidirectional stream: the request
/// is `[version, service, body…]`, the response `[status, body…]`. A stream of frames is one
/// too: `[FRAME_STREAM, service]`, then each frame as `[len: u32 BE, bytes…]`, and the same
/// response. Connections are pooled per peer and reused by every service.
#[derive(Clone, Debug)]
pub struct QuicTransport {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    endpoint: quinn::Endpoint,
    local: SocketAddr,
    router: ServiceRouter,
    server_name: String,
    connections: Mutex<HashMap<SocketAddr, quinn::Connection>>,
    accept_task: AbortHandle,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.accept_task.abort();
        self.endpoint.close(0u32.into(), b"shutdown");
    }
}

fn transport_config() -> Arc<quinn::TransportConfig> {
    let mut config = quinn::TransportConfig::default();
    config.keep_alive_interval(Some(Duration::from_secs(5)));
    config.max_idle_timeout(Some(
        quinn::IdleTimeout::try_from(Duration::from_secs(30)).expect("valid idle timeout"),
    ));
    config.max_concurrent_bidi_streams(1024u32.into());
    Arc::new(config)
}

impl QuicTransport {
    /// Bind a QUIC endpoint to `addr` and start accepting connections.
    ///
    /// Must be called inside a tokio runtime; the endpoint runs on that runtime.
    pub async fn bind(addr: SocketAddr, tls: &TlsConfig) -> Result<Self, TransportError> {
        let server_crypto = QuicServerConfig::try_from(tls.server.clone())
            .map_err(|e| TransportError::Tls(e.to_string()))?;
        let mut server = quinn::ServerConfig::with_crypto(Arc::new(server_crypto));
        server.transport_config(transport_config());

        let client_crypto = QuicClientConfig::try_from(tls.client.clone())
            .map_err(|e| TransportError::Tls(e.to_string()))?;
        let mut client = quinn::ClientConfig::new(Arc::new(client_crypto));
        client.transport_config(transport_config());

        let mut endpoint = quinn::Endpoint::server(server, addr)?;
        endpoint.set_default_client_config(client);
        let local = endpoint.local_addr()?;

        let router = ServiceRouter::new();
        let accept_task =
            tokio::spawn(accept_loop(endpoint.clone(), router.clone())).abort_handle();
        Ok(Self {
            inner: Arc::new(Inner {
                endpoint,
                local,
                router,
                server_name: tls.server_name.clone(),
                connections: Mutex::new(HashMap::new()),
                accept_task,
            }),
        })
    }

    async fn connection(&self, to: SocketAddr) -> Result<quinn::Connection, TransportError> {
        if let Some(conn) = self.inner.connections.lock().expect("pool lock").get(&to)
            && conn.close_reason().is_none()
        {
            return Ok(conn.clone());
        }
        let conn = self
            .inner
            .endpoint
            .connect(to, &self.inner.server_name)
            .map_err(|e| TransportError::Unreachable(e.to_string()))?
            .await
            .map_err(connect_error)?;
        self.inner
            .connections
            .lock()
            .expect("pool lock")
            .insert(to, conn.clone());
        Ok(conn)
    }

    /// Send a request and read its response, setting `sent` once `finish()` returns.
    /// Failures before that are `Unreachable`: the peer dispatches a request only once it
    /// has read the whole body, up to the end of the stream, which `finish()` sends.
    /// Failures after it are `Lost`.
    async fn request_once(
        &self,
        to: SocketAddr,
        service: ServiceId,
        body: Bytes,
        sent: &mut bool,
    ) -> Result<Bytes, TransportError> {
        let conn = self.connection(to).await?;
        let unreachable = |e: &dyn std::fmt::Display| TransportError::Unreachable(e.to_string());
        let (send, recv) = conn.open_bi().await.map_err(|e| unreachable(&e))?;
        let mut send = Unfinished(Some(send));
        send.stream()
            .write_all(&[FRAME_V1, service.0])
            .await
            .map_err(|e| unreachable(&e))?;
        send.stream()
            .write_all(&body)
            .await
            .map_err(|e| unreachable(&e))?;
        send.finish().map_err(|e| unreachable(&e))?;
        *sent = true;
        read_response(recv, service).await
    }

    /// Send a stream and read its response, setting `sent` once `finish()` returns, as
    /// [`request_once`](Self::request_once) does.
    async fn stream_once(
        &self,
        to: SocketAddr,
        service: ServiceId,
        mut frames: mpsc::Receiver<Bytes>,
        sent: &mut bool,
    ) -> Result<Bytes, TransportError> {
        let conn = self.connection(to).await?;
        let unreachable = |e: &dyn std::fmt::Display| TransportError::Unreachable(e.to_string());
        let (send, recv) = conn.open_bi().await.map_err(|e| unreachable(&e))?;
        let mut send = Unfinished(Some(send));
        send.stream()
            .write_all(&[FRAME_STREAM, service.0])
            .await
            .map_err(|e| unreachable(&e))?;
        while let Some(frame) = frames.recv().await {
            let len = u32::try_from(frame.len())
                .ok()
                .filter(|len| *len as usize <= MAX_MESSAGE_BYTES)
                .ok_or(TransportError::TooLarge)?;
            send.stream()
                .write_all(&len.to_be_bytes())
                .await
                .map_err(|e| unreachable(&e))?;
            send.stream()
                .write_chunk(frame)
                .await
                .map_err(|e| unreachable(&e))?;
        }
        send.finish().map_err(|e| unreachable(&e))?;
        *sent = true;
        read_response(recv, service).await
    }
}

/// A request's send stream until it is finished. Dropped before that (an error, or the
/// deadline), it is reset: quinn finishes a dropped stream, which would hand the peer a
/// request cut short as if it were whole, and break `Unreachable`'s promise that the
/// peer never handled it.
struct Unfinished(Option<quinn::SendStream>);

impl Unfinished {
    fn stream(&mut self) -> &mut quinn::SendStream {
        self.0.as_mut().expect("not finished yet")
    }

    /// Finish the stream: the peer may handle the request from now on.
    fn finish(mut self) -> Result<(), quinn::ClosedStream> {
        self.0.take().expect("not finished yet").finish()
    }
}

impl Drop for Unfinished {
    fn drop(&mut self) {
        if let Some(send) = &mut self.0 {
            let _ = send.reset(0u32.into());
        }
    }
}

/// Read a response: `[status, body…]`. The request was fully sent, so a failure here is
/// [`TransportError::Lost`]: the peer may have handled it.
async fn read_response(
    mut recv: quinn::RecvStream,
    service: ServiceId,
) -> Result<Bytes, TransportError> {
    let response = recv
        .read_to_end(MAX_MESSAGE_BYTES + 1)
        .await
        .map_err(|e| TransportError::Lost(e.to_string()))?;
    let (&status, body) = response
        .split_first()
        .ok_or_else(|| TransportError::Protocol("empty response".into()))?;
    match status {
        status::OK => Ok(Bytes::copy_from_slice(body)),
        status::NO_SERVICE => Err(TransportError::NoService(service)),
        status::DROPPED => Err(TransportError::Dropped),
        status::OVERLOADED => Err(TransportError::Overloaded),
        other => Err(TransportError::Protocol(format!("unknown status {other}"))),
    }
}

/// The error for a deadline that passed: [`TransportError::Timeout`] (outcome unknown) once
/// the request was fully sent, else [`TransportError::Unreachable`] (never handled).
fn timed_out(sent: bool) -> TransportError {
    if sent {
        TransportError::Timeout
    } else {
        TransportError::Unreachable("timed out before the request was sent".into())
    }
}

/// TLS alert `no_application_protocol`: the peers share no ALPN id, so their
/// [`Handshake`](crate::Handshake)s are incompatible.
const NO_APPLICATION_PROTOCOL: u8 = 120;

fn connect_error(e: quinn::ConnectionError) -> TransportError {
    let refused = quinn::TransportErrorCode::crypto(NO_APPLICATION_PROTOCOL);
    let code = match &e {
        quinn::ConnectionError::ConnectionClosed(close) => Some(close.error_code),
        quinn::ConnectionError::TransportError(error) => Some(error.code),
        _ => None,
    };
    if code == Some(refused) {
        TransportError::Refused("no common cluster, profile and protocol version".into())
    } else {
        TransportError::Unreachable(e.to_string())
    }
}

impl Transport for QuicTransport {
    fn local_addr(&self) -> SocketAddr {
        self.inner.local
    }

    async fn request(
        &self,
        to: SocketAddr,
        service: ServiceId,
        body: Bytes,
        timeout: Duration,
    ) -> Result<Bytes, TransportError> {
        if body.len() > MAX_MESSAGE_BYTES {
            return Err(TransportError::TooLarge);
        }
        let mut sent = false;
        let result = tokio::time::timeout(timeout, self.request_once(to, service, body, &mut sent))
            .await
            .unwrap_or_else(|_| Err(timed_out(sent)));
        if matches!(
            result,
            Err(TransportError::Unreachable(_) | TransportError::Lost(_))
        ) {
            // Forget a failed connection so the next request dials again.
            let mut pool = self.inner.connections.lock().expect("pool lock");
            if pool.get(&to).is_some_and(|c| c.close_reason().is_some()) {
                pool.remove(&to);
            }
        }
        result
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
        let mut sent = false;
        let result =
            tokio::time::timeout(timeout, self.stream_once(to, service, frames, &mut sent))
                .await
                .unwrap_or_else(|_| Err(timed_out(sent)));
        if matches!(
            result,
            Err(TransportError::Unreachable(_) | TransportError::Lost(_))
        ) {
            let mut pool = self.inner.connections.lock().expect("pool lock");
            if pool.get(&to).is_some_and(|c| c.close_reason().is_some()) {
                pool.remove(&to);
            }
        }
        result
    }

    fn serve_streams(
        &self,
        service: ServiceId,
    ) -> Result<mpsc::Receiver<IncomingStream>, TransportError> {
        self.inner.router.register_streams(service)
    }
}

async fn accept_loop(endpoint: quinn::Endpoint, router: ServiceRouter) {
    while let Some(incoming) = endpoint.accept().await {
        let router = router.clone();
        tokio::spawn(async move {
            match incoming.await {
                Ok(conn) => serve_connection(conn, router).await,
                Err(e) => tracing::debug!(error = %e, "QUIC handshake failed"),
            }
        });
    }
}

async fn serve_connection(conn: quinn::Connection, router: ServiceRouter) {
    let from = conn.remote_address();
    while let Ok((send, recv)) = conn.accept_bi().await {
        tokio::spawn(serve_stream(from, send, recv, router.clone()));
    }
}

async fn serve_stream(
    from: SocketAddr,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    router: ServiceRouter,
) {
    let mut head = [0u8; 2];
    if recv.read_exact(&mut head).await.is_err() {
        return;
    }
    let service = ServiceId(head[1]);
    let (status, body) = match head[0] {
        FRAME_V1 => {
            let Ok(body) = recv.read_to_end(MAX_MESSAGE_BYTES).await else {
                return;
            };
            match router.dispatch(from, service, Bytes::from(body)) {
                Ok(reply) => match reply.await {
                    Ok(body) => (status::OK, body),
                    Err(_) => (status::DROPPED, Bytes::new()),
                },
                Err(TransportError::Overloaded) => (status::OVERLOADED, Bytes::new()),
                Err(_) => (status::NO_SERVICE, Bytes::new()),
            }
        }
        FRAME_STREAM => match serve_frames(from, service, &mut recv, &router).await {
            Some(answer) => answer,
            None => return,
        },
        _ => {
            let _ = send.reset(1u32.into());
            return;
        }
    };
    if send.write_all(&[status]).await.is_ok() && send.write_all(&body).await.is_ok() {
        let _ = send.finish();
    }
}

/// Feed a stream's frames to its handler and wait for its response. `None` if the stream
/// broke off.
async fn serve_frames(
    from: SocketAddr,
    service: ServiceId,
    recv: &mut quinn::RecvStream,
    router: &ServiceRouter,
) -> Option<(u8, Bytes)> {
    let sink = match router.dispatch_stream(from, service) {
        Ok(sink) => sink,
        Err(TransportError::Overloaded) => return Some((status::OVERLOADED, Bytes::new())),
        Err(_) => return Some((status::NO_SERVICE, Bytes::new())),
    };
    loop {
        let mut len = [0u8; 4];
        match recv.read_exact(&mut len).await {
            Ok(()) => {}
            Err(quinn::ReadExactError::FinishedEarly(0)) => break,
            Err(_) => return None,
        }
        let len = u32::from_be_bytes(len) as usize;
        if len > MAX_MESSAGE_BYTES {
            return None;
        }
        let mut frame = vec![0; len];
        recv.read_exact(&mut frame).await.ok()?;
        if !sink.send(Bytes::from(frame)).await {
            // The handler stopped reading: tell the sender to stop sending.
            let _ = recv.stop(0u32.into());
            break;
        }
    }
    sink.finish().await;
    Some(match sink.reply.await {
        Ok(body) => (status::OK, body),
        Err(_) => (status::DROPPED, Bytes::new()),
    })
}
