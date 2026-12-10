//! Transport layer and node environment for quorumfs.
//!
//! - [`Transport`]: request/response messaging between nodes, multiplexed by [`ServiceId`],
//!   and ordered streams of frames for bulk transfers such as snapshots.
//!   [`QuicTransport`] implements it over QUIC with mutual TLS; `quorumfs-testkit` has a
//!   seeded simulation.
//! - [`DatagramSocket`]: unreliable datagrams for gossip. [`UdpDatagrams`] is the real one.
//! - [`Clock`]: wall and monotonic time, so tests can add drift, steps and pauses.
//!
//! Internal crate: use the `quorumfs` crate instead.

#[cfg(feature = "certs")]
mod ca;
mod clock;
mod datagram;
mod handshake;
mod quic;
mod router;
mod tls;

use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::mpsc;

#[cfg(feature = "certs")]
pub use ca::{ClusterCa, NodeCert};
pub use clock::{Clock, SystemClock};
pub use datagram::{DatagramSocket, MAX_DATAGRAM_BYTES, UdpDatagrams};
pub use handshake::Handshake;
pub use quic::QuicTransport;
pub use router::{Incoming, IncomingStream, STREAM_WINDOW, ServiceRouter, StreamSink};
pub use tls::{DEFAULT_SERVER_NAME, TlsConfig};

/// The largest request or response body, or stream frame, a transport carries.
pub const MAX_MESSAGE_BYTES: usize = 16 << 20;

/// Which service on the receiving node handles a request.
///
/// Each part of quorumfs that talks to its peers (Raft groups, the cache, operator calls)
/// registers its own service with [`Transport::serve`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ServiceId(pub u8);

/// Why a request failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TransportError {
    /// No response arrived before the deadline, after the whole request was sent. The
    /// request may or may not have been handled. A deadline that passes before then is
    /// [`Unreachable`](Self::Unreachable).
    #[error("request timed out")]
    Timeout,
    /// The request was never fully sent: the peer could not be reached, or the connection
    /// failed before the whole request was written. The peer did not handle it.
    #[error("peer unreachable: {0}")]
    Unreachable(String),
    /// The peer has no handler for this service.
    #[error("no handler for service {0:?}")]
    NoService(ServiceId),
    /// The peer's handler dropped the request without responding.
    #[error("request dropped by the handler")]
    Dropped,
    /// The peer's handler queue is full.
    #[error("handler overloaded")]
    Overloaded,
    /// The body is larger than [`MAX_MESSAGE_BYTES`].
    #[error("message too large")]
    TooLarge,
    /// A handler for this service is already registered on this node.
    #[error("service {0:?} is already served")]
    AlreadyServed(ServiceId),
    /// The peer sent something that isn't a valid response.
    #[error("protocol error: {0}")]
    Protocol(String),
    /// The peer refused the connection: it belongs to another cluster or profile, or shares
    /// no wire protocol version with this node. See [`Handshake`].
    #[error("peer refused the connection: {0}")]
    Refused(String),
    /// The TLS configuration is invalid.
    #[error("TLS configuration: {0}")]
    Tls(String),
    /// A socket error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// The whole request was sent, then the connection failed before the response
    /// arrived. The peer may or may not have handled it.
    #[error("response lost: {0}")]
    Lost(String),
}

/// Request/response messaging between nodes.
///
/// Implementations are cheap to clone; clones share one endpoint.
pub trait Transport: Clone + Send + Sync + 'static {
    /// The address peers use to reach this node.
    fn local_addr(&self) -> SocketAddr;

    /// Send `body` to `service` on the node at `to` and wait for its response.
    ///
    /// On [`TransportError::Timeout`] and [`TransportError::Lost`] the outcome is unknown:
    /// the handler may have run. On [`TransportError::Unreachable`] it did not: the request
    /// was never fully sent.
    fn request(
        &self,
        to: SocketAddr,
        service: ServiceId,
        body: Bytes,
        timeout: Duration,
    ) -> impl Future<Output = Result<Bytes, TransportError>> + Send;

    /// Receive requests for `service`. Only one receiver per service may be live at a time.
    fn serve(&self, service: ServiceId) -> Result<mpsc::Receiver<Incoming>, TransportError>;

    /// Send `frames` to `service` on the node at `to` as one ordered stream, and wait for
    /// the response its handler sends after reading them. The stream ends when `frames`
    /// closes. Frames flow with backpressure, so a large transfer is never held whole in
    /// memory on either side; each is at most [`MAX_MESSAGE_BYTES`].
    ///
    /// `timeout` covers the whole stream. On [`TransportError::Timeout`] and
    /// [`TransportError::Lost`] the outcome is unknown; on [`TransportError::Unreachable`]
    /// the handler never saw the end of the stream.
    fn stream(
        &self,
        to: SocketAddr,
        service: ServiceId,
        frames: mpsc::Receiver<Bytes>,
        timeout: Duration,
    ) -> impl Future<Output = Result<Bytes, TransportError>> + Send;

    /// Receive streams for `service`. Only one receiver per service may be live at a time;
    /// it is apart from [`serve`](Self::serve)'s.
    fn serve_streams(
        &self,
        service: ServiceId,
    ) -> Result<mpsc::Receiver<IncomingStream>, TransportError>;
}
