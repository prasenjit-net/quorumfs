use std::future::Future;
use std::io;
use std::net::SocketAddr;

use bytes::{Bytes, BytesMut};
use tokio::net::UdpSocket;

/// The largest datagram a [`DatagramSocket`] receives. Gossip stays well under this.
pub const MAX_DATAGRAM_BYTES: usize = 2048;

/// Unreliable, unordered datagrams, for gossip.
pub trait DatagramSocket: Send + Sync + 'static {
    /// The address this socket is bound to.
    fn local_addr(&self) -> SocketAddr;

    /// Send one datagram. Delivery is not guaranteed.
    fn send_to(&self, to: SocketAddr, data: Bytes) -> impl Future<Output = io::Result<()>> + Send;

    /// Receive the next datagram and its sender.
    fn recv_from(&self) -> impl Future<Output = io::Result<(SocketAddr, Bytes)>> + Send;
}

/// A UDP socket.
#[derive(Debug)]
pub struct UdpDatagrams {
    socket: UdpSocket,
    local: SocketAddr,
}

impl UdpDatagrams {
    /// Bind a UDP socket to `addr`.
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        let socket = UdpSocket::bind(addr).await?;
        let local = socket.local_addr()?;
        Ok(Self { socket, local })
    }
}

impl DatagramSocket for UdpDatagrams {
    fn local_addr(&self) -> SocketAddr {
        self.local
    }

    async fn send_to(&self, to: SocketAddr, data: Bytes) -> io::Result<()> {
        self.socket.send_to(&data, to).await.map(|_| ())
    }

    async fn recv_from(&self) -> io::Result<(SocketAddr, Bytes)> {
        let mut buf = BytesMut::zeroed(MAX_DATAGRAM_BYTES);
        let (len, from) = self.socket.recv_from(&mut buf).await?;
        buf.truncate(len);
        Ok((from, buf.freeze()))
    }
}
