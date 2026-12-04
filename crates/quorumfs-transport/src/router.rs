use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

use crate::{ServiceId, TransportError};

/// How many requests may wait for one service's handler.
const QUEUE_DEPTH: usize = 1024;

/// How many frames of one stream may wait for its handler to read them.
pub const STREAM_WINDOW: usize = 8;

/// A request waiting for its handler's response.
#[derive(Debug)]
pub struct Incoming {
    /// The sender's transport address.
    pub from: SocketAddr,
    /// The request body.
    pub body: Bytes,
    reply: oneshot::Sender<Bytes>,
}

impl Incoming {
    /// Send the response. Dropping an `Incoming` without responding fails the request with
    /// [`TransportError::Dropped`].
    pub fn respond(self, body: Bytes) {
        // The requester may have given up already; nothing to do then.
        let _ = self.reply.send(body);
    }
}

/// A stream of frames waiting for its handler: read them all with
/// [`next`](Self::next), then respond.
#[derive(Debug)]
pub struct IncomingStream {
    /// The sender's transport address.
    pub from: SocketAddr,
    /// The frames, then `None` once the sender has finished. Closing without that `None`
    /// means the stream broke off.
    frames: mpsc::Receiver<Option<Bytes>>,
    finished: bool,
    reply: oneshot::Sender<Bytes>,
}

impl IncomingStream {
    /// The next frame, `Ok(None)` after the last one, or an error if the stream broke off
    /// before its sender finished it.
    pub async fn next(&mut self) -> Result<Option<Bytes>, TransportError> {
        if self.finished {
            return Ok(None);
        }
        match self.frames.recv().await {
            Some(Some(frame)) => Ok(Some(frame)),
            Some(None) => {
                self.finished = true;
                Ok(None)
            }
            None => Err(TransportError::Unreachable("the stream broke off".into())),
        }
    }

    /// Send the response. Dropping an `IncomingStream` without responding fails the stream
    /// with [`TransportError::Dropped`].
    pub fn respond(self, body: Bytes) {
        let _ = self.reply.send(body);
    }
}

/// A stream handed to its handler: [`send`](Self::send) its frames, then
/// [`finish`](Self::finish) it and wait on `reply`. Dropping it unfinished tells the handler
/// the stream broke off.
#[derive(Debug)]
pub struct StreamSink {
    frames: mpsc::Sender<Option<Bytes>>,
    /// The handler's response.
    pub reply: oneshot::Receiver<Bytes>,
}

impl StreamSink {
    /// Pass on the next frame, waiting while the handler is behind. `false` if the handler
    /// stopped reading.
    pub async fn send(&self, frame: Bytes) -> bool {
        self.frames.send(Some(frame)).await.is_ok()
    }

    /// Tell the handler the last frame has been sent.
    pub async fn finish(&self) {
        let _ = self.frames.send(None).await;
    }
}

/// Routes incoming requests and streams to the handler registered for their service.
///
/// Shared by every [`Transport`](crate::Transport) implementation.
#[derive(Clone, Debug, Default)]
pub struct ServiceRouter {
    services: Arc<Mutex<HashMap<ServiceId, mpsc::Sender<Incoming>>>>,
    streams: Arc<Mutex<HashMap<ServiceId, mpsc::Sender<IncomingStream>>>>,
}

impl ServiceRouter {
    /// An empty router.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a handler for `service`. A service whose receiver was dropped can be
    /// registered again.
    pub fn register(&self, service: ServiceId) -> Result<mpsc::Receiver<Incoming>, TransportError> {
        let mut services = self.services.lock().expect("router lock");
        if services.get(&service).is_some_and(|tx| !tx.is_closed()) {
            return Err(TransportError::AlreadyServed(service));
        }
        let (tx, rx) = mpsc::channel(QUEUE_DEPTH);
        services.insert(service, tx);
        Ok(rx)
    }

    /// Hand a request to its handler; the receiver resolves with the response.
    pub fn dispatch(
        &self,
        from: SocketAddr,
        service: ServiceId,
        body: Bytes,
    ) -> Result<oneshot::Receiver<Bytes>, TransportError> {
        let tx = self
            .services
            .lock()
            .expect("router lock")
            .get(&service)
            .cloned()
            .ok_or(TransportError::NoService(service))?;
        let (reply, rx) = oneshot::channel();
        tx.try_send(Incoming { from, body, reply })
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => TransportError::Overloaded,
                mpsc::error::TrySendError::Closed(_) => TransportError::NoService(service),
            })?;
        Ok(rx)
    }

    /// Register a handler for streams to `service`, apart from its requests.
    pub fn register_streams(
        &self,
        service: ServiceId,
    ) -> Result<mpsc::Receiver<IncomingStream>, TransportError> {
        let mut streams = self.streams.lock().expect("router lock");
        if streams.get(&service).is_some_and(|tx| !tx.is_closed()) {
            return Err(TransportError::AlreadyServed(service));
        }
        let (tx, rx) = mpsc::channel(QUEUE_DEPTH);
        streams.insert(service, tx);
        Ok(rx)
    }

    /// Hand a new stream to its handler.
    pub fn dispatch_stream(
        &self,
        from: SocketAddr,
        service: ServiceId,
    ) -> Result<StreamSink, TransportError> {
        let tx = self
            .streams
            .lock()
            .expect("router lock")
            .get(&service)
            .cloned()
            .ok_or(TransportError::NoService(service))?;
        let (frames, frames_rx) = mpsc::channel(STREAM_WINDOW);
        let (reply, reply_rx) = oneshot::channel();
        tx.try_send(IncomingStream {
            from,
            frames: frames_rx,
            finished: false,
            reply,
        })
        .map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => TransportError::Overloaded,
            mpsc::error::TrySendError::Closed(_) => TransportError::NoService(service),
        })?;
        Ok(StreamSink {
            frames,
            reply: reply_rx,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr() -> SocketAddr {
        "127.0.0.1:1".parse().unwrap()
    }

    #[tokio::test]
    async fn dispatches_to_the_registered_service() {
        let router = ServiceRouter::new();
        let mut rx = router.register(ServiceId(1)).unwrap();
        let reply = router
            .dispatch(addr(), ServiceId(1), Bytes::from_static(b"ping"))
            .unwrap();
        let incoming = rx.recv().await.unwrap();
        assert_eq!(incoming.body, Bytes::from_static(b"ping"));
        incoming.respond(Bytes::from_static(b"pong"));
        assert_eq!(reply.await.unwrap(), Bytes::from_static(b"pong"));
    }

    #[test]
    fn unknown_and_duplicate_services_are_refused() {
        let router = ServiceRouter::new();
        assert!(matches!(
            router.dispatch(addr(), ServiceId(9), Bytes::new()),
            Err(TransportError::NoService(ServiceId(9)))
        ));
        let rx = router.register(ServiceId(1)).unwrap();
        assert!(matches!(
            router.register(ServiceId(1)),
            Err(TransportError::AlreadyServed(_))
        ));
        drop(rx);
        router
            .register(ServiceId(1))
            .expect("re-register after the receiver is dropped");
    }
}
