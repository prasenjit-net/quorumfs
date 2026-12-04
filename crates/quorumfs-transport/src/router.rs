use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

use crate::{ServiceId, TransportError};

/// How many requests may wait for one service's handler.
const QUEUE_DEPTH: usize = 1024;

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

/// Routes incoming requests to the handler registered for their service.
///
/// Shared by every [`Transport`](crate::Transport) implementation.
#[derive(Clone, Debug, Default)]
pub struct ServiceRouter {
    services: Arc<Mutex<HashMap<ServiceId, mpsc::Sender<Incoming>>>>,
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
