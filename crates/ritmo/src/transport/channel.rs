//! In-memory channel-based transport for testing.
//!
//! Provides a simple transport implementation using tokio channels
//! instead of WebSocket, suitable for testing without network I/O.

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::{
    ClientTransport, EventStream, ServerTransport, TransportError, WorkerEvent, WorkerEventStream,
    WorkerId,
};
use crate::events::Event;

/// Server-side of the channel transport.
///
/// Receives events from connected ChannelClientTransports.
pub struct ChannelServerTransport {
    event_rx: Mutex<Option<mpsc::Receiver<WorkerEvent>>>,
    #[allow(dead_code)]
    event_tx: mpsc::Sender<WorkerEvent>,
}

impl ChannelServerTransport {
    /// Create a new channel transport pair.
    ///
    /// Returns the server transport and a factory for creating client transports.
    pub fn new() -> (Self, ChannelClientFactory) {
        let (event_tx, event_rx) = mpsc::channel(1000);
        let server = Self {
            event_rx: Mutex::new(Some(event_rx)),
            event_tx: event_tx.clone(),
        };
        let factory = ChannelClientFactory { event_tx };
        (server, factory)
    }
}

impl Default for ChannelServerTransport {
    fn default() -> Self {
        Self::new().0
    }
}

#[async_trait]
impl ServerTransport for ChannelServerTransport {
    async fn send(&self, _event: Event, _worker_id: WorkerId) -> Result<(), TransportError> {
        // For testing, we don't need server->worker communication
        // Workers only send events to server, not the reverse
        Err(TransportError::SendFailed(
            "channel transport doesn't support server->worker sends".into(),
        ))
    }

    async fn recv(&self) -> Result<WorkerEventStream, TransportError> {
        let rx = self
            .event_rx
            .lock()
            .take()
            .ok_or_else(|| TransportError::RecvFailed("already receiving".to_string()))?;

        let stream = futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|event| (Ok(event), rx))
        });

        Ok(Box::pin(stream))
    }

    fn connected_workers(&self) -> Vec<WorkerId> {
        // For testing, we don't track connected workers
        Vec::new()
    }
}

/// Factory for creating client transports connected to a ChannelServerTransport.
#[derive(Clone)]
pub struct ChannelClientFactory {
    event_tx: mpsc::Sender<WorkerEvent>,
}

impl ChannelClientFactory {
    /// Create a new client transport.
    pub fn create_client(&self, worker_id: WorkerId) -> ChannelClientTransport {
        ChannelClientTransport {
            worker_id,
            event_tx: self.event_tx.clone(),
        }
    }
}

/// Client-side of the channel transport.
///
/// Sends events to the ChannelServerTransport.
#[derive(Clone)]
pub struct ChannelClientTransport {
    worker_id: WorkerId,
    event_tx: mpsc::Sender<WorkerEvent>,
}

#[async_trait]
impl ClientTransport for ChannelClientTransport {
    async fn send(&self, event: Event) -> Result<(), TransportError> {
        let worker_event = WorkerEvent {
            worker_id: self.worker_id,
            event,
        };
        self.event_tx
            .send(worker_event)
            .await
            .map_err(|e| TransportError::SendFailed(e.to_string()))
    }

    async fn recv(&self) -> Result<EventStream, TransportError> {
        // For testing, workers don't receive events from server
        // They only send events
        Err(TransportError::RecvFailed(
            "channel transport doesn't support server->worker receives".into(),
        ))
    }
}

#[async_trait]
impl super::ClientConnector for ChannelClientFactory {
    type Transport = ChannelClientTransport;

    async fn connect(&self, worker_id: WorkerId) -> Result<Self::Transport, TransportError> {
        Ok(self.create_client(worker_id))
    }
}
