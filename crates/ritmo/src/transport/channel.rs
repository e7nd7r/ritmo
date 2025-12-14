//! In-memory channel-based transport for testing.
//!
//! Provides a simple transport implementation using tokio channels
//! instead of WebSocket, suitable for testing without network I/O.
//!
//! # Bidirectional Communication
//!
//! The channel transport supports bidirectional communication:
//! - Workers send events to the server via `ClientTransport::send()`
//! - Server sends events (e.g., acks) to workers via `ServerTransport::send()`
//! - Workers receive events via `ClientTransport::recv()`

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::{
    ClientTransport, EventStream, ServerTransport, TransportError, WorkerEvent, WorkerEventStream,
    WorkerId,
};
use crate::events::Event;

/// Channel for sending events from server to a specific worker.
type WorkerChannel = mpsc::Sender<Event>;

/// Server-side of the channel transport.
///
/// Receives events from connected ChannelClientTransports and can send
/// events back to specific workers (e.g., acknowledgments).
pub struct ChannelServerTransport {
    /// Receiver for events from workers.
    event_rx: Mutex<Option<mpsc::Receiver<WorkerEvent>>>,
    /// Sender for events from workers (kept for factory).
    #[allow(dead_code)]
    event_tx: mpsc::Sender<WorkerEvent>,
    /// Channels to send events to specific workers.
    worker_channels: Arc<Mutex<HashMap<WorkerId, WorkerChannel>>>,
}

impl ChannelServerTransport {
    /// Create a new channel transport pair.
    ///
    /// Returns the server transport and a factory for creating client transports.
    pub fn new() -> (Self, ChannelClientFactory) {
        let (event_tx, event_rx) = mpsc::channel(1000);
        let worker_channels = Arc::new(Mutex::new(HashMap::new()));
        let server = Self {
            event_rx: Mutex::new(Some(event_rx)),
            event_tx: event_tx.clone(),
            worker_channels: worker_channels.clone(),
        };
        let factory = ChannelClientFactory {
            event_tx,
            worker_channels,
        };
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
    async fn send(&self, event: Event, worker_id: WorkerId) -> Result<(), TransportError> {
        // Clone sender while holding lock, then release before await
        let channel = {
            let channels = self.worker_channels.lock();
            channels
                .get(&worker_id)
                .ok_or(TransportError::WorkerNotFound(worker_id))?
                .clone()
        };

        channel
            .send(event)
            .await
            .map_err(|e| TransportError::SendFailed(e.to_string()))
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
        self.worker_channels.lock().keys().copied().collect()
    }
}

/// Factory for creating client transports connected to a ChannelServerTransport.
#[derive(Clone)]
pub struct ChannelClientFactory {
    /// Sender for worker→server events.
    event_tx: mpsc::Sender<WorkerEvent>,
    /// Shared map of server→worker channels (registered when clients connect).
    worker_channels: Arc<Mutex<HashMap<WorkerId, WorkerChannel>>>,
}

impl ChannelClientFactory {
    /// Create a new client transport.
    ///
    /// This registers a channel for the server to send events to this worker.
    pub fn create_client(&self, worker_id: WorkerId) -> ChannelClientTransport {
        // Create channel for server→worker communication
        let (server_tx, client_rx) = mpsc::channel(100);

        // Register with server so it can send to this worker
        self.worker_channels.lock().insert(worker_id, server_tx);

        ChannelClientTransport {
            worker_id,
            event_tx: self.event_tx.clone(),
            event_rx: Arc::new(Mutex::new(Some(client_rx))),
        }
    }
}

/// Client-side of the channel transport.
///
/// Supports bidirectional communication:
/// - `send()` sends events to the server
/// - `recv()` receives events from the server (e.g., acks, task assignments)
#[derive(Clone)]
pub struct ChannelClientTransport {
    worker_id: WorkerId,
    /// Channel to send events to the server.
    event_tx: mpsc::Sender<WorkerEvent>,
    /// Channel to receive events from the server.
    event_rx: Arc<Mutex<Option<mpsc::Receiver<Event>>>>,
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
}

#[async_trait]
impl super::ClientConnector for ChannelClientFactory {
    type Transport = ChannelClientTransport;

    async fn connect(&self, worker_id: WorkerId) -> Result<Self::Transport, TransportError> {
        Ok(self.create_client(worker_id))
    }
}
