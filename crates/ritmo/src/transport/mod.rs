//! Transport abstractions for event flow between Executor and Workers.
//!
//! The transport layer provides two traits for the different roles:
//!
//! - **ServerTransport**: Used by Executor to manage multiple worker connections
//! - **ClientTransport**: Used by Workers to communicate with the Executor
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │                         Executor                             │
//! │  ┌───────────────────────────────────────────────────────┐  │
//! │  │            ServerTransport                             │  │
//! │  │  ┌─────────────────────────────────────────────────┐  │  │
//! │  │  │  connections: HashMap<WorkerId, Connection>     │  │  │
//! │  │  └───────┬────────────┬────────────┬──────────────┘  │  │
//! │  └──────────┼────────────┼────────────┼─────────────────┘  │
//! └─────────────┼────────────┼────────────┼─────────────────────┘
//!               │            │            │
//!          WebSocket    WebSocket    WebSocket
//!               │            │            │
//!         ┌─────┴─────┐ ┌────┴────┐ ┌────┴────┐
//!         │  Worker A │ │Worker B │ │Worker C │
//!         │  (Client) │ │(Client) │ │(Client) │
//!         └───────────┘ └─────────┘ └─────────┘
//! ```
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::transport::{
//!     ServerTransport, ClientTransport,
//!     WebSocketServerTransport, WebSocketClientTransport,
//! };
//!
//! // Executor side
//! let server = WebSocketServerTransport::bind("0.0.0.0:8080").await?;
//! let mut events = server.recv().await?;
//! while let Some(worker_event) = events.next().await {
//!     println!("From worker {}: {:?}", worker_event.worker_id, worker_event.event);
//! }
//!
//! // Worker side
//! let client = WebSocketClientTransport::connect("ws://scheduler:8080", worker_id).await?;
//! client.send(event).await?;
//! ```

mod channel;
mod websocket;

pub use channel::{ChannelClientFactory, ChannelClientTransport, ChannelServerTransport};
pub use websocket::{
    WebSocketClientTransport, WebSocketServerTransport, WorkerConnection, WorkerId,
};

use std::fmt;
use std::pin::Pin;

use async_trait::async_trait;
use futures::Stream;
use thiserror::Error;

use crate::events::Event;

/// Event stream from client transport (single connection).
pub type EventStream = Pin<Box<dyn Stream<Item = Result<Event, TransportError>> + Send>>;

// ============================================================================
// ClientConnector trait
// ============================================================================

/// Factory for creating client transports.
///
/// Used by LocalExecutor to create transports for spawned Workers.
/// Different implementations support different transport types:
/// - `WebSocketConnector`: Connects via WebSocket to a server address
/// - `ChannelClientFactory`: Returns channel-based clients (for testing)
#[async_trait]
pub trait ClientConnector: Send + Sync + Clone + 'static {
    /// The client transport type this connector creates.
    type Transport: ClientTransport;

    /// Create a new client transport for a worker.
    async fn connect(&self, worker_id: WorkerId) -> Result<Self::Transport, TransportError>;
}

/// WebSocket-based client connector.
///
/// Connects to a WebSocket server at the specified address.
#[derive(Clone)]
pub struct WebSocketConnector {
    /// Server address to connect to (e.g., "ws://127.0.0.1:8080")
    pub server_addr: String,
}

impl WebSocketConnector {
    /// Create a new WebSocket connector for the given server address.
    pub fn new(server_addr: impl Into<String>) -> Self {
        Self {
            server_addr: server_addr.into(),
        }
    }
}

#[async_trait]
impl ClientConnector for WebSocketConnector {
    type Transport = WebSocketClientTransport;

    async fn connect(&self, worker_id: WorkerId) -> Result<Self::Transport, TransportError> {
        WebSocketClientTransport::connect(&self.server_addr, worker_id).await
    }
}

/// Event stream from server transport (includes worker identification).
pub type WorkerEventStream =
    Pin<Box<dyn Stream<Item = Result<WorkerEvent, TransportError>> + Send>>;

/// Event with worker identification for server-side routing.
#[derive(Debug, Clone)]
pub struct WorkerEvent {
    /// The worker that sent this event.
    pub worker_id: WorkerId,
    /// The event payload.
    pub event: Event,
}

/// Errors that can occur during transport operations.
#[derive(Debug, Error)]
pub enum TransportError {
    /// Failed to establish connection to the transport backend.
    #[error("connection failed: {0}")]
    ConnectionFailed(String),

    /// Connection was lost.
    #[error("connection lost: {0}")]
    ConnectionLost(String),

    /// Failed to send an event.
    #[error("send failed: {0}")]
    SendFailed(String),

    /// Failed to receive events.
    #[error("recv failed: {0}")]
    RecvFailed(String),

    /// Worker not found for routing.
    #[error("worker not found: {0}")]
    WorkerNotFound(WorkerId),

    /// Serialization or deserialization error.
    #[error("serialization error: {0}")]
    Serialization(String),
}

/// Server-side transport for managing multiple worker connections.
///
/// The transport internally handles:
/// - Accepting new worker connections
/// - Tracking connections by WorkerId
/// - Routing events to specific workers
/// - Handling disconnections and reconnections
#[async_trait]
pub trait ServerTransport: Send + Sync + 'static {
    /// Send an event to a specific worker.
    async fn send(&self, event: Event, worker_id: WorkerId) -> Result<(), TransportError>;

    /// Receive events from all connected workers.
    /// The stream yields WorkerEvent which includes the worker_id.
    async fn recv(&self) -> Result<WorkerEventStream, TransportError>;

    /// Get list of currently connected workers.
    fn connected_workers(&self) -> Vec<WorkerId>;
}

/// Client-side transport for a single worker connection.
#[async_trait]
pub trait ClientTransport: Send + Sync + Clone + 'static {
    /// Send an event to the server (Executor).
    async fn send(&self, event: Event) -> Result<(), TransportError>;

    /// Receive events from the server.
    async fn recv(&self) -> Result<EventStream, TransportError>;
}

// Implement Display for WorkerId to support TransportError::WorkerNotFound
impl fmt::Display for WorkerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_transport_error_display() {
        let err = TransportError::ConnectionFailed("timeout".to_string());
        assert_eq!(format!("{}", err), "connection failed: timeout");

        let err = TransportError::ConnectionLost("reset".to_string());
        assert_eq!(format!("{}", err), "connection lost: reset");

        let err = TransportError::SendFailed("channel closed".to_string());
        assert_eq!(format!("{}", err), "send failed: channel closed");

        let err = TransportError::RecvFailed("unauthorized".to_string());
        assert_eq!(format!("{}", err), "recv failed: unauthorized");

        let err = TransportError::Serialization("invalid json".to_string());
        assert_eq!(format!("{}", err), "serialization error: invalid json");
    }

    #[test]
    fn test_worker_not_found_error() {
        use uuid::Uuid;
        let worker_id = WorkerId(Uuid::nil());
        let err = TransportError::WorkerNotFound(worker_id);
        assert!(format!("{}", err).contains("worker not found"));
    }
}
