//! Transport abstractions for event flow between workers and scheduler.
//!
//! The `EventTransport` trait abstracts how events flow between workers and
//! the scheduler. This enables different backends for different deployment
//! scenarios:
//!
//! - **ChannelTransport** (local): In-memory channels for LocalExecutor
//! - **GrpcTransport** (K8s): gRPC streams for K8sExecutor (future)
//! - **KafkaTransport** (K8s): Kafka topics for high-throughput (future)
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::transport::{EventTransport, ChannelTransport};
//!
//! let (transport, receiver) = ChannelTransport::new(100);
//!
//! // Worker publishes events
//! transport.publish(event).await?;
//!
//! // Executor subscribes to events
//! let mut stream = transport.subscribe().await?;
//! while let Some(event) = stream.next().await {
//!     // handle event
//! }
//! ```

use std::pin::Pin;

use async_trait::async_trait;
use futures::Stream;
use thiserror::Error;

use crate::events::Event;

/// A stream of events from the transport layer.
///
/// This type alias represents a pinned, boxed, sendable stream of events
/// that can be used across async boundaries.
pub type EventStream = Pin<Box<dyn Stream<Item = Result<Event, TransportError>> + Send>>;

/// Errors that can occur during transport operations.
#[derive(Debug, Error)]
pub enum TransportError {
    /// Failed to establish connection to the transport backend.
    #[error("connection failed: {0}")]
    ConnectionFailed(String),

    /// Failed to publish an event.
    #[error("publish failed: {0}")]
    PublishFailed(String),

    /// Failed to subscribe to events.
    #[error("subscribe failed: {0}")]
    SubscribeFailed(String),

    /// Serialization or deserialization error.
    #[error("serialization error: {0}")]
    Serialization(String),
}

/// Transport for events between workers and scheduler.
///
/// This trait abstracts the mechanism for sending and receiving events,
/// allowing different implementations for different deployment scenarios.
///
/// # Implementation Requirements
///
/// Implementations must be:
/// - **Send**: Can be transferred across threads
/// - **Sync**: Can be shared between threads
/// - **Clone**: Can be cheaply cloned (use `Arc` internally for shared state)
/// - **'static**: No borrowed references
///
/// # Example Implementation
///
/// ```ignore
/// #[derive(Clone)]
/// pub struct MyTransport {
///     inner: Arc<MyTransportInner>,
/// }
///
/// #[async_trait]
/// impl EventTransport for MyTransport {
///     async fn publish(&self, event: Event) -> Result<(), TransportError> {
///         // Send event to backend
///     }
///
///     async fn subscribe(&self) -> Result<EventStream, TransportError> {
///         // Return a stream of events
///     }
/// }
/// ```
#[async_trait]
pub trait EventTransport: Send + Sync + Clone + 'static {
    /// Publish an event to the transport.
    ///
    /// Used by workers to send task results and lifecycle events.
    ///
    /// # Arguments
    ///
    /// * `event` - The event to publish
    ///
    /// # Errors
    ///
    /// Returns `TransportError::PublishFailed` if the event could not be sent.
    async fn publish(&self, event: Event) -> Result<(), TransportError>;

    /// Subscribe to events from the transport.
    ///
    /// Used by the executor/scheduler to receive task results and lifecycle events.
    ///
    /// # Returns
    ///
    /// A stream of events. The stream will yield `Ok(Event)` for successfully
    /// received events, or `Err(TransportError)` for transport-level errors.
    ///
    /// # Errors
    ///
    /// Returns `TransportError::SubscribeFailed` if subscription setup fails.
    async fn subscribe(&self) -> Result<EventStream, TransportError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_transport_error_display() {
        let err = TransportError::ConnectionFailed("timeout".to_string());
        assert_eq!(format!("{}", err), "connection failed: timeout");

        let err = TransportError::PublishFailed("channel closed".to_string());
        assert_eq!(format!("{}", err), "publish failed: channel closed");

        let err = TransportError::SubscribeFailed("unauthorized".to_string());
        assert_eq!(format!("{}", err), "subscribe failed: unauthorized");

        let err = TransportError::Serialization("invalid json".to_string());
        assert_eq!(format!("{}", err), "serialization error: invalid json");
    }
}
