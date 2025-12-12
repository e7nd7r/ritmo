//! Dispatcher for bridging external sources to the scheduler.
//!
//! The dispatcher is the application-facing component that sends trigger events
//! to the scheduler. It's the bridge between external sources (HTTP, Kafka, cron)
//! and the orchestrator's trigger system.
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────┐
//! │                     APPLICATION                          │
//! │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐   │
//! │  │ HTTP Handler │  │ Kafka Consumer│  │ Cron Job    │   │
//! │  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘   │
//! │         └────────────────┬┴─────────────────┘           │
//! │                          ▼                              │
//! │                   ┌──────────────┐                      │
//! │                   │  Dispatcher  │                      │
//! │                   └──────┬───────┘                      │
//! └──────────────────────────┼──────────────────────────────┘
//!                            │ TriggerEvent
//!                            ▼
//! ┌──────────────────────────────────────────────────────────┐
//! │                       SCHEDULER                           │
//! │                   ┌──────────────┐                        │
//! │                   │ Trigger Chan │                        │
//! │                   └──────────────┘                        │
//! └──────────────────────────────────────────────────────────┘
//! ```
//!
//! # Transport Abstraction
//!
//! The dispatcher is generic over [`DispatchTransport`], allowing different
//! transport mechanisms:
//!
//! - [`ChannelDispatch`]: In-process communication via tokio channels
//! - Future: `GrpcDispatch`, `RedisDispatch` for cross-process communication
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::{
//!     Dispatcher, ChannelDispatch, Trigger, TriggerContext, TriggerError
//! };
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Deserialize)]
//! struct CreateAccountRequest {
//!     name: String,
//! }
//!
//! #[derive(Serialize)]
//! struct CreateAccountOutput {
//!     account_id: uuid::Uuid,
//!     name: String,
//! }
//!
//! struct CreateAccountTrigger;
//!
//! #[async_trait::async_trait]
//! impl Trigger for CreateAccountTrigger {
//!     type Input = CreateAccountRequest;
//!     type Output = CreateAccountOutput;
//!
//!     async fn execute(
//!         input: Self::Input,
//!         _ctx: TriggerContext,
//!     ) -> Result<Self::Output, TriggerError> {
//!         Ok(CreateAccountOutput {
//!             account_id: uuid::Uuid::now_v7(),
//!             name: input.name,
//!         })
//!     }
//! }
//!
//! // Create dispatcher with channel transport (in-process)
//! let (transport, rx) = ChannelDispatch::channel(100);
//! let dispatcher = Dispatcher::new(transport);
//!
//! // In your HTTP handler:
//! async fn create_account(
//!     dispatcher: Dispatcher<ChannelDispatch>,
//!     req: CreateAccountRequest,
//! ) -> Result<ExecutionId, DispatchError> {
//!     dispatcher.dispatch::<CreateAccountTrigger>("my_dag", req).await
//! }
//! ```

use async_trait::async_trait;
use serde::Serialize;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use crate::trigger::Trigger;

/// Unique identifier for a DAG execution.
///
/// Generated when a trigger is dispatched and used to track the execution
/// throughout its lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub struct ExecutionId(pub Uuid);

impl ExecutionId {
    /// Create a new execution ID.
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// Create an execution ID from an existing UUID.
    pub fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Get the underlying UUID.
    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl Default for ExecutionId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for ExecutionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<Uuid> for ExecutionId {
    fn from(uuid: Uuid) -> Self {
        Self(uuid)
    }
}

/// Event sent from the dispatcher to the scheduler.
///
/// Contains all information needed to start a DAG execution from a trigger.
#[derive(Debug)]
pub struct TriggerEvent {
    /// Unique identifier for this execution.
    pub execution_id: ExecutionId,

    /// Name of the DAG to execute.
    pub dag_name: String,

    /// Name of the trigger type.
    pub trigger_name: String,

    /// Serialized trigger input as JSON.
    pub input: serde_json::Value,

    /// Channel to send the dispatch result back to the caller.
    ///
    /// The scheduler sends `Ok(())` when the trigger is accepted,
    /// or `Err(reason)` if it's rejected (e.g., no matching DAG).
    pub response_tx: oneshot::Sender<Result<(), String>>,
}

/// Error returned when dispatching a trigger fails.
#[derive(Debug, Error)]
pub enum DispatchError {
    /// Failed to serialize trigger input.
    #[error("failed to serialize trigger input: {0}")]
    Serialization(#[from] serde_json::Error),

    /// The transport failed to send the event.
    #[error("transport error: {0}")]
    Transport(String),

    /// The scheduler channel is closed (for channel-based transports).
    #[error("scheduler channel closed")]
    ChannelClosed,

    /// The scheduler rejected the trigger.
    #[error("trigger rejected: {reason}")]
    Rejected {
        /// Reason for rejection.
        reason: String,
    },

    /// Timed out waiting for scheduler response.
    #[error("timed out waiting for scheduler response")]
    Timeout,
}

impl DispatchError {
    /// Create a rejection error with the given reason.
    pub fn rejected(reason: impl Into<String>) -> Self {
        Self::Rejected {
            reason: reason.into(),
        }
    }

    /// Create a transport error with the given message.
    pub fn transport(message: impl Into<String>) -> Self {
        Self::Transport(message.into())
    }
}

// ============================================================================
// TriggerReceiver Trait
// ============================================================================

/// Trait for receiving trigger events on the scheduler side.
///
/// This is the counterpart to [`DispatchTransport`]. While the dispatcher
/// uses `DispatchTransport` to send trigger events, the scheduler uses
/// `TriggerReceiver` to receive them.
///
/// # Implementations
///
/// - [`ChannelTriggerReceiver`]: In-process communication via tokio channels
/// - [`NoTriggerReceiver`]: No-op receiver for schedulers that don't need triggers
/// - Future: `GrpcTriggerReceiver`, `RedisTriggerReceiver` for cross-process
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{TriggerReceiver, ChannelDispatch};
///
/// // Create channel pair
/// let (transport, receiver) = ChannelDispatch::channel(100);
///
/// // Use receiver in scheduler
/// let scheduler = Scheduler::with_backend(backend)
///     .with_trigger_receiver(receiver);
/// ```
#[async_trait]
pub trait TriggerReceiver: Send + 'static {
    /// Receive the next trigger event.
    ///
    /// Returns `Some(event)` when an event is available, or `None` when
    /// the sender side has been dropped (channel closed).
    async fn recv(&mut self) -> Option<TriggerEvent>;
}

// ============================================================================
// NoTriggerReceiver (Default No-Op Receiver)
// ============================================================================

/// A no-op trigger receiver that never receives any events.
///
/// This is the default type parameter for [`Scheduler`] when no trigger
/// receiver is configured. It allows creating a scheduler that doesn't
/// listen to dispatch events.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{Scheduler, storage::InMemoryBackend};
///
/// // Scheduler without trigger receiver (default)
/// let scheduler = Scheduler::with_backend(InMemoryBackend::new());
/// // Type is Scheduler<InMemoryBackend, NoTriggerReceiver>
/// ```
#[derive(Debug, Default)]
pub struct NoTriggerReceiver;

#[async_trait]
impl TriggerReceiver for NoTriggerReceiver {
    async fn recv(&mut self) -> Option<TriggerEvent> {
        // Never receives anything - returns None immediately to signal "closed"
        None
    }
}

// ============================================================================
// DispatchTransport Trait
// ============================================================================

/// Transport trait for sending trigger events to the scheduler.
///
/// This trait abstracts the communication mechanism between the dispatcher
/// and the scheduler, allowing for different transport implementations:
///
/// - In-process: [`ChannelDispatch`] using tokio channels
/// - Cross-process: gRPC, Redis, etc. (future implementations)
///
/// # Implementing a Custom Transport
///
/// ```ignore
/// use pergamini_orchestrator::{DispatchTransport, TriggerEvent, DispatchError};
///
/// #[derive(Clone)]
/// struct MyTransport { /* ... */ }
///
/// #[async_trait::async_trait]
/// impl DispatchTransport for MyTransport {
///     async fn send(&self, event: TriggerEvent) -> Result<(), DispatchError> {
///         // Send the event to the scheduler
///         // For cross-process, you'd serialize and send over the network
///         Ok(())
///     }
/// }
/// ```
#[async_trait]
pub trait DispatchTransport: Clone + Send + Sync + 'static {
    /// Send a trigger event to the scheduler.
    ///
    /// The event contains a `response_tx` channel for the scheduler to send
    /// back an acknowledgment. For cross-process transports, this may need
    /// to be handled differently (e.g., separate response channel, polling).
    async fn send(&self, event: TriggerEvent) -> Result<(), DispatchError>;
}

// ============================================================================
// ChannelDispatch (In-Process Transport)
// ============================================================================

/// In-process dispatch transport using tokio channels.
///
/// This is the default transport for single-binary deployments where the
/// API and scheduler run in the same process.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{Dispatcher, ChannelDispatch};
///
/// // Create the channel pair
/// let (transport, receiver) = ChannelDispatch::channel(100);
///
/// // Create the dispatcher
/// let dispatcher = Dispatcher::new(transport);
///
/// // Pass the receiver to the scheduler
/// // scheduler.set_trigger_receiver(receiver);
/// ```
#[derive(Clone)]
pub struct ChannelDispatch {
    tx: mpsc::Sender<TriggerEvent>,
}

impl ChannelDispatch {
    /// Create a new channel dispatch with the given sender.
    pub fn new(tx: mpsc::Sender<TriggerEvent>) -> Self {
        Self { tx }
    }

    /// Create a channel dispatch and its corresponding receiver.
    ///
    /// Returns a tuple of `(ChannelDispatch, ChannelTriggerReceiver)`.
    /// The receiver should be passed to the scheduler.
    ///
    /// # Arguments
    ///
    /// * `buffer_size` - Size of the channel buffer. Use a larger buffer for
    ///   high-throughput scenarios.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let (transport, receiver) = ChannelDispatch::channel(100);
    /// let dispatcher = Dispatcher::new(transport);
    /// let scheduler = Scheduler::with_backend(backend)
    ///     .with_trigger_receiver(receiver);
    /// ```
    pub fn channel(buffer_size: usize) -> (Self, ChannelTriggerReceiver) {
        let (tx, rx) = mpsc::channel(buffer_size);
        (Self::new(tx), ChannelTriggerReceiver::new(rx))
    }
}

// ============================================================================
// ChannelTriggerReceiver (In-Process Receiver)
// ============================================================================

/// In-process trigger receiver using tokio channels.
///
/// This is the receiving counterpart to [`ChannelDispatch`]. Use
/// [`ChannelDispatch::channel()`] to create a matching pair.
#[derive(Debug)]
pub struct ChannelTriggerReceiver {
    rx: mpsc::Receiver<TriggerEvent>,
}

impl ChannelTriggerReceiver {
    /// Create a new channel trigger receiver with the given receiver.
    pub fn new(rx: mpsc::Receiver<TriggerEvent>) -> Self {
        Self { rx }
    }
}

#[async_trait]
impl TriggerReceiver for ChannelTriggerReceiver {
    async fn recv(&mut self) -> Option<TriggerEvent> {
        self.rx.recv().await
    }
}

#[async_trait]
impl DispatchTransport for ChannelDispatch {
    async fn send(&self, event: TriggerEvent) -> Result<(), DispatchError> {
        self.tx
            .send(event)
            .await
            .map_err(|_| DispatchError::ChannelClosed)
    }
}

// ============================================================================
// Dispatcher
// ============================================================================

/// Dispatcher for sending trigger events to the scheduler.
///
/// The dispatcher is the application-facing component that bridges external
/// sources (HTTP handlers, Kafka consumers, cron jobs) to the scheduler's
/// trigger channel.
///
/// # Type Parameters
///
/// * `T` - The transport implementation (e.g., [`ChannelDispatch`])
///
/// # Thread Safety
///
/// `Dispatcher` is `Clone + Send + Sync`, making it safe to share across
/// threads and async tasks. Cloning is cheap since transports are designed
/// to be cheaply cloneable (e.g., `ChannelDispatch` wraps an `mpsc::Sender`).
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{Dispatcher, ChannelDispatch, Trigger};
///
/// async fn handle_request<T: DispatchTransport>(
///     dispatcher: Dispatcher<T>,
///     input: MyInput,
/// ) {
///     match dispatcher.dispatch::<MyTrigger>(input).await {
///         Ok(execution_id) => println!("Started execution: {}", execution_id),
///         Err(e) => eprintln!("Failed to dispatch: {}", e),
///     }
/// }
/// ```
#[derive(Clone)]
pub struct Dispatcher<T: DispatchTransport> {
    transport: T,
}

impl<T: DispatchTransport> Dispatcher<T> {
    /// Create a new dispatcher with the given transport.
    pub fn new(transport: T) -> Self {
        Self { transport }
    }

    /// Dispatch a trigger with the given input.
    ///
    /// This method:
    /// 1. Serializes the input to JSON
    /// 2. Generates an execution ID
    /// 3. Sends the trigger event via the transport
    /// 4. Waits for the scheduler to acknowledge receipt
    ///
    /// # Type Parameters
    ///
    /// * `Tr` - The trigger type implementing [`Trigger`]
    ///
    /// # Arguments
    ///
    /// * `dag_name` - Name of the DAG to execute (accepts `&str`, `String`, or enums with `Display`)
    /// * `input` - The trigger input (must match `Tr::Input`)
    ///
    /// # Returns
    ///
    /// Returns the `ExecutionId` on success, which can be used to track
    /// the execution's progress.
    ///
    /// # Errors
    ///
    /// - [`DispatchError::Serialization`] - Failed to serialize input
    /// - [`DispatchError::ChannelClosed`] - Scheduler is not running
    /// - [`DispatchError::Rejected`] - Scheduler rejected the trigger
    pub async fn dispatch<Tr: Trigger>(
        &self,
        dag_name: impl ToString,
        input: Tr::Input,
    ) -> Result<ExecutionId, DispatchError>
    where
        Tr::Input: Serialize,
    {
        // Serialize the input
        let input_json = serde_json::to_value(&input)?;

        // Generate execution ID
        let execution_id = ExecutionId::new();

        // Create response channel
        let (response_tx, response_rx) = oneshot::channel();

        // Create the event
        let event = TriggerEvent {
            execution_id,
            dag_name: dag_name.to_string(),
            trigger_name: Tr::name().to_string(),
            input: input_json,
            response_tx,
        };

        // Send via transport
        self.transport.send(event).await?;

        // Wait for acknowledgment
        match response_rx.await {
            Ok(Ok(())) => Ok(execution_id),
            Ok(Err(reason)) => Err(DispatchError::rejected(reason)),
            Err(_) => Err(DispatchError::ChannelClosed),
        }
    }

    /// Dispatch a trigger without waiting for acknowledgment.
    ///
    /// This is a fire-and-forget version of [`dispatch`](Self::dispatch).
    /// Use this when you don't need to wait for the scheduler to acknowledge
    /// the trigger, or when you want to handle the response asynchronously.
    ///
    /// # Arguments
    ///
    /// * `dag_name` - Name of the DAG to execute (accepts `&str`, `String`, or enums with `Display`)
    /// * `input` - The trigger input (must match `Tr::Input`)
    ///
    /// # Returns
    ///
    /// Returns a tuple of `(ExecutionId, oneshot::Receiver)`. The receiver
    /// can be used to wait for the scheduler's response later.
    pub async fn dispatch_async<Tr: Trigger>(
        &self,
        dag_name: impl ToString,
        input: Tr::Input,
    ) -> Result<(ExecutionId, oneshot::Receiver<Result<(), String>>), DispatchError>
    where
        Tr::Input: Serialize,
    {
        // Serialize the input
        let input_json = serde_json::to_value(&input)?;

        // Generate execution ID
        let execution_id = ExecutionId::new();

        // Create response channel
        let (response_tx, response_rx) = oneshot::channel();

        // Create the event
        let event = TriggerEvent {
            execution_id,
            dag_name: dag_name.to_string(),
            trigger_name: Tr::name().to_string(),
            input: input_json,
            response_tx,
        };

        // Send via transport
        self.transport.send(event).await?;

        Ok((execution_id, response_rx))
    }
}

// Ensure types are Send + Sync
static_assertions::assert_impl_all!(Dispatcher<ChannelDispatch>: Send, Sync, Clone);
static_assertions::assert_impl_all!(ChannelDispatch: Send, Sync, Clone);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trigger::{TriggerContext, TriggerError};
    use serde::Deserialize;

    #[derive(Debug, Deserialize, Serialize)]
    struct TestInput {
        name: String,
    }

    #[derive(Debug, Serialize)]
    struct TestOutput {
        id: Uuid,
        name: String,
    }

    struct TestTrigger;

    #[async_trait]
    impl Trigger for TestTrigger {
        type Input = TestInput;
        type Output = TestOutput;

        async fn execute(
            input: Self::Input,
            ctx: TriggerContext,
        ) -> Result<Self::Output, TriggerError> {
            Ok(TestOutput {
                id: ctx.execution_id,
                name: input.name,
            })
        }

        fn name() -> &'static str {
            "test_trigger"
        }
    }

    #[test]
    fn test_execution_id_new() {
        let id1 = ExecutionId::new();
        let id2 = ExecutionId::new();
        assert_ne!(id1, id2);
    }

    #[test]
    fn test_execution_id_display() {
        let uuid = Uuid::nil();
        let id = ExecutionId::from_uuid(uuid);
        assert_eq!(format!("{}", id), "00000000-0000-0000-0000-000000000000");
    }

    #[test]
    fn test_execution_id_from_uuid() {
        let uuid = Uuid::now_v7();
        let id = ExecutionId::from(uuid);
        assert_eq!(id.as_uuid(), uuid);
    }

    #[tokio::test]
    async fn test_channel_dispatch_send() {
        let (transport, mut rx) = ChannelDispatch::channel(10);

        let execution_id = ExecutionId::new();
        let (response_tx, _response_rx) = oneshot::channel();

        let event = TriggerEvent {
            execution_id,
            dag_name: "test_dag".to_string(),
            trigger_name: "test".to_string(),
            input: serde_json::json!({"key": "value"}),
            response_tx,
        };

        // Send should succeed
        let result = transport.send(event).await;
        assert!(result.is_ok());

        // Should receive the event
        let received = rx.recv().await;
        assert!(received.is_some());
        let event = received.unwrap();
        assert_eq!(event.dag_name, "test_dag");
        assert_eq!(event.trigger_name, "test");
    }

    #[tokio::test]
    async fn test_channel_dispatch_closed() {
        let (transport, rx) = ChannelDispatch::channel(10);
        drop(rx); // Close the channel

        let (response_tx, _response_rx) = oneshot::channel();
        let event = TriggerEvent {
            execution_id: ExecutionId::new(),
            dag_name: "test_dag".to_string(),
            trigger_name: "test".to_string(),
            input: serde_json::json!({}),
            response_tx,
        };

        let result = transport.send(event).await;
        assert!(matches!(result, Err(DispatchError::ChannelClosed)));
    }

    #[tokio::test]
    async fn test_dispatcher_dispatch_success() {
        let (transport, mut rx) = ChannelDispatch::channel(10);
        let dispatcher = Dispatcher::new(transport);

        // Spawn a task to handle the event
        let handle = tokio::spawn(async move {
            let event = rx.recv().await.expect("should receive event");
            assert_eq!(event.dag_name, "my_dag");
            assert_eq!(event.trigger_name, "test_trigger");

            // Parse the input
            let input: TestInput = serde_json::from_value(event.input).expect("should deserialize");
            assert_eq!(input.name, "test");

            // Send success response
            event.response_tx.send(Ok(())).ok();
        });

        // Dispatch the trigger
        let input = TestInput {
            name: "test".to_string(),
        };
        let result = dispatcher.dispatch::<TestTrigger>("my_dag", input).await;

        assert!(result.is_ok());
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_dispatcher_dispatch_rejected() {
        let (transport, mut rx) = ChannelDispatch::channel(10);
        let dispatcher = Dispatcher::new(transport);

        // Spawn a task to reject the event
        let handle = tokio::spawn(async move {
            let event = rx.recv().await.expect("should receive event");
            event
                .response_tx
                .send(Err("no matching DAG".to_string()))
                .ok();
        });

        let input = TestInput {
            name: "test".to_string(),
        };
        let result = dispatcher.dispatch::<TestTrigger>("my_dag", input).await;

        assert!(matches!(result, Err(DispatchError::Rejected { .. })));
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_dispatcher_channel_closed() {
        let (transport, rx) = ChannelDispatch::channel(10);
        let dispatcher = Dispatcher::new(transport);

        // Drop the receiver
        drop(rx);

        let input = TestInput {
            name: "test".to_string(),
        };
        let result = dispatcher.dispatch::<TestTrigger>("my_dag", input).await;

        assert!(matches!(result, Err(DispatchError::ChannelClosed)));
    }

    #[tokio::test]
    async fn test_dispatcher_dispatch_async() {
        let (transport, mut rx) = ChannelDispatch::channel(10);
        let dispatcher = Dispatcher::new(transport);

        // Dispatch without waiting
        let input = TestInput {
            name: "async_test".to_string(),
        };
        let (execution_id, response_rx) = dispatcher
            .dispatch_async::<TestTrigger>("my_dag", input)
            .await
            .expect("should dispatch");

        // Handle the event
        let event = rx.recv().await.expect("should receive event");
        assert_eq!(event.execution_id, execution_id);
        assert_eq!(event.dag_name, "my_dag");
        event.response_tx.send(Ok(())).ok();

        // Now wait for response
        let result = response_rx.await;
        assert!(matches!(result, Ok(Ok(()))));
    }

    #[tokio::test]
    async fn test_dispatcher_clone() {
        let (transport, mut rx) = ChannelDispatch::channel(10);
        let dispatcher = Dispatcher::new(transport);
        let dispatcher2 = dispatcher.clone();

        // Both clones should be able to send to the same channel
        // Spawn handler for first dispatch
        let handle = tokio::spawn(async move {
            let event = rx.recv().await.expect("should receive event");
            event.response_tx.send(Ok(())).ok();
        });

        let input = TestInput {
            name: "clone_test".to_string(),
        };
        let result = dispatcher2.dispatch::<TestTrigger>("test_dag", input).await;
        assert!(result.is_ok());
        handle.await.unwrap();
    }

    #[test]
    fn test_dispatch_error_display() {
        let err = DispatchError::ChannelClosed;
        assert_eq!(format!("{}", err), "scheduler channel closed");

        let err = DispatchError::rejected("no DAG found");
        assert_eq!(format!("{}", err), "trigger rejected: no DAG found");

        let err = DispatchError::transport("connection failed");
        assert_eq!(format!("{}", err), "transport error: connection failed");
    }

    #[test]
    fn test_trigger_event_fields() {
        let (tx, _rx) = oneshot::channel();
        let event = TriggerEvent {
            execution_id: ExecutionId::new(),
            dag_name: "test_dag".to_string(),
            trigger_name: "test".to_string(),
            input: serde_json::json!({"key": "value"}),
            response_tx: tx,
        };

        assert_eq!(event.dag_name, "test_dag");
        assert_eq!(event.trigger_name, "test");
        assert_eq!(event.input["key"], "value");
    }

    // Test custom transport implementation
    #[derive(Clone)]
    struct MockTransport {
        should_fail: bool,
    }

    #[async_trait]
    impl DispatchTransport for MockTransport {
        async fn send(&self, event: TriggerEvent) -> Result<(), DispatchError> {
            if self.should_fail {
                Err(DispatchError::transport("mock failure"))
            } else {
                // Simulate successful send with immediate ack
                event.response_tx.send(Ok(())).ok();
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn test_custom_transport_success() {
        let transport = MockTransport { should_fail: false };
        let dispatcher = Dispatcher::new(transport);

        let input = TestInput {
            name: "test".to_string(),
        };
        let result = dispatcher.dispatch::<TestTrigger>("my_dag", input).await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_custom_transport_failure() {
        let transport = MockTransport { should_fail: true };
        let dispatcher = Dispatcher::new(transport);

        let input = TestInput {
            name: "test".to_string(),
        };
        let result = dispatcher.dispatch::<TestTrigger>("my_dag", input).await;

        assert!(matches!(result, Err(DispatchError::Transport(_))));
    }

    #[tokio::test]
    async fn test_dispatch_with_enum_dag_name() {
        // Test that enums with Display work as dag_name
        #[derive(Debug, Clone, Copy)]
        enum DagName {
            Provision,
        }

        impl std::fmt::Display for DagName {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match self {
                    DagName::Provision => write!(f, "provision"),
                }
            }
        }

        let (transport, mut rx) = ChannelDispatch::channel(10);
        let dispatcher = Dispatcher::new(transport);

        // Spawn a task to handle the event
        let handle = tokio::spawn(async move {
            let event = rx.recv().await.expect("should receive event");
            assert_eq!(event.dag_name, "provision");
            event.response_tx.send(Ok(())).ok();
        });

        let input = TestInput {
            name: "test".to_string(),
        };
        // Use enum variant as dag_name
        let result = dispatcher
            .dispatch::<TestTrigger>(DagName::Provision, input)
            .await;

        assert!(result.is_ok());
        handle.await.unwrap();
    }
}
