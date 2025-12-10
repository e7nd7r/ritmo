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
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::{Dispatcher, Trigger, TriggerContext, TriggerError};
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
//! // In your HTTP handler:
//! async fn create_account(
//!     dispatcher: Dispatcher,
//!     req: CreateAccountRequest,
//! ) -> Result<ExecutionId, DispatchError> {
//!     dispatcher.dispatch::<CreateAccountTrigger>(req).await
//! }
//! ```

use std::sync::Arc;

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

    /// Name of the trigger (from `Trigger::name()`).
    pub trigger_name: &'static str,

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

    /// The scheduler channel is closed.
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
}

/// Dispatcher for sending trigger events to the scheduler.
///
/// The dispatcher is the application-facing component that bridges external
/// sources (HTTP handlers, Kafka consumers, cron jobs) to the scheduler's
/// trigger channel.
///
/// # Thread Safety
///
/// `Dispatcher` is `Clone + Send + Sync`, making it safe to share across
/// threads and async tasks. Cloning is cheap (just an `Arc` clone).
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{Dispatcher, Trigger};
///
/// async fn handle_request(dispatcher: Dispatcher, input: MyInput) {
///     match dispatcher.dispatch::<MyTrigger>(input).await {
///         Ok(execution_id) => println!("Started execution: {}", execution_id),
///         Err(e) => eprintln!("Failed to dispatch: {}", e),
///     }
/// }
/// ```
#[derive(Clone)]
pub struct Dispatcher {
    inner: Arc<DispatcherInner>,
}

struct DispatcherInner {
    /// Channel to send trigger events to the scheduler.
    trigger_tx: mpsc::Sender<TriggerEvent>,
}

impl Dispatcher {
    /// Create a new dispatcher with the given channel sender.
    ///
    /// The receiver end should be held by the scheduler.
    pub fn new(trigger_tx: mpsc::Sender<TriggerEvent>) -> Self {
        Self {
            inner: Arc::new(DispatcherInner { trigger_tx }),
        }
    }

    /// Create a dispatcher and its corresponding receiver channel.
    ///
    /// Returns a tuple of `(Dispatcher, Receiver)`. The receiver should be
    /// passed to the scheduler.
    ///
    /// # Arguments
    ///
    /// * `buffer_size` - Size of the channel buffer. Use a larger buffer for
    ///   high-throughput scenarios.
    pub fn channel(buffer_size: usize) -> (Self, mpsc::Receiver<TriggerEvent>) {
        let (tx, rx) = mpsc::channel(buffer_size);
        (Self::new(tx), rx)
    }

    /// Dispatch a trigger with the given input.
    ///
    /// This method:
    /// 1. Serializes the input to JSON
    /// 2. Generates an execution ID
    /// 3. Sends the trigger event to the scheduler
    /// 4. Waits for the scheduler to acknowledge receipt
    ///
    /// # Type Parameters
    ///
    /// * `T` - The trigger type implementing [`Trigger`]
    ///
    /// # Arguments
    ///
    /// * `input` - The trigger input (must match `T::Input`)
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
    pub async fn dispatch<T: Trigger>(&self, input: T::Input) -> Result<ExecutionId, DispatchError>
    where
        T::Input: Serialize,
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
            trigger_name: T::name(),
            input: input_json,
            response_tx,
        };

        // Send to scheduler
        self.inner
            .trigger_tx
            .send(event)
            .await
            .map_err(|_| DispatchError::ChannelClosed)?;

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
    /// # Returns
    ///
    /// Returns a tuple of `(ExecutionId, oneshot::Receiver)`. The receiver
    /// can be used to wait for the scheduler's response later.
    pub async fn dispatch_async<T: Trigger>(
        &self,
        input: T::Input,
    ) -> Result<(ExecutionId, oneshot::Receiver<Result<(), String>>), DispatchError>
    where
        T::Input: Serialize,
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
            trigger_name: T::name(),
            input: input_json,
            response_tx,
        };

        // Send to scheduler
        self.inner
            .trigger_tx
            .send(event)
            .await
            .map_err(|_| DispatchError::ChannelClosed)?;

        Ok((execution_id, response_rx))
    }
}

// Ensure Dispatcher is Send + Sync
static_assertions::assert_impl_all!(Dispatcher: Send, Sync, Clone);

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

    #[async_trait::async_trait]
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
    async fn test_dispatcher_dispatch_success() {
        let (dispatcher, mut rx) = Dispatcher::channel(10);

        // Spawn a task to handle the event
        let handle = tokio::spawn(async move {
            let event = rx.recv().await.expect("should receive event");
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
        let result = dispatcher.dispatch::<TestTrigger>(input).await;

        assert!(result.is_ok());
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_dispatcher_dispatch_rejected() {
        let (dispatcher, mut rx) = Dispatcher::channel(10);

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
        let result = dispatcher.dispatch::<TestTrigger>(input).await;

        assert!(matches!(result, Err(DispatchError::Rejected { .. })));
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_dispatcher_channel_closed() {
        let (dispatcher, rx) = Dispatcher::channel(10);

        // Drop the receiver
        drop(rx);

        let input = TestInput {
            name: "test".to_string(),
        };
        let result = dispatcher.dispatch::<TestTrigger>(input).await;

        assert!(matches!(result, Err(DispatchError::ChannelClosed)));
    }

    #[tokio::test]
    async fn test_dispatcher_dispatch_async() {
        let (dispatcher, mut rx) = Dispatcher::channel(10);

        // Dispatch without waiting
        let input = TestInput {
            name: "async_test".to_string(),
        };
        let (execution_id, response_rx) = dispatcher
            .dispatch_async::<TestTrigger>(input)
            .await
            .expect("should dispatch");

        // Handle the event
        let event = rx.recv().await.expect("should receive event");
        assert_eq!(event.execution_id, execution_id);
        event.response_tx.send(Ok(())).ok();

        // Now wait for response
        let result = response_rx.await;
        assert!(matches!(result, Ok(Ok(()))));
    }

    #[tokio::test]
    async fn test_dispatcher_clone() {
        let (dispatcher, _rx) = Dispatcher::channel(10);
        let dispatcher2 = dispatcher.clone();

        // Both should work (though channel is closed due to dropped rx)
        assert!(Arc::ptr_eq(&dispatcher.inner, &dispatcher2.inner));
    }

    #[test]
    fn test_dispatch_error_display() {
        let err = DispatchError::ChannelClosed;
        assert_eq!(format!("{}", err), "scheduler channel closed");

        let err = DispatchError::rejected("no DAG found");
        assert_eq!(format!("{}", err), "trigger rejected: no DAG found");
    }

    #[test]
    fn test_trigger_event_fields() {
        let (tx, _rx) = oneshot::channel();
        let event = TriggerEvent {
            execution_id: ExecutionId::new(),
            trigger_name: "test",
            input: serde_json::json!({"key": "value"}),
            response_tx: tx,
        };

        assert_eq!(event.trigger_name, "test");
        assert_eq!(event.input["key"], "value");
    }
}
