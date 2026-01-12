//! Event types for orchestrator communication.
//!
//! The orchestrator emits events with opaque JSON payloads. It doesn't know
//! or care what's in the payload - that's the control plane's responsibility
//! to interpret.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use uuid::Uuid;

/// Default timeout for waiting for acknowledgment.
const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(30);

/// Error returned when acknowledgment fails.
#[derive(Debug, Clone, Error, Serialize, Deserialize)]
pub enum AckError {
    /// The channel was closed before the event could be sent.
    #[error("channel closed")]
    ChannelClosed,

    /// The handler dropped without sending acknowledgment.
    #[error("handler dropped")]
    HandlerDropped,

    /// The handler returned an error.
    #[error("handler failed: {0}")]
    HandlerFailed(String),

    /// Timeout waiting for acknowledgment.
    #[error("timeout waiting for acknowledgment")]
    Timeout,

    /// Storage/persistence error.
    #[error("storage error: {0}")]
    StorageError(String),
}

/// Events emitted by the orchestrator.
///
/// Every variant includes:
/// - `execution_id` - Unique identifier for this DAG execution instance (UUIDv7)
/// - `dag_name` - Name of the DAG being executed
/// - `payload` - Opaque JSON data for the control plane
/// - `timestamp` - When the event was emitted
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    /// DAG execution started.
    DagStarted {
        execution_id: Uuid,
        dag_name: String,
        dag_version: String,
        task_count: usize,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// DAG completed successfully.
    DagCompleted {
        execution_id: Uuid,
        dag_name: String,
        dag_version: String,
        tasks_completed: usize,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// DAG failed (one or more tasks exhausted retries).
    DagFailed {
        execution_id: Uuid,
        dag_name: String,
        dag_version: String,
        tasks_completed: usize,
        failed_tasks: Vec<String>,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// DAG execution was cancelled.
    ///
    /// Emitted when a user cancels a running DAG execution. Contains counts
    /// of tasks that completed before cancellation and tasks that were cancelled.
    DagCancelled {
        execution_id: Uuid,
        dag_name: String,
        dag_version: String,
        /// Number of tasks that completed before cancellation.
        tasks_completed: usize,
        /// Number of tasks that were cancelled.
        tasks_cancelled: usize,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Task started execution.
    TaskStarted {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        /// Unique identifier for this specific attempt.
        attempt_id: Uuid,
        /// Unique identifier for this request (for ack correlation).
        request_id: Uuid,
        attempt: u32,
        max_attempts: u32,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Task completed successfully.
    TaskCompleted {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        /// Unique identifier for this specific attempt.
        attempt_id: Uuid,
        /// Unique identifier for this request (for ack correlation).
        request_id: Uuid,
        attempt: u32,
        result: serde_json::Value,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Task failed.
    ///
    /// The Scheduler decides whether to retry based on attempt count.
    /// Worker just reports the failure - it does not retry.
    TaskFailed {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        /// Unique identifier for this specific attempt.
        attempt_id: Uuid,
        /// Unique identifier for this request (for ack correlation).
        request_id: Uuid,
        error: String,
        attempt: u32,
        max_attempts: u32,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Task timed out during execution.
    ///
    /// Sent by the Worker when the task exceeds its configured timeout duration.
    /// Timed out tasks are NOT retried - timeout is a terminal failure.
    TaskTimedOut {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        /// Unique identifier for this specific attempt.
        attempt_id: Uuid,
        /// Unique identifier for this request (for ack correlation).
        request_id: Uuid,
        /// The timeout duration in seconds.
        timeout_secs: u64,
        attempt: u32,
        max_attempts: u32,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Task retrying after failure.
    TaskRetrying {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        /// Unique identifier for the attempt being retried.
        attempt_id: Uuid,
        attempt: u32,
        max_attempts: u32,
        delay_ms: u64,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Task emitted a message (control plane decides how to handle).
    TaskMessage {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        /// Unique identifier for the attempt emitting the message.
        attempt_id: Uuid,
        message_type: String,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Task assignment from Executor to Worker.
    ///
    /// Sent by the Executor (via ServerTransport) to assign a task to a Worker.
    /// The Worker processes this by looking up and executing the task.
    TaskAssignment {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        /// Unique identifier for this specific attempt.
        attempt_id: Uuid,
        attempt: u32,
        max_attempts: u32,
        /// Task timeout in seconds.
        timeout_secs: u64,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Event acknowledgment from Scheduler to Worker.
    ///
    /// Sent by the Executor (via ServerTransport) after the Scheduler has
    /// persisted state in a transaction. The Worker uses this to confirm
    /// that its event was processed.
    EventAck {
        /// The request_id of the event being acknowledged.
        request_id: Uuid,
        /// Result of the acknowledgment (Ok or error).
        #[serde(with = "ack_result_serde")]
        result: Result<(), AckError>,
        timestamp: DateTime<Utc>,
    },

    /// Task cancellation signal from Executor to Worker.
    ///
    /// Sent by the Executor (via ServerTransport) when a DAG execution is being
    /// cancelled. The Worker should signal its CancellationToken to trigger
    /// cooperative shutdown of the task.
    TaskCancel {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        /// Reason for cancellation (for logging).
        reason: String,
        timestamp: DateTime<Utc>,
    },
}

/// Custom serde for Result<(), AckError> since Result doesn't derive Serialize/Deserialize.
mod ack_result_serde {
    use super::AckError;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    #[serde(tag = "status", content = "error")]
    enum AckResultRepr {
        #[serde(rename = "ok")]
        Ok,
        #[serde(rename = "error")]
        Err(AckError),
    }

    pub fn serialize<S>(value: &Result<(), AckError>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let repr = match value {
            Ok(()) => AckResultRepr::Ok,
            Err(e) => AckResultRepr::Err(e.clone()),
        };
        repr.serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Result<(), AckError>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let repr = AckResultRepr::deserialize(deserializer)?;
        Ok(match repr {
            AckResultRepr::Ok => Ok(()),
            AckResultRepr::Err(e) => Err(e),
        })
    }
}

impl Event {
    /// Get the execution ID for this event.
    ///
    /// Returns `None` for `EventAck` which doesn't have an execution ID.
    pub fn execution_id(&self) -> Option<Uuid> {
        match self {
            Event::DagStarted { execution_id, .. }
            | Event::DagCompleted { execution_id, .. }
            | Event::DagFailed { execution_id, .. }
            | Event::DagCancelled { execution_id, .. }
            | Event::TaskStarted { execution_id, .. }
            | Event::TaskCompleted { execution_id, .. }
            | Event::TaskFailed { execution_id, .. }
            | Event::TaskTimedOut { execution_id, .. }
            | Event::TaskRetrying { execution_id, .. }
            | Event::TaskMessage { execution_id, .. }
            | Event::TaskAssignment { execution_id, .. }
            | Event::TaskCancel { execution_id, .. } => Some(*execution_id),
            Event::EventAck { .. } => None,
        }
    }

    /// Get the DAG name for this event.
    ///
    /// Returns `None` for `EventAck` which doesn't have a DAG name.
    pub fn dag_name(&self) -> Option<&str> {
        match self {
            Event::DagStarted { dag_name, .. }
            | Event::DagCompleted { dag_name, .. }
            | Event::DagFailed { dag_name, .. }
            | Event::DagCancelled { dag_name, .. }
            | Event::TaskStarted { dag_name, .. }
            | Event::TaskCompleted { dag_name, .. }
            | Event::TaskFailed { dag_name, .. }
            | Event::TaskTimedOut { dag_name, .. }
            | Event::TaskRetrying { dag_name, .. }
            | Event::TaskMessage { dag_name, .. }
            | Event::TaskAssignment { dag_name, .. }
            | Event::TaskCancel { dag_name, .. } => Some(dag_name),
            Event::EventAck { .. } => None,
        }
    }

    /// Get the timestamp for this event.
    pub fn timestamp(&self) -> DateTime<Utc> {
        match self {
            Event::DagStarted { timestamp, .. }
            | Event::DagCompleted { timestamp, .. }
            | Event::DagFailed { timestamp, .. }
            | Event::DagCancelled { timestamp, .. }
            | Event::TaskStarted { timestamp, .. }
            | Event::TaskCompleted { timestamp, .. }
            | Event::TaskFailed { timestamp, .. }
            | Event::TaskTimedOut { timestamp, .. }
            | Event::TaskRetrying { timestamp, .. }
            | Event::TaskMessage { timestamp, .. }
            | Event::TaskAssignment { timestamp, .. }
            | Event::TaskCancel { timestamp, .. }
            | Event::EventAck { timestamp, .. } => *timestamp,
        }
    }

    /// Get the request ID for this event (for ack correlation).
    ///
    /// Returns `Some` for task lifecycle events and `EventAck`, `None` otherwise.
    pub fn request_id(&self) -> Option<Uuid> {
        match self {
            Event::TaskStarted { request_id, .. }
            | Event::TaskCompleted { request_id, .. }
            | Event::TaskFailed { request_id, .. }
            | Event::TaskTimedOut { request_id, .. }
            | Event::EventAck { request_id, .. } => Some(*request_id),
            _ => None,
        }
    }

    /// Check if this event is an acknowledgment.
    pub fn is_ack(&self) -> bool {
        matches!(self, Event::EventAck { .. })
    }
}

/// Event with acknowledgment channel.
///
/// The orchestrator sends events through this wrapper and waits for
/// the control plane to acknowledge receipt before proceeding.
pub struct AcknowledgedEvent {
    /// The event being sent.
    pub event: Event,
    /// Channel to send acknowledgment back.
    pub ack_tx: oneshot::Sender<Result<(), AckError>>,
}

/// Sender for task messages.
///
/// Tasks receive an `EventSender` to emit messages during execution.
/// Each message blocks until acknowledged by the control plane.
#[derive(Clone, Debug)]
pub struct EventSender {
    execution_id: Uuid,
    dag_name: String,
    task_id: Uuid,
    task_name: String,
    attempt_id: Uuid,
    task_payload: serde_json::Value,
    tx: mpsc::Sender<AcknowledgedEvent>,
}

impl EventSender {
    /// Create a new EventSender.
    ///
    /// This is typically called by the executor when spawning a task.
    pub fn new(
        execution_id: Uuid,
        dag_name: impl Into<String>,
        task_id: Uuid,
        task_name: impl Into<String>,
        attempt_id: Uuid,
        task_payload: serde_json::Value,
        tx: mpsc::Sender<AcknowledgedEvent>,
    ) -> Self {
        Self {
            execution_id,
            dag_name: dag_name.into(),
            task_id,
            task_name: task_name.into(),
            attempt_id,
            task_payload,
            tx,
        }
    }

    /// Send a message and wait for acknowledgment.
    ///
    /// # Arguments
    ///
    /// * `message_type` - A string identifying the type of message (e.g., "progress", "checkpoint")
    /// * `payload` - Additional JSON data for this specific message
    ///
    /// # Returns
    ///
    /// Returns `Ok(())` if the message was acknowledged, or an `AckError` if:
    /// - The channel was closed
    /// - The handler dropped without acknowledging
    /// - The handler returned an error
    /// - The acknowledgment timed out (30 seconds)
    ///
    /// # Example
    ///
    /// ```ignore
    /// async fn my_task(ctx: &MyDag, events: EventSender) -> TaskResult {
    ///     events.message("progress", json!({ "percent": 50 })).await?;
    ///     // ... do work ...
    ///     events.message("progress", json!({ "percent": 100 })).await?;
    ///     Ok(json!({}))
    /// }
    /// ```
    pub async fn message(
        &self,
        message_type: impl Into<String>,
        payload: serde_json::Value,
    ) -> Result<(), AckError> {
        let (ack_tx, ack_rx) = oneshot::channel();

        let event = Event::TaskMessage {
            execution_id: self.execution_id,
            dag_name: self.dag_name.clone(),
            task_id: self.task_id,
            task_name: self.task_name.clone(),
            attempt_id: self.attempt_id,
            message_type: message_type.into(),
            payload,
            timestamp: Utc::now(),
        };

        self.tx
            .send(AcknowledgedEvent { event, ack_tx })
            .await
            .map_err(|_| AckError::ChannelClosed)?;

        // Block until control plane acknowledges
        match timeout(DEFAULT_ACK_TIMEOUT, ack_rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(AckError::HandlerDropped),
            Err(_) => Err(AckError::Timeout),
        }
    }

    /// Get the execution ID this sender is associated with.
    pub fn execution_id(&self) -> Uuid {
        self.execution_id
    }

    /// Get the DAG name this sender is associated with.
    pub fn dag_name(&self) -> &str {
        &self.dag_name
    }

    /// Get the task ID this sender is associated with.
    pub fn task_id(&self) -> Uuid {
        self.task_id
    }

    /// Get the task name this sender is associated with.
    pub fn task_name(&self) -> &str {
        &self.task_name
    }

    /// Get the attempt ID this sender is associated with.
    pub fn attempt_id(&self) -> Uuid {
        self.attempt_id
    }

    /// Get the task payload this sender was initialized with.
    pub fn task_payload(&self) -> &serde_json::Value {
        &self.task_payload
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn test_event_sender_message_success() {
        let (tx, mut rx) = mpsc::channel::<AcknowledgedEvent>(10);

        let sender = EventSender::new(
            Uuid::now_v7(),
            "test_dag",
            Uuid::now_v7(),
            "test_task",
            Uuid::now_v7(),
            json!({"tenant_id": "123"}),
            tx,
        );

        // Spawn handler that acknowledges
        let handle = tokio::spawn(async move {
            if let Some(ack_event) = rx.recv().await {
                let _ = ack_event.ack_tx.send(Ok(()));
            }
        });

        let result = sender.message("progress", json!({"percent": 50})).await;
        assert!(result.is_ok());

        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_event_sender_message_handler_error() {
        let (tx, mut rx) = mpsc::channel::<AcknowledgedEvent>(10);

        let sender = EventSender::new(
            Uuid::now_v7(),
            "test_dag",
            Uuid::now_v7(),
            "test_task",
            Uuid::now_v7(),
            json!({"tenant_id": "123"}),
            tx,
        );

        // Spawn handler that returns an error
        let handle = tokio::spawn(async move {
            if let Some(ack_event) = rx.recv().await {
                let _ = ack_event
                    .ack_tx
                    .send(Err(AckError::HandlerFailed("db error".to_string())));
            }
        });

        let result = sender.message("progress", json!({"percent": 50})).await;
        assert!(matches!(result, Err(AckError::HandlerFailed(_))));

        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_event_sender_message_channel_closed() {
        let (tx, rx) = mpsc::channel::<AcknowledgedEvent>(10);

        let sender = EventSender::new(
            Uuid::now_v7(),
            "test_dag",
            Uuid::now_v7(),
            "test_task",
            Uuid::now_v7(),
            json!({"tenant_id": "123"}),
            tx,
        );

        // Drop receiver to close channel
        drop(rx);

        let result = sender.message("progress", json!({"percent": 50})).await;
        assert!(matches!(result, Err(AckError::ChannelClosed)));
    }

    #[tokio::test]
    async fn test_event_sender_message_handler_dropped() {
        let (tx, mut rx) = mpsc::channel::<AcknowledgedEvent>(10);

        let sender = EventSender::new(
            Uuid::now_v7(),
            "test_dag",
            Uuid::now_v7(),
            "test_task",
            Uuid::now_v7(),
            json!({"tenant_id": "123"}),
            tx,
        );

        // Spawn handler that drops without acknowledging
        let handle = tokio::spawn(async move {
            if let Some(ack_event) = rx.recv().await {
                // Drop ack_tx without sending
                drop(ack_event.ack_tx);
            }
        });

        let result = sender.message("progress", json!({"percent": 50})).await;
        assert!(matches!(result, Err(AckError::HandlerDropped)));

        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_event_sender_accessors() {
        let (tx, _rx) = mpsc::channel::<AcknowledgedEvent>(10);
        let execution_id = Uuid::now_v7();
        let task_id = Uuid::now_v7();
        let attempt_id = Uuid::now_v7();

        let sender = EventSender::new(
            execution_id,
            "my_dag",
            task_id,
            "my_task",
            attempt_id,
            json!({"key": "value"}),
            tx,
        );

        assert_eq!(sender.execution_id(), execution_id);
        assert_eq!(sender.dag_name(), "my_dag");
        assert_eq!(sender.task_id(), task_id);
        assert_eq!(sender.task_name(), "my_task");
        assert_eq!(sender.attempt_id(), attempt_id);
        assert_eq!(sender.task_payload(), &json!({"key": "value"}));
    }

    #[test]
    fn test_event_execution_id() {
        let execution_id = Uuid::now_v7();
        let task_id = Uuid::now_v7();
        let attempt_id = Uuid::now_v7();
        let event = Event::TaskMessage {
            execution_id,
            dag_name: "test_dag".to_string(),
            task_id,
            task_name: "test".to_string(),
            attempt_id,
            message_type: "progress".to_string(),
            payload: json!({}),
            timestamp: Utc::now(),
        };

        assert_eq!(event.execution_id(), Some(execution_id));
        assert_eq!(event.dag_name(), Some("test_dag"));
    }

    #[test]
    fn test_event_ack() {
        let request_id = Uuid::now_v7();
        let event = Event::EventAck {
            request_id,
            result: Ok(()),
            timestamp: Utc::now(),
        };

        assert_eq!(event.execution_id(), None);
        assert_eq!(event.dag_name(), None);
        assert_eq!(event.request_id(), Some(request_id));
        assert!(event.is_ack());
    }

    #[test]
    fn test_event_ack_error() {
        let request_id = Uuid::now_v7();
        let event = Event::EventAck {
            request_id,
            result: Err(AckError::StorageError("db error".to_string())),
            timestamp: Utc::now(),
        };

        // Test serialization roundtrip
        let json = serde_json::to_string(&event).unwrap();
        assert!(json.contains("\"type\":\"event_ack\""));
        assert!(json.contains("\"status\":\"error\""));

        let deserialized: Event = serde_json::from_str(&json).unwrap();
        if let Event::EventAck { result, .. } = deserialized {
            assert!(matches!(result, Err(AckError::StorageError(_))));
        } else {
            panic!("Expected EventAck");
        }
    }

    #[test]
    fn test_task_started_request_id() {
        let execution_id = Uuid::now_v7();
        let task_id = Uuid::now_v7();
        let attempt_id = Uuid::now_v7();
        let request_id = Uuid::now_v7();
        let event = Event::TaskStarted {
            execution_id,
            dag_name: "test_dag".to_string(),
            task_id,
            task_name: "test".to_string(),
            attempt_id,
            request_id,
            attempt: 1,
            max_attempts: 3,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        assert_eq!(event.request_id(), Some(request_id));
        assert!(!event.is_ack());
    }

    #[test]
    fn test_event_serialization() {
        let event = Event::TaskMessage {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "test_task".to_string(),
            attempt_id: Uuid::now_v7(),
            message_type: "progress".to_string(),
            payload: json!({"percent": 50}),
            timestamp: Utc::now(),
        };

        let json = serde_json::to_string(&event).unwrap();
        assert!(json.contains("\"type\":\"task_message\""));
        assert!(json.contains("\"message_type\":\"progress\""));
        assert!(json.contains("\"dag_name\":\"test_dag\""));
        assert!(json.contains("\"attempt_id\":"));
    }

    #[test]
    fn test_ack_error_display() {
        assert_eq!(format!("{}", AckError::ChannelClosed), "channel closed");
        assert_eq!(format!("{}", AckError::HandlerDropped), "handler dropped");
        assert_eq!(
            format!("{}", AckError::HandlerFailed("db error".to_string())),
            "handler failed: db error"
        );
        assert_eq!(
            format!("{}", AckError::Timeout),
            "timeout waiting for acknowledgment"
        );
    }

    #[test]
    fn test_task_cancel_serialization() {
        let execution_id = Uuid::now_v7();
        let task_id = Uuid::now_v7();
        let event = Event::TaskCancel {
            execution_id,
            dag_name: "test_dag".to_string(),
            task_id,
            task_name: "test_task".to_string(),
            reason: "user requested".to_string(),
            timestamp: Utc::now(),
        };

        let json = serde_json::to_string(&event).unwrap();
        assert!(json.contains("\"type\":\"task_cancel\""));
        assert!(json.contains("\"reason\":\"user requested\""));
        assert!(json.contains("\"dag_name\":\"test_dag\""));

        // Verify roundtrip
        let deserialized: Event = serde_json::from_str(&json).unwrap();
        if let Event::TaskCancel {
            execution_id: e_id,
            task_id: t_id,
            reason,
            ..
        } = deserialized
        {
            assert_eq!(e_id, execution_id);
            assert_eq!(t_id, task_id);
            assert_eq!(reason, "user requested");
        } else {
            panic!("Expected TaskCancel");
        }
    }

    #[test]
    fn test_dag_cancelled_serialization() {
        let execution_id = Uuid::now_v7();
        let event = Event::DagCancelled {
            execution_id,
            dag_name: "test_dag".to_string(),
            dag_version: "1.0.0".to_string(),
            tasks_completed: 3,
            tasks_cancelled: 2,
            payload: json!({"tenant_id": "test"}),
            timestamp: Utc::now(),
        };

        let json = serde_json::to_string(&event).unwrap();
        assert!(json.contains("\"type\":\"dag_cancelled\""));
        assert!(json.contains("\"tasks_completed\":3"));
        assert!(json.contains("\"tasks_cancelled\":2"));
        assert!(json.contains("\"dag_version\":\"1.0.0\""));

        // Verify roundtrip
        let deserialized: Event = serde_json::from_str(&json).unwrap();
        if let Event::DagCancelled {
            execution_id: e_id,
            tasks_completed,
            tasks_cancelled,
            ..
        } = deserialized
        {
            assert_eq!(e_id, execution_id);
            assert_eq!(tasks_completed, 3);
            assert_eq!(tasks_cancelled, 2);
        } else {
            panic!("Expected DagCancelled");
        }
    }

    #[test]
    fn test_task_cancel_accessors() {
        let execution_id = Uuid::now_v7();
        let task_id = Uuid::now_v7();
        let event = Event::TaskCancel {
            execution_id,
            dag_name: "test_dag".to_string(),
            task_id,
            task_name: "test_task".to_string(),
            reason: "graceful shutdown".to_string(),
            timestamp: Utc::now(),
        };

        assert_eq!(event.execution_id(), Some(execution_id));
        assert_eq!(event.dag_name(), Some("test_dag"));
        assert!(!event.is_ack());
    }

    #[test]
    fn test_dag_cancelled_accessors() {
        let execution_id = Uuid::now_v7();
        let event = Event::DagCancelled {
            execution_id,
            dag_name: "test_dag".to_string(),
            dag_version: "1.0.0".to_string(),
            tasks_completed: 5,
            tasks_cancelled: 1,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        assert_eq!(event.execution_id(), Some(execution_id));
        assert_eq!(event.dag_name(), Some("test_dag"));
        assert!(!event.is_ack());
    }
}
