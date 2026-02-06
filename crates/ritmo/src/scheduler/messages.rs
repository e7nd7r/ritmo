//! Message emission methods for the Scheduler.
//!
//! This module contains methods for sending task message events to consumers
//! (CLI, gRPC stream, message broker, etc.).

use super::{ExecutionId, Scheduler};
use crate::events::Event;
use crate::executor::Executor;
use crate::storage::StorageBackend;
use tokio::sync::mpsc;

impl<B, E> Scheduler<B, E>
where
    B: StorageBackend,
    E: Executor,
{
    // ========================================================================
    // Message Emission Methods
    // ========================================================================

    /// Send a task message event to the message channel.
    ///
    /// This method forwards `TaskMessage` events from task executors to
    /// consumers (CLI, gRPC stream, message broker, etc.).
    ///
    /// If no message sender is configured, this is a no-op.
    /// If the channel is full or closed, the message is dropped gracefully
    /// (logged but not treated as an error).
    ///
    /// # Arguments
    ///
    /// * `event` - The event to send (should be `Event::TaskMessage`)
    ///
    /// # Returns
    ///
    /// * `true` if the message was sent successfully
    /// * `false` if no sender configured, channel full, or channel closed
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Inside tick() when forwarding task messages:
    /// let event = Event::TaskMessage {
    ///     execution_id: execution.id,
    ///     dag_name: execution.dag_name.clone(),
    ///     task_id: task.id,
    ///     task_name: task.name.clone(),
    ///     message_type: "progress".to_string(),
    ///     payload: json!({"percent": 50}),
    ///     timestamp: Utc::now(),
    /// };
    /// scheduler.send_event(event);
    /// ```
    /// Send an event to the message channel.
    ///
    /// Forwards any event to external consumers (CLI, gRPC stream, NATS, etc.).
    /// If no message sender is configured, this is a no-op.
    pub fn send_event(&self, event: Event) -> bool {
        let Some(tx) = &self.message_tx else {
            return false;
        };

        // Use try_send to avoid blocking and handle full/closed channels gracefully
        match tx.try_send(event) {
            Ok(()) => true,
            // Channel full - drop message and continue (don't block execution)
            // Caller can check return value if needed
            Err(mpsc::error::TrySendError::Full(_)) => false,
            // Channel closed - receiver dropped
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    /// Create a TaskMessage event for a task.
    ///
    /// Helper method to construct a properly formatted `TaskMessage` event
    /// with the current timestamp.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - The DAG execution ID
    /// * `dag_name` - The name of the DAG
    /// * `task_id` - The task ID
    /// * `task_name` - The task name
    /// * `message_type` - The type of message (e.g., "progress", "checkpoint")
    /// * `payload` - Additional JSON data for this message
    ///
    /// # Example
    ///
    /// ```ignore
    /// let event = scheduler.create_task_message(
    ///     execution_id,
    ///     "provision_dag",
    ///     task.id,
    ///     &task.name,
    ///     "progress",
    ///     json!({"percent": 50}),
    /// );
    /// scheduler.send_event(event);
    /// ```
    #[allow(clippy::too_many_arguments)]
    pub fn create_task_message(
        &self,
        execution_id: ExecutionId,
        dag_name: &str,
        task_id: uuid::Uuid,
        task_name: &str,
        attempt_id: uuid::Uuid,
        message_type: &str,
        payload: serde_json::Value,
    ) -> Event {
        Event::TaskMessage {
            execution_id,
            dag_name: dag_name.to_string(),
            task_id,
            task_name: task_name.to_string(),
            attempt_id,
            message_type: message_type.to_string(),
            payload,
            timestamp: chrono::Utc::now(),
        }
    }

    /// Send a task message with the given parameters.
    ///
    /// Convenience method that combines `create_task_message` and `send_event`.
    ///
    /// # Returns
    ///
    /// * `true` if the message was sent successfully
    /// * `false` if no sender configured, channel full, or channel closed
    #[allow(clippy::too_many_arguments)]
    pub fn emit_task_message(
        &self,
        execution_id: ExecutionId,
        dag_name: &str,
        task_id: uuid::Uuid,
        task_name: &str,
        attempt_id: uuid::Uuid,
        message_type: &str,
        payload: serde_json::Value,
    ) -> bool {
        let event = self.create_task_message(
            execution_id,
            dag_name,
            task_id,
            task_name,
            attempt_id,
            message_type,
            payload,
        );
        self.send_event(event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::SchedulerConfig;
    use crate::storage::InMemoryBackend;
    use crate::test_utils::create_test_executor;
    use uuid::Uuid;

    #[tokio::test]
    async fn test_send_event_no_sender() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let event = Event::TaskMessage {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "test".to_string(),
            attempt_id: Uuid::now_v7(),
            message_type: "progress".to_string(),
            payload: serde_json::json!({}),
            timestamp: chrono::Utc::now(),
        };

        // Without a message sender, should return false (no-op)
        assert!(!scheduler.send_event(event));
    }

    #[tokio::test]
    async fn test_send_event_success() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let (tx, mut rx) = mpsc::channel(10);
        let scheduler =
            Scheduler::new(backend, executor, SchedulerConfig::default()).with_message_sender(tx);

        let event = Event::TaskMessage {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "test".to_string(),
            attempt_id: Uuid::now_v7(),
            message_type: "progress".to_string(),
            payload: serde_json::json!({"percent": 50}),
            timestamp: chrono::Utc::now(),
        };

        assert!(scheduler.send_event(event));

        // Verify message was received
        let received = rx.try_recv().unwrap();
        match received {
            Event::TaskMessage { message_type, .. } => {
                assert_eq!(message_type, "progress");
            }
            _ => panic!("Expected TaskMessage"),
        }
    }

    #[tokio::test]
    async fn test_send_event_channel_closed() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let (tx, rx) = mpsc::channel(10);
        let scheduler =
            Scheduler::new(backend, executor, SchedulerConfig::default()).with_message_sender(tx);

        // Drop the receiver to close the channel
        drop(rx);

        let event = Event::TaskMessage {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "test".to_string(),
            attempt_id: Uuid::now_v7(),
            message_type: "progress".to_string(),
            payload: serde_json::json!({}),
            timestamp: chrono::Utc::now(),
        };

        // Should return false (channel closed)
        assert!(!scheduler.send_event(event));
    }

    #[tokio::test]
    async fn test_send_event_channel_full() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        // Create a channel with capacity 1
        let (tx, _rx) = mpsc::channel(1);
        let scheduler =
            Scheduler::new(backend, executor, SchedulerConfig::default()).with_message_sender(tx);

        let create_event = || Event::TaskMessage {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "test".to_string(),
            attempt_id: Uuid::now_v7(),
            message_type: "progress".to_string(),
            payload: serde_json::json!({}),
            timestamp: chrono::Utc::now(),
        };

        // First message should succeed
        assert!(scheduler.send_event(create_event()));

        // Second message should fail (channel full)
        assert!(!scheduler.send_event(create_event()));
    }

    #[tokio::test]
    async fn test_create_task_message() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let execution_id = Uuid::now_v7();
        let task_id = Uuid::now_v7();
        let attempt_id = Uuid::now_v7();

        let event = scheduler.create_task_message(
            execution_id,
            "my_dag",
            task_id,
            "my_task",
            attempt_id,
            "checkpoint",
            serde_json::json!({"step": 3}),
        );

        match event {
            Event::TaskMessage {
                execution_id: eid,
                dag_name,
                task_id: tid,
                task_name,
                message_type,
                payload,
                ..
            } => {
                assert_eq!(eid, execution_id);
                assert_eq!(dag_name, "my_dag");
                assert_eq!(tid, task_id);
                assert_eq!(task_name, "my_task");
                assert_eq!(message_type, "checkpoint");
                assert_eq!(payload, serde_json::json!({"step": 3}));
            }
            _ => panic!("Expected TaskMessage"),
        }
    }

    #[tokio::test]
    async fn test_emit_task_message() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let (tx, mut rx) = mpsc::channel(10);
        let scheduler =
            Scheduler::new(backend, executor, SchedulerConfig::default()).with_message_sender(tx);

        let execution_id = Uuid::now_v7();
        let task_id = Uuid::now_v7();
        let attempt_id = Uuid::now_v7();

        let sent = scheduler.emit_task_message(
            execution_id,
            "worker_dag",
            task_id,
            "worker_task",
            attempt_id,
            "status",
            serde_json::json!({"status": "running"}),
        );

        assert!(sent);

        // Verify the message was received correctly
        let received = rx.try_recv().unwrap();
        match received {
            Event::TaskMessage {
                dag_name,
                task_name,
                message_type,
                payload,
                ..
            } => {
                assert_eq!(dag_name, "worker_dag");
                assert_eq!(task_name, "worker_task");
                assert_eq!(message_type, "status");
                assert_eq!(payload, serde_json::json!({"status": "running"}));
            }
            _ => panic!("Expected TaskMessage"),
        }
    }

    #[tokio::test]
    async fn test_emit_task_message_no_sender() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let sent = scheduler.emit_task_message(
            Uuid::now_v7(),
            "test_dag",
            Uuid::now_v7(),
            "task",
            Uuid::now_v7(),
            "progress",
            serde_json::json!({}),
        );

        assert!(!sent);
    }
}
