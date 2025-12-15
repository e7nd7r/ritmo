//! Event handlers for the Scheduler.
//!
//! This module contains methods for processing events from the Executor
//! and updating task states accordingly.

use super::{DagResult, ExecutionId, SchedulerError, TaskState, TaskStatus};
use crate::dispatcher::TriggerReceiver;
use crate::events::Event;
use crate::executor::Executor;
use crate::orchestration::{
    mark_task_completed, mark_task_failed, mark_task_started, update_task_state,
    TASK_STATES_COLLECTION,
};
use crate::storage::{Filter, StorageBackend};

use super::Scheduler;

impl<B, E, R> Scheduler<B, E, R>
where
    B: StorageBackend,
    E: Executor,
    R: TriggerReceiver,
{
    // ========================================================================
    // Event Processing Methods
    // ========================================================================

    /// Process pending events from the Executor.
    ///
    /// Drains all available events and updates task states accordingly:
    /// - `TaskStarted` → transitions task from Scheduled to Running
    /// - `TaskCompleted` → transitions task to Completed state
    /// - `TaskFailed` (will_retry=false) → transitions task to Failed state
    /// - Other events are forwarded to the message channel if configured
    ///
    /// This method is non-blocking - it only processes events that are
    /// currently available in the channel.
    ///
    /// # Returns
    ///
    /// The number of events processed.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // In the main execution loop
    /// loop {
    ///     scheduler.tick(&execution_id).await?;
    ///     scheduler.process_events().await?;
    ///
    ///     if execution.status.is_terminal() {
    ///         break;
    ///     }
    /// }
    /// ```
    pub async fn process_events(&self) -> DagResult<usize> {
        let event_rx = self.executor.events();
        let mut count = 0;

        while let Some(event) = event_rx.try_recv() {
            self.handle_event(&event).await?;
            count += 1;
        }

        Ok(count)
    }

    /// Handle a single event from the Executor.
    ///
    /// After processing events that require acknowledgment (TaskStarted,
    /// TaskCompleted, TaskFailed), sends an ack back to the Worker via
    /// the Executor's transport.
    pub(crate) async fn handle_event(&self, event: &Event) -> DagResult<()> {
        // Extract request_id for events that need acknowledgment
        let request_id = event.request_id();

        let result = match event {
            Event::TaskStarted {
                execution_id,
                task_name,
                ..
            } => {
                // Transition task from Scheduled to Running
                self.handle_task_started(*execution_id, task_name).await
            }
            Event::TaskCompleted {
                execution_id,
                task_name,
                result,
                ..
            } => {
                self.handle_task_completed(*execution_id, task_name, result.clone())
                    .await
            }
            Event::TaskFailed {
                execution_id,
                task_name,
                error,
                attempt,
                will_retry,
                ..
            } => {
                // Only update state if not retrying (Worker handles retries internally)
                if !will_retry {
                    self.handle_task_failed(*execution_id, task_name, error.clone(), *attempt)
                        .await
                } else {
                    Ok(())
                }
            }
            _ => {
                // Forward other events to message channel
                self.send_task_message(event.clone());
                Ok(())
            }
        };

        // Send ack for events that have request_ids
        if let Some(req_id) = request_id {
            let ack_result = match &result {
                Ok(()) => Ok(()),
                Err(e) => Err(crate::events::AckError::StorageError(e.to_string())),
            };
            // Ignore send_ack errors - worker may have disconnected
            let _ = self.executor.send_ack(req_id, ack_result).await;
        }

        result
    }

    /// Handle a TaskStarted event by transitioning task from Scheduled to Running.
    pub(crate) async fn handle_task_started(
        &self,
        execution_id: ExecutionId,
        task_name: &str,
    ) -> DagResult<()> {
        // Find the task state for this execution and task name
        let filter = Filter::and(vec![
            Filter::eq("dag_execution_id", execution_id.to_string()),
            Filter::eq("task_name", task_name.to_string()),
        ]);

        let task_states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        if let Some(mut task_state) = task_states.into_iter().next() {
            // Only transition if currently Scheduled (avoid duplicate transitions)
            if task_state.status == TaskStatus::Scheduled {
                mark_task_started(&mut task_state);
                update_task_state(&self.backend, &task_state).await?;
            }
        }

        Ok(())
    }

    /// Handle a TaskCompleted event by updating task state.
    pub(crate) async fn handle_task_completed(
        &self,
        execution_id: ExecutionId,
        task_name: &str,
        result: serde_json::Value,
    ) -> DagResult<()> {
        // Find the task state for this execution and task name
        let filter = Filter::and(vec![
            Filter::eq("dag_execution_id", execution_id.to_string()),
            Filter::eq("task_name", task_name.to_string()),
        ]);

        let task_states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        if let Some(mut task_state) = task_states.into_iter().next() {
            mark_task_completed(&mut task_state, result);
            update_task_state(&self.backend, &task_state).await?;
        }

        Ok(())
    }

    /// Handle a TaskFailed event by updating task state.
    pub(crate) async fn handle_task_failed(
        &self,
        execution_id: ExecutionId,
        task_name: &str,
        error: String,
        attempt: u32,
    ) -> DagResult<()> {
        // Find the task state for this execution and task name
        let filter = Filter::and(vec![
            Filter::eq("dag_execution_id", execution_id.to_string()),
            Filter::eq("task_name", task_name.to_string()),
        ]);

        let task_states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        if let Some(mut task_state) = task_states.into_iter().next() {
            mark_task_failed(&mut task_state, error, attempt);
            update_task_state(&self.backend, &task_state).await?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::InMemoryBackend;
    use crate::test_utils::{create_simple_dag, create_test_executor};

    use super::super::SchedulerConfig;

    #[tokio::test]
    async fn test_handle_task_completed_updates_state() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule DAG to create task states
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set task A to Running (simulating it was started)
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();
        task_a.status = TaskStatus::Running;
        task_a.started_at = Some(chrono::Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Simulate receiving a TaskCompleted event
        let result = serde_json::json!({"output": "success"});
        scheduler
            .handle_task_completed(execution_id, "A", result.clone())
            .await
            .unwrap();

        // Verify task state is now Completed
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a_after = tasks_after.iter().find(|t| t.task_name == "A").unwrap();
        assert_eq!(task_a_after.status, TaskStatus::Completed);
        assert_eq!(task_a_after.result, Some(result));
        assert!(task_a_after.completed_at.is_some());
    }

    #[tokio::test]
    async fn test_handle_task_failed_updates_state() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule DAG to create task states
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set task A to Running (simulating it was started)
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();
        task_a.status = TaskStatus::Running;
        task_a.started_at = Some(chrono::Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Simulate receiving a TaskFailed event (final failure after 3 attempts)
        scheduler
            .handle_task_failed(execution_id, "A", "connection refused".to_string(), 3)
            .await
            .unwrap();

        // Verify task state is now Failed
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a_after = tasks_after.iter().find(|t| t.task_name == "A").unwrap();
        assert_eq!(task_a_after.status, TaskStatus::Failed);
        assert_eq!(task_a_after.error, Some("connection refused".to_string()));
        assert_eq!(task_a_after.current_attempt, 3);
        assert!(task_a_after.completed_at.is_some());
    }

    #[tokio::test]
    async fn test_handle_task_completed_nonexistent_task() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Handle completion for a task that doesn't exist - should not error
        let result = scheduler
            .handle_task_completed(execution_id, "NonExistent", serde_json::json!({}))
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_process_events_returns_zero_when_empty() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        // Process events with no events in queue
        let count = scheduler.process_events().await.unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn test_handle_task_completed_preserves_other_tasks() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag(); // Has tasks A, B, C

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set task A to Running
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();
        task_a.status = TaskStatus::Running;
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Complete task A
        scheduler
            .handle_task_completed(execution_id, "A", serde_json::json!({}))
            .await
            .unwrap();

        // Verify B and C are still Pending
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_b = tasks_after.iter().find(|t| t.task_name == "B").unwrap();
        let task_c = tasks_after.iter().find(|t| t.task_name == "C").unwrap();
        assert_eq!(task_b.status, TaskStatus::Pending);
        assert_eq!(task_c.status, TaskStatus::Pending);
    }
}
