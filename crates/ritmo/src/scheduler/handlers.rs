//! Event handlers for the Scheduler.
//!
//! This module contains methods for processing events from the Executor
//! and updating task states accordingly.
//!
//! Each handler uses transactions to atomically update TaskAttempt, TaskState,
//! and DagExecution records, ensuring crash consistency.

use chrono::Utc;
use tracing::{debug, info, warn};
use uuid::Uuid;

use super::{DagExecution, DagResult, ExecutionId, SchedulerError, TaskState, TaskStatus};
use crate::events::Event;
use crate::executor::Executor;
use crate::orchestration::{
    DAG_EXECUTIONS_COLLECTION, TASK_ATTEMPTS_COLLECTION, TASK_STATES_COLLECTION,
};
use crate::state::{AttemptStatus, TaskAttempt};
use crate::storage::StorageBackend;

use super::Scheduler;

impl<B, E> Scheduler<B, E>
where
    B: StorageBackend,
    E: Executor,
{
    // ========================================================================
    // Event Processing Methods
    // ========================================================================

    /// Process pending events from the Executor.
    ///
    /// Drains all available events and updates task states accordingly:
    /// - `TaskStarted` → transitions task from Scheduled to Running
    /// - `TaskCompleted` → transitions task to Completed state
    /// - `TaskFailed` → Scheduler decides: RetryPending (has retries) or Failed (exhausted)
    /// - Other events are forwarded to the message channel if configured
    ///
    /// This method is non-blocking - it only processes events that are
    /// currently available in the channel.
    ///
    /// # Returns
    ///
    /// A deduplicated list of execution IDs affected by the processed events.
    /// The tick loop uses this to know which executions need re-evaluation.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // In the main execution loop
    /// loop {
    ///     let affected = scheduler.process_events().await?;
    ///     for exec_id in &affected {
    ///         scheduler.tick(exec_id).await?;
    ///     }
    /// }
    /// ```
    pub async fn process_events(&self) -> DagResult<Vec<ExecutionId>> {
        let event_rx = self.executor.events();
        let mut affected = Vec::new();

        while let Some(event) = event_rx.try_recv() {
            if let Some(exec_id) = event.execution_id() {
                if !affected.contains(&exec_id) {
                    affected.push(exec_id);
                }
            }
            self.handle_event(&event).await?;
        }

        // Mark affected executions as ready in the buffer so the tick loop
        // picks them up. This also handles events for *other* executions
        // that arrive during tick()'s internal process_events() calls.
        if !affected.is_empty() {
            let mut buffer = self.buffer.write().await;
            for &exec_id in &affected {
                buffer.mark_ready(exec_id);
            }
        }

        Ok(affected)
    }

    /// Handle a single event from the Executor.
    ///
    /// After processing events that require acknowledgment (TaskStarted,
    /// TaskCompleted, TaskFailed), sends an ack back to the Worker via
    /// the Executor's transport.
    ///
    /// All state updates are performed atomically using transactions to ensure
    /// crash consistency between TaskAttempt, TaskState, and DagExecution.
    pub(crate) async fn handle_event(&self, event: &Event) -> DagResult<()> {
        // Extract request_id for events that need acknowledgment
        let request_id = event.request_id();

        let result = match event {
            Event::TaskStarted {
                execution_id,
                attempt_id,
                dag_name,
                task_name,
                attempt,
                ..
            } => {
                debug!(
                    execution_id = %execution_id,
                    dag_name = %dag_name,
                    task_name = %task_name,
                    attempt = attempt,
                    "task started"
                );
                self.handle_task_started(*execution_id, *attempt_id).await
            }
            Event::TaskCompleted {
                execution_id,
                attempt_id,
                dag_name,
                task_name,
                attempt,
                result,
                ..
            } => {
                info!(
                    execution_id = %execution_id,
                    dag_name = %dag_name,
                    task_name = %task_name,
                    attempt = attempt,
                    "task completed"
                );
                let res = self
                    .handle_task_completed(*execution_id, *attempt_id, result.clone())
                    .await;
                if res.is_ok() {
                    self.metrics.record_task_completed(
                        dag_name,
                        task_name,
                        std::time::Duration::ZERO,
                    );
                }
                res
            }
            Event::TaskFailed {
                execution_id,
                attempt_id,
                dag_name,
                task_name,
                error,
                attempt,
                max_attempts,
                ..
            } => {
                warn!(
                    execution_id = %execution_id,
                    dag_name = %dag_name,
                    task_name = %task_name,
                    attempt = attempt,
                    max_attempts = max_attempts,
                    error = %error,
                    "task failed"
                );
                let res = self
                    .handle_task_failed(*execution_id, *attempt_id, error.clone())
                    .await;
                if res.is_ok() {
                    if *attempt < *max_attempts {
                        self.metrics.record_task_retrying(dag_name, task_name);
                    } else {
                        self.metrics.record_task_failed(dag_name, task_name);
                    }
                }
                res
            }
            _ => Ok(()),
        };

        // Forward all events to message channel (for external consumers like NATS pub/sub)
        self.send_event(event.clone());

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
    ///
    /// Uses attempt_id for lookup and atomically updates TaskAttempt and TaskState.
    pub(crate) async fn handle_task_started(
        &self,
        _execution_id: ExecutionId,
        attempt_id: Uuid,
    ) -> DagResult<()> {
        use crate::storage::StorageError;

        self.backend
            .transaction(|mut tx| {
                Box::pin(async move {
                    // Load TaskAttempt by attempt_id
                    let mut attempt: TaskAttempt = tx
                        .get(TASK_ATTEMPTS_COLLECTION, &attempt_id.to_string())
                        .await?
                        .ok_or_else(|| {
                            StorageError::not_found(
                                TASK_ATTEMPTS_COLLECTION,
                                attempt_id.to_string(),
                            )
                        })?;

                    // Idempotency check: only transition if Dispatched
                    if attempt.status != AttemptStatus::Dispatched {
                        return Ok(());
                    }

                    // Load TaskState by task_state_id from attempt
                    let task_state_key = attempt.task_state_id.to_string();
                    let mut task_state: TaskState = tx
                        .get(TASK_STATES_COLLECTION, &task_state_key)
                        .await?
                        .ok_or_else(|| {
                            StorageError::not_found(TASK_STATES_COLLECTION, task_state_key.clone())
                        })?;

                    let now = Utc::now();

                    // Update TaskAttempt
                    attempt.status = AttemptStatus::Running;
                    attempt.started_at = Some(now);

                    // Update TaskState (only if currently Scheduled)
                    if task_state.status == TaskStatus::Scheduled {
                        task_state.status = TaskStatus::Running;
                        task_state.started_at = Some(now);
                    }

                    // Persist both atomically
                    tx.set(TASK_ATTEMPTS_COLLECTION, &attempt_id.to_string(), &attempt)
                        .await?;

                    tx.set(
                        TASK_STATES_COLLECTION,
                        &task_state.storage_key(),
                        &task_state,
                    )
                    .await?;

                    Ok(())
                })
            })
            .await
            .map_err(SchedulerError::Storage)
    }

    /// Handle a TaskCompleted event by updating task state.
    ///
    /// Uses attempt_id for lookup and atomically updates TaskAttempt, TaskState,
    /// and DagExecution (incrementing tasks_completed counter).
    pub(crate) async fn handle_task_completed(
        &self,
        execution_id: ExecutionId,
        attempt_id: Uuid,
        result: serde_json::Value,
    ) -> DagResult<()> {
        use crate::storage::StorageError;

        self.backend
            .transaction(|mut tx| {
                let result = result.clone();
                Box::pin(async move {
                    // Load TaskAttempt by attempt_id
                    let mut attempt: TaskAttempt = tx
                        .get(TASK_ATTEMPTS_COLLECTION, &attempt_id.to_string())
                        .await?
                        .ok_or_else(|| {
                            StorageError::not_found(
                                TASK_ATTEMPTS_COLLECTION,
                                attempt_id.to_string(),
                            )
                        })?;

                    // Idempotency check: only process if not already terminal
                    if attempt.is_terminal() {
                        return Ok(());
                    }

                    // Load TaskState by task_state_id from attempt
                    let task_state_key = attempt.task_state_id.to_string();
                    let mut task_state: TaskState = tx
                        .get(TASK_STATES_COLLECTION, &task_state_key)
                        .await?
                        .ok_or_else(|| {
                            StorageError::not_found(TASK_STATES_COLLECTION, task_state_key.clone())
                        })?;

                    // Load DagExecution
                    let execution_key = execution_id.to_string();
                    let mut execution: DagExecution = tx
                        .get(DAG_EXECUTIONS_COLLECTION, &execution_key)
                        .await?
                        .ok_or_else(|| {
                            StorageError::not_found(
                                DAG_EXECUTIONS_COLLECTION,
                                execution_key.clone(),
                            )
                        })?;

                    let now = Utc::now();

                    // Update TaskAttempt
                    attempt.status = AttemptStatus::Completed;
                    attempt.result = Some(result.clone());
                    attempt.completed_at = Some(now);

                    // Update TaskState
                    task_state.status = TaskStatus::Completed;
                    task_state.result = Some(result);
                    task_state.completed_at = Some(now);

                    // Update DagExecution progress counter
                    execution.tasks_completed += 1;

                    // Persist all three atomically
                    tx.set(TASK_ATTEMPTS_COLLECTION, &attempt_id.to_string(), &attempt)
                        .await?;

                    tx.set(
                        TASK_STATES_COLLECTION,
                        &task_state.storage_key(),
                        &task_state,
                    )
                    .await?;

                    tx.set(
                        DAG_EXECUTIONS_COLLECTION,
                        &execution_id.to_string(),
                        &execution,
                    )
                    .await?;

                    Ok(())
                })
            })
            .await
            .map_err(SchedulerError::Storage)
    }

    /// Handle a TaskFailed event by updating task state.
    ///
    /// The Scheduler owns retry logic - the Worker just reports failures.
    /// This method checks retry eligibility:
    /// - If retries available → set task to Pending (next tick will redispatch)
    /// - If retries exhausted → set task to Failed (final failure)
    ///
    /// Uses attempt_id for lookup and atomically updates TaskAttempt, TaskState,
    /// and DagExecution.
    pub(crate) async fn handle_task_failed(
        &self,
        execution_id: ExecutionId,
        attempt_id: Uuid,
        error: String,
    ) -> DagResult<()> {
        use crate::storage::StorageError;

        self.backend
            .transaction(|mut tx| {
                let error = error.clone();
                Box::pin(async move {
                    // Load TaskAttempt by attempt_id
                    let mut attempt: TaskAttempt = tx
                        .get(TASK_ATTEMPTS_COLLECTION, &attempt_id.to_string())
                        .await?
                        .ok_or_else(|| {
                            StorageError::not_found(
                                TASK_ATTEMPTS_COLLECTION,
                                attempt_id.to_string(),
                            )
                        })?;

                    // Idempotency check: only process if not already terminal
                    if attempt.is_terminal() {
                        return Ok(());
                    }

                    // Load TaskState by task_state_id from attempt
                    let task_state_key = attempt.task_state_id.to_string();
                    let mut task_state: TaskState = tx
                        .get(TASK_STATES_COLLECTION, &task_state_key)
                        .await?
                        .ok_or_else(|| {
                            StorageError::not_found(TASK_STATES_COLLECTION, task_state_key.clone())
                        })?;

                    // Load DagExecution
                    let execution_key = execution_id.to_string();
                    let mut execution: DagExecution = tx
                        .get(DAG_EXECUTIONS_COLLECTION, &execution_key)
                        .await?
                        .ok_or_else(|| {
                            StorageError::not_found(
                                DAG_EXECUTIONS_COLLECTION,
                                execution_key.clone(),
                            )
                        })?;

                    let now = Utc::now();

                    // Update TaskAttempt - always mark as failed
                    attempt.status = AttemptStatus::Failed;
                    attempt.error = Some(error.clone());
                    attempt.completed_at = Some(now);

                    // Check retry eligibility: Scheduler owns retry decisions
                    // current_attempt was incremented by tick() when dispatching
                    let can_retry = task_state.current_attempt < task_state.max_attempts;

                    if can_retry {
                        // Retries available: set to RetryPending for next tick to redispatch
                        // Distinguished from Pending to indicate this task has been attempted before
                        task_state.status = TaskStatus::RetryPending;
                        task_state.error = Some(error); // Keep error for debugging
                                                        // Don't set completed_at - task is not done yet
                                                        // Don't increment tasks_failed - not a final failure
                    } else {
                        // Retries exhausted: final failure
                        task_state.status = TaskStatus::Failed;
                        task_state.error = Some(error);
                        task_state.completed_at = Some(now);
                        // Increment tasks_failed counter for final failures only
                        execution.tasks_failed += 1;
                    }

                    // Clear current_attempt_id so next dispatch creates fresh attempt
                    task_state.current_attempt_id = None;

                    // Persist all atomically
                    tx.set(TASK_ATTEMPTS_COLLECTION, &attempt_id.to_string(), &attempt)
                        .await?;

                    tx.set(
                        TASK_STATES_COLLECTION,
                        &task_state.storage_key(),
                        &task_state,
                    )
                    .await?;

                    tx.set(
                        DAG_EXECUTIONS_COLLECTION,
                        &execution_id.to_string(),
                        &execution,
                    )
                    .await?;

                    Ok(())
                })
            })
            .await
            .map_err(SchedulerError::Storage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::InMemoryBackend;
    use crate::test_utils::{create_simple_dag, create_test_executor};

    use super::super::SchedulerConfig;

    /// Helper to create a TaskAttempt for testing
    fn create_test_attempt(task_state: &TaskState, attempt_num: u32) -> TaskAttempt {
        TaskAttempt {
            id: Uuid::now_v7(),
            task_state_id: task_state.id,
            attempt: attempt_num,
            status: AttemptStatus::Dispatched,
            result: None,
            error: None,
            created_at: Utc::now(),
            started_at: None,
            completed_at: None,
        }
    }

    #[tokio::test]
    async fn test_handle_task_completed_updates_state() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule DAG to create task states
        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Get task A and create an attempt for it
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();

        // Create and persist a TaskAttempt
        let mut attempt = create_test_attempt(task_a, 1);
        attempt.status = AttemptStatus::Running;
        attempt.started_at = Some(Utc::now());
        scheduler
            .backend
            .set(TASK_ATTEMPTS_COLLECTION, &attempt.id.to_string(), &attempt)
            .await
            .unwrap();

        // Update task state to Running with reference to attempt
        task_a.status = TaskStatus::Running;
        task_a.current_attempt = 1;
        task_a.current_attempt_id = Some(attempt.id);
        task_a.started_at = Some(Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Simulate receiving a TaskCompleted event
        let result = serde_json::json!({"output": "success"});
        scheduler
            .handle_task_completed(execution_id, attempt.id, result.clone())
            .await
            .unwrap();

        // Verify task state is now Completed
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a_after = tasks_after.iter().find(|t| t.task_name == "A").unwrap();
        assert_eq!(task_a_after.status, TaskStatus::Completed);
        assert_eq!(task_a_after.result, Some(result));
        assert!(task_a_after.completed_at.is_some());

        // Verify execution progress was updated
        let exec = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exec.tasks_completed, 1);
    }

    #[tokio::test]
    async fn test_handle_task_failed_updates_state() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule DAG to create task states
        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Get task A and create an attempt for it
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();

        // Create and persist a TaskAttempt (simulating 3rd attempt)
        let mut attempt = create_test_attempt(task_a, 3);
        attempt.status = AttemptStatus::Running;
        attempt.started_at = Some(Utc::now());
        scheduler
            .backend
            .set(TASK_ATTEMPTS_COLLECTION, &attempt.id.to_string(), &attempt)
            .await
            .unwrap();

        // Update task state to Running with reference to attempt
        task_a.status = TaskStatus::Running;
        task_a.current_attempt = 3;
        task_a.current_attempt_id = Some(attempt.id);
        task_a.started_at = Some(Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Simulate receiving a TaskFailed event (final failure after 3 attempts)
        scheduler
            .handle_task_failed(execution_id, attempt.id, "connection refused".to_string())
            .await
            .unwrap();

        // Verify task state is now Failed
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a_after = tasks_after.iter().find(|t| t.task_name == "A").unwrap();
        assert_eq!(task_a_after.status, TaskStatus::Failed);
        assert_eq!(task_a_after.error, Some("connection refused".to_string()));
        assert_eq!(task_a_after.current_attempt, 3);
        assert!(task_a_after.completed_at.is_some());

        // Verify execution progress was updated
        let exec = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exec.tasks_failed, 1);
    }

    #[tokio::test]
    async fn test_handle_task_completed_nonexistent_attempt() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Handle completion for an attempt that doesn't exist - should error
        let nonexistent_attempt_id = Uuid::now_v7();
        let result = scheduler
            .handle_task_completed(execution_id, nonexistent_attempt_id, serde_json::json!({}))
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_process_events_returns_empty_when_no_events() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        // Process events with no events in queue
        let affected = scheduler.process_events().await.unwrap();
        assert!(affected.is_empty());
    }

    #[tokio::test]
    async fn test_handle_task_completed_preserves_other_tasks() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag(); // Has tasks A, B, C

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Get task A and create an attempt for it
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();

        // Create and persist a TaskAttempt
        let mut attempt = create_test_attempt(task_a, 1);
        attempt.status = AttemptStatus::Running;
        scheduler
            .backend
            .set(TASK_ATTEMPTS_COLLECTION, &attempt.id.to_string(), &attempt)
            .await
            .unwrap();

        // Update task state to Running
        task_a.status = TaskStatus::Running;
        task_a.current_attempt = 1;
        task_a.current_attempt_id = Some(attempt.id);
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Complete task A
        scheduler
            .handle_task_completed(execution_id, attempt.id, serde_json::json!({}))
            .await
            .unwrap();

        // Verify B and C are still Pending
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_b = tasks_after.iter().find(|t| t.task_name == "B").unwrap();
        let task_c = tasks_after.iter().find(|t| t.task_name == "C").unwrap();
        assert_eq!(task_b.status, TaskStatus::Pending);
        assert_eq!(task_c.status, TaskStatus::Pending);
    }

    #[tokio::test]
    async fn test_handle_task_completed_idempotent() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Get task A and create an attempt
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();

        let mut attempt = create_test_attempt(task_a, 1);
        attempt.status = AttemptStatus::Running;
        scheduler
            .backend
            .set(TASK_ATTEMPTS_COLLECTION, &attempt.id.to_string(), &attempt)
            .await
            .unwrap();

        task_a.status = TaskStatus::Running;
        task_a.current_attempt = 1;
        task_a.current_attempt_id = Some(attempt.id);
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Complete task A
        let result = serde_json::json!({"first": true});
        scheduler
            .handle_task_completed(execution_id, attempt.id, result.clone())
            .await
            .unwrap();

        // Try to complete again with different result - should be idempotent
        let result2 = serde_json::json!({"second": true});
        scheduler
            .handle_task_completed(execution_id, attempt.id, result2)
            .await
            .unwrap();

        // Verify first result was preserved
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a_after = tasks_after.iter().find(|t| t.task_name == "A").unwrap();
        assert_eq!(task_a_after.result, Some(result));

        // Verify tasks_completed wasn't incremented twice
        let exec = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exec.tasks_completed, 1);
    }

    #[tokio::test]
    async fn test_handle_task_started_updates_state() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Get task A and create an attempt in Dispatched state
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();

        // Create TaskAttempt in Dispatched state
        let attempt = create_test_attempt(task_a, 1);
        scheduler
            .backend
            .set(TASK_ATTEMPTS_COLLECTION, &attempt.id.to_string(), &attempt)
            .await
            .unwrap();

        // Update task state to Scheduled
        task_a.status = TaskStatus::Scheduled;
        task_a.current_attempt = 1;
        task_a.current_attempt_id = Some(attempt.id);
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Handle TaskStarted event
        scheduler
            .handle_task_started(execution_id, attempt.id)
            .await
            .unwrap();

        // Verify task state is now Running
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a_after = tasks_after.iter().find(|t| t.task_name == "A").unwrap();
        assert_eq!(task_a_after.status, TaskStatus::Running);
        assert!(task_a_after.started_at.is_some());

        // Verify attempt is Running
        let attempt_after: TaskAttempt = scheduler
            .backend
            .get(TASK_ATTEMPTS_COLLECTION, &attempt.id.to_string())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(attempt_after.status, AttemptStatus::Running);
        assert!(attempt_after.started_at.is_some());
    }
}
