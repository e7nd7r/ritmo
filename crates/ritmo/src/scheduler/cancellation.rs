//! Cancellation methods for the Scheduler.
//!
//! This module contains methods for cancelling DAG executions,
//! implementing the two-level cancellation model from DES-011:
//!
//! 1. **Cooperative cancellation**: Signal running tasks to exit gracefully
//! 2. **Forceful cancellation**: Abort tasks that don't respond within grace period

use chrono::Utc;
use uuid::Uuid;

use super::{DagExecution, DagResult, DagStatus, ExecutionId, SchedulerError};
use crate::dispatcher::TriggerReceiver;
use crate::events::Event;
use crate::executor::Executor;
use crate::orchestration::{update_execution_status, update_task_state};
use crate::state::TaskStatus;
use crate::storage::StorageBackend;

use super::Scheduler;

impl<B, E, R> Scheduler<B, E, R>
where
    B: StorageBackend,
    E: Executor,
    R: TriggerReceiver,
{
    /// Cancel a running DAG execution.
    ///
    /// # Cancellation Process
    ///
    /// 1. Validate execution exists and is cancellable (not in terminal state)
    /// 2. Mark execution as `Cancelling` (prevents new task dispatches)
    /// 3. For each running task:
    ///    a. Signal cooperative cancellation via transport (`Event::TaskCancel`)
    ///    b. Wait for grace period (`config.cancellation_grace_period`)
    ///    c. Force cancel if still running (`executor.cancel_task()`)
    /// 4. Mark pending/running tasks as `Cancelled`
    /// 5. Update execution status to `Cancelled`
    /// 6. Emit `Event::DagCancelled`
    ///
    /// # Arguments
    ///
    /// * `execution_id` - The ID of the execution to cancel
    ///
    /// # Returns
    ///
    /// * `Ok(())` - Cancellation completed successfully
    /// * `Err(ExecutionNotFound)` - Execution doesn't exist
    /// * `Err(NotCancellable)` - Execution is already in a terminal state
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Cancel a running execution
    /// scheduler.cancel(&execution_id).await?;
    ///
    /// // Check final status
    /// let exec = scheduler.get_execution(&execution_id).await?.unwrap();
    /// assert_eq!(exec.status, DagStatus::Cancelled);
    /// ```
    pub async fn cancel(&self, execution_id: &ExecutionId) -> DagResult<()> {
        // 1. Load and validate execution
        let mut execution = self
            .get_execution(execution_id)
            .await?
            .ok_or(SchedulerError::ExecutionNotFound(*execution_id))?;

        if execution.status.is_terminal() {
            return Err(SchedulerError::NotCancellable(*execution_id));
        }

        // 2. Transition to Cancelling (atomic update)
        update_execution_status(&self.backend, &mut execution, DagStatus::Cancelling).await?;

        // 3. Cancel running tasks
        self.cancel_running_tasks(&execution).await?;

        // 4. Mark non-terminal tasks as Cancelled and finalize execution
        self.finalize_cancellation(execution).await?;

        Ok(())
    }

    /// Signal cancellation to running tasks and wait for grace period.
    async fn cancel_running_tasks(&self, execution: &DagExecution) -> DagResult<()> {
        // Load task states to find running tasks
        let task_states = self.get_task_states(&execution.id).await?;

        // Collect the TaskState.id (Uuid) for running tasks - this is what the Executor tracks
        let running_task_ids: Vec<Uuid> = task_states
            .iter()
            .filter(|t| t.status == TaskStatus::Running)
            .map(|t| t.id)
            .collect();

        if running_task_ids.is_empty() {
            return Ok(());
        }

        // 3a. Signal cooperative cancellation via transport
        for task_id in &running_task_ids {
            // Ignore errors - task may have already completed
            let _ = self
                .executor
                .signal_cancellation(*task_id, "DAG cancelled")
                .await;
        }

        // 3b. Wait for grace period
        tokio::time::sleep(self.config.cancellation_grace_period).await;

        // 3c. Force cancel any still-running tasks
        // Reload task states to check which are still running
        let task_states = self.get_task_states(&execution.id).await?;
        for task_state in task_states
            .iter()
            .filter(|t| t.status == TaskStatus::Running)
        {
            // Ignore errors - task may have completed during grace period
            let _ = self.executor.cancel_task(task_state.id).await;
        }

        Ok(())
    }

    /// Mark non-terminal tasks as Cancelled and update execution status.
    async fn finalize_cancellation(&self, mut execution: DagExecution) -> DagResult<()> {
        // 4. Mark pending/running tasks as Cancelled
        let mut task_states = self.get_task_states(&execution.id).await?;
        let mut tasks_cancelled = 0;

        for task_state in &mut task_states {
            if !task_state.status.is_terminal() {
                task_state.status = TaskStatus::Cancelled;
                task_state.completed_at = Some(Utc::now());
                update_task_state(&self.backend, task_state).await?;
                tasks_cancelled += 1;
            }
        }

        // 5. Update execution status
        let tasks_completed = task_states
            .iter()
            .filter(|t| t.status == TaskStatus::Completed)
            .count();
        execution.tasks_completed = tasks_completed;
        execution.completed_at = Some(Utc::now());
        update_execution_status(&self.backend, &mut execution, DagStatus::Cancelled).await?;

        // 6. Emit event
        if let Some(ref tx) = self.message_tx {
            let _ = tx
                .send(Event::DagCancelled {
                    execution_id: execution.id,
                    dag_name: execution.dag_name.clone(),
                    dag_version: execution.dag_version.clone(),
                    tasks_completed,
                    tasks_cancelled,
                    payload: execution.payload.clone(),
                    timestamp: Utc::now(),
                })
                .await;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::SchedulerConfig;
    use crate::storage::InMemoryBackend;
    use crate::test_utils::create_test_executor;
    use std::time::Duration;
    use uuid::Uuid;

    async fn create_test_scheduler() -> Scheduler<InMemoryBackend, impl Executor> {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let config =
            SchedulerConfig::default().with_cancellation_grace_period(Duration::from_millis(10)); // Short for tests
        Scheduler::new(backend, executor, config)
    }

    #[tokio::test]
    async fn test_cancel_nonexistent_execution() {
        let scheduler = create_test_scheduler().await;
        let result = scheduler.cancel(&Uuid::now_v7()).await;

        assert!(matches!(result, Err(SchedulerError::ExecutionNotFound(_))));
    }

    #[tokio::test]
    async fn test_cancel_already_completed() {
        let scheduler = create_test_scheduler().await;

        // Create a completed execution directly in storage
        let execution = DagExecution {
            id: Uuid::now_v7(),
            dag_name: "test".into(),
            dag_version: "1.0".into(),
            status: DagStatus::Completed,
            task_count: 1,
            tasks_completed: 1,
            tasks_failed: 0,
            attempt: 1,
            max_attempts: 1,
            payload: serde_json::json!({}),
            created_at: Utc::now(),
            started_at: Some(Utc::now()),
            completed_at: Some(Utc::now()),
        };

        scheduler
            .backend()
            .set(
                crate::orchestration::DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let result = scheduler.cancel(&execution.id).await;
        assert!(matches!(result, Err(SchedulerError::NotCancellable(_))));
    }

    #[tokio::test]
    async fn test_cancel_already_cancelled() {
        let scheduler = create_test_scheduler().await;

        // Create an already-cancelled execution
        let execution = DagExecution {
            id: Uuid::now_v7(),
            dag_name: "test".into(),
            dag_version: "1.0".into(),
            status: DagStatus::Cancelled,
            task_count: 1,
            tasks_completed: 0,
            tasks_failed: 0,
            attempt: 1,
            max_attempts: 1,
            payload: serde_json::json!({}),
            created_at: Utc::now(),
            started_at: Some(Utc::now()),
            completed_at: Some(Utc::now()),
        };

        scheduler
            .backend()
            .set(
                crate::orchestration::DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let result = scheduler.cancel(&execution.id).await;
        assert!(matches!(result, Err(SchedulerError::NotCancellable(_))));
    }

    #[tokio::test]
    async fn test_cancel_pending_execution() {
        let scheduler = create_test_scheduler().await;

        // Create a pending execution
        let execution = DagExecution {
            id: Uuid::now_v7(),
            dag_name: "test".into(),
            dag_version: "1.0".into(),
            status: DagStatus::Pending,
            task_count: 1,
            tasks_completed: 0,
            tasks_failed: 0,
            attempt: 1,
            max_attempts: 1,
            payload: serde_json::json!({}),
            created_at: Utc::now(),
            started_at: None,
            completed_at: None,
        };

        scheduler
            .backend()
            .set(
                crate::orchestration::DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Cancel should succeed
        let result = scheduler.cancel(&execution.id).await;
        assert!(result.is_ok());

        // Verify final status
        let cancelled = scheduler
            .get_execution(&execution.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cancelled.status, DagStatus::Cancelled);
        assert!(cancelled.completed_at.is_some());
    }

    #[tokio::test]
    async fn test_cancel_running_execution() {
        let scheduler = create_test_scheduler().await;

        // Create a running execution
        let execution = DagExecution {
            id: Uuid::now_v7(),
            dag_name: "test".into(),
            dag_version: "1.0".into(),
            status: DagStatus::Running,
            task_count: 2,
            tasks_completed: 1,
            tasks_failed: 0,
            attempt: 1,
            max_attempts: 1,
            payload: serde_json::json!({}),
            created_at: Utc::now(),
            started_at: Some(Utc::now()),
            completed_at: None,
        };

        scheduler
            .backend()
            .set(
                crate::orchestration::DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Cancel should succeed
        let result = scheduler.cancel(&execution.id).await;
        assert!(result.is_ok());

        // Verify final status
        let cancelled = scheduler
            .get_execution(&execution.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cancelled.status, DagStatus::Cancelled);
    }

    #[tokio::test]
    async fn test_cancel_rolling_back_execution() {
        let scheduler = create_test_scheduler().await;

        // Create a rolling back execution (can also be cancelled per DES-011)
        let execution = DagExecution {
            id: Uuid::now_v7(),
            dag_name: "test".into(),
            dag_version: "1.0".into(),
            status: DagStatus::RollingBack,
            task_count: 2,
            tasks_completed: 1,
            tasks_failed: 0,
            attempt: 1,
            max_attempts: 1,
            payload: serde_json::json!({}),
            created_at: Utc::now(),
            started_at: Some(Utc::now()),
            completed_at: None,
        };

        scheduler
            .backend()
            .set(
                crate::orchestration::DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Cancel should succeed even during rollback
        let result = scheduler.cancel(&execution.id).await;
        assert!(result.is_ok());

        // Verify final status
        let cancelled = scheduler
            .get_execution(&execution.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cancelled.status, DagStatus::Cancelled);
    }
}
