//! Recovery methods for the Scheduler.
//!
//! This module contains methods for crash recovery, including finding
//! incomplete executions and resuming them.

use super::{DagExecution, DagResult, ExecutionId, SchedulerError, TaskState, TaskStatus};
use crate::dispatcher::TriggerReceiver;
use crate::executor::Executor;
use crate::orchestration::{
    get_schema_mismatch_tasks, DAG_EXECUTIONS_COLLECTION, TASK_STATES_COLLECTION,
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
    // Recovery Methods
    // ========================================================================

    /// Find all incomplete DAG executions.
    ///
    /// Returns executions with status `Running` that need to be resumed
    /// after a crash or restart. These are executions that were in progress
    /// when the scheduler stopped.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // On startup, resume any incomplete executions
    /// for execution in scheduler.find_incomplete().await? {
    ///     tracing::info!("Resuming execution {}", execution.id);
    ///     scheduler.resume(&execution.id).await?;
    /// }
    /// ```
    pub async fn find_incomplete(&self) -> DagResult<Vec<DagExecution>> {
        let filter = Filter::eq("status", "running");
        let executions: Vec<DagExecution> = self
            .backend
            .query(DAG_EXECUTIONS_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        Ok(executions)
    }

    /// Resume an incomplete DAG execution.
    ///
    /// This method is used for crash recovery. It:
    /// 1. Loads the execution state from storage
    /// 2. Resets any tasks that were `Running` back to `Pending`
    ///    (they may have been interrupted mid-execution)
    /// 3. Continues execution from where it left off
    ///
    /// Completed tasks are preserved - only interrupted tasks are re-run.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - The ID of the execution to resume
    ///
    /// # Returns
    ///
    /// The final `DagExecution` state after completion.
    ///
    /// # Errors
    ///
    /// * `ExecutionNotFound` - If the execution ID doesn't exist
    /// * `Storage` - If there's a storage backend error
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Resume a specific execution
    /// let result = scheduler.resume(&execution_id).await?;
    /// match result.status {
    ///     DagStatus::Completed => println!("Resumed and completed!"),
    ///     DagStatus::Failed => println!("Resumed but failed"),
    ///     _ => {}
    /// }
    /// ```
    pub async fn resume(&self, execution_id: &ExecutionId) -> DagResult<DagExecution> {
        // 1. Verify execution exists
        let _ = self
            .get_execution(execution_id)
            .await?
            .ok_or(SchedulerError::ExecutionNotFound(*execution_id))?;

        // 2. Reset interrupted tasks (Running -> Pending) and always_rerun tasks
        self.reset_interrupted_tasks(execution_id).await?;

        // 3. Continue execution
        self.run_to_completion(execution_id).await
    }

    /// Resume an execution with access to the current DAG definition.
    ///
    /// This method is similar to `resume()` but additionally:
    /// - If `dag.rerun_on_schema_mismatch = true`, tasks with schema mismatches
    ///   are reset to Pending and re-run instead of failing validation.
    ///
    /// Use this method when you have the updated DAG definition and want to
    /// leverage `rerun_on_schema_mismatch` behavior.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - The ID of the execution to resume
    /// * `dag` - The current DAG definition (used for schema validation)
    ///
    /// # Example
    ///
    /// ```ignore
    /// let dag = MyDag { ... }.into_dag();
    /// let result = scheduler.resume_with_dag(&execution_id, &dag).await?;
    /// ```
    pub async fn resume_with_dag(
        &self,
        execution_id: &ExecutionId,
        dag: &crate::dag::Dag,
    ) -> DagResult<DagExecution> {
        // 1. Verify execution exists
        let _ = self
            .get_execution(execution_id)
            .await?
            .ok_or(SchedulerError::ExecutionNotFound(*execution_id))?;

        // 2. Reset interrupted tasks (Running -> Pending) and always_rerun tasks
        self.reset_interrupted_tasks(execution_id).await?;

        // 3. If rerun_on_schema_mismatch is enabled, reset tasks with mismatched schemas
        if dag.rerun_on_schema_mismatch {
            let task_states = self.get_task_states(execution_id).await?;
            let mismatched = get_schema_mismatch_tasks(&task_states, dag);
            self.reset_tasks_by_name(execution_id, &mismatched).await?;

            // TODO(DES007-18): Also check input schema mismatches
            // let execution = self.get_execution(execution_id).await?.unwrap();
            // let input_mismatched = get_input_schema_mismatch_tasks(&task_states, dag, &execution);
            // self.reset_upstream_tasks(execution_id, &input_mismatched).await?;
        }

        // TODO(DES007-18): If rerun_on_schema_mismatch is false, validate input schemas
        // let task_states = self.get_task_states(execution_id).await?;
        // let execution = self.get_execution(execution_id).await?.unwrap();
        // validate_input_schemas(&task_states, dag, &execution)?;

        // 4. Continue execution
        self.run_to_completion(execution_id).await
    }

    /// Reset specific tasks by name back to Pending.
    ///
    /// This is used to reset tasks with schema mismatches when
    /// `rerun_on_schema_mismatch = true`.
    pub(crate) async fn reset_tasks_by_name(
        &self,
        execution_id: &ExecutionId,
        task_names: &[String],
    ) -> DagResult<()> {
        if task_names.is_empty() {
            return Ok(());
        }

        // Find all task states for this execution
        let filter = Filter::eq("dag_execution_id", execution_id.to_string());
        let task_states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        // Reset tasks that match the given names
        for task_state in task_states {
            if task_names.contains(&task_state.task_name) {
                let mut updated = task_state;
                updated.status = TaskStatus::Pending;
                updated.started_at = None;
                updated.completed_at = None;
                updated.result = None;
                updated.error = None;
                updated.current_attempt = 0;
                updated.current_attempt_id = None;

                self.backend
                    .set(TASK_STATES_COLLECTION, &updated.storage_key(), &updated)
                    .await
                    .map_err(SchedulerError::Storage)?;
            }
        }

        Ok(())
    }

    /// Reset tasks that were interrupted or should always re-run back to Pending.
    ///
    /// This is called during resume to handle:
    /// 1. Tasks that were mid-execution (status = Running) when the scheduler crashed
    /// 2. Tasks marked with `always_rerun = true` that completed successfully
    pub(crate) async fn reset_interrupted_tasks(
        &self,
        execution_id: &ExecutionId,
    ) -> DagResult<()> {
        // Find all task states for this execution
        let filter = Filter::eq("dag_execution_id", execution_id.to_string());
        let task_states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        // Reset tasks based on their status and always_rerun flag
        for task_state in task_states {
            let should_reset = match task_state.status {
                // Always reset Scheduled tasks (dispatched but never confirmed started)
                TaskStatus::Scheduled => true,
                // Always reset Running tasks (interrupted mid-execution)
                TaskStatus::Running => true,
                // Reset Completed tasks if they have always_rerun = true
                TaskStatus::Completed => task_state.always_rerun,
                // Don't reset other statuses (Pending, Failed, Skipped)
                _ => false,
            };

            if should_reset {
                let mut updated = task_state;
                updated.status = TaskStatus::Pending;
                updated.started_at = None;
                updated.completed_at = None;
                updated.result = None;
                updated.error = None;
                updated.current_attempt = 0;
                updated.current_attempt_id = None;

                self.backend
                    .set(TASK_STATES_COLLECTION, &updated.storage_key(), &updated)
                    .await
                    .map_err(SchedulerError::Storage)?;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::{DagStatus, SchedulerConfig};
    use crate::storage::InMemoryBackend;
    use crate::test_utils::{create_simple_dag, create_test_executor};

    #[tokio::test]
    async fn test_find_incomplete_empty() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert!(incomplete.is_empty());
    }

    #[tokio::test]
    async fn test_find_incomplete_finds_running() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule and manually set status to Running
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Update execution to Running status
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert_eq!(incomplete.len(), 1);
        assert_eq!(incomplete[0].id, execution_id);
    }

    #[tokio::test]
    async fn test_find_incomplete_ignores_pending() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule creates with Pending status
        let _execution_id = scheduler.schedule(&dag).await.unwrap();

        // Pending executions should not be found
        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert!(incomplete.is_empty());
    }

    #[tokio::test]
    async fn test_find_incomplete_ignores_completed() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule and manually set status to Completed
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Completed;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert!(incomplete.is_empty());
    }

    #[tokio::test]
    async fn test_find_incomplete_ignores_failed() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule and manually set status to Failed
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Failed;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert!(incomplete.is_empty());
    }

    #[tokio::test]
    async fn test_find_incomplete_multiple() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Create multiple executions with different states
        let id1 = scheduler.schedule(&dag).await.unwrap();
        let id2 = scheduler.schedule(&dag).await.unwrap();
        let id3 = scheduler.schedule(&dag).await.unwrap();

        // Set id1 and id3 to Running, id2 to Completed
        for (id, status) in [
            (id1, DagStatus::Running),
            (id2, DagStatus::Completed),
            (id3, DagStatus::Running),
        ] {
            let mut execution = scheduler.get_execution(&id).await.unwrap().unwrap();
            execution.status = status;
            scheduler
                .backend
                .set(
                    DAG_EXECUTIONS_COLLECTION,
                    &execution.id.to_string(),
                    &execution,
                )
                .await
                .unwrap();
        }

        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert_eq!(incomplete.len(), 2);

        let ids: Vec<_> = incomplete.iter().map(|e| e.id).collect();
        assert!(ids.contains(&id1));
        assert!(ids.contains(&id3));
        assert!(!ids.contains(&id2));
    }

    #[tokio::test]
    async fn test_resume_not_found() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let fake_id = uuid::Uuid::now_v7();
        let result = scheduler.resume(&fake_id).await;

        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            SchedulerError::ExecutionNotFound(_)
        ));
    }

    #[tokio::test]
    async fn test_reset_interrupted_tasks() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Manually set one task to Running (simulating interrupted state)
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        tasks[0].status = TaskStatus::Running;
        tasks[0].started_at = Some(chrono::Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &tasks[0].storage_key(), &tasks[0])
            .await
            .unwrap();

        // Reset interrupted tasks
        scheduler
            .reset_interrupted_tasks(&execution_id)
            .await
            .unwrap();

        // Verify the task is now Pending
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let reset_task = tasks_after
            .iter()
            .find(|t| t.task_name == tasks[0].task_name)
            .unwrap();
        assert_eq!(reset_task.status, TaskStatus::Pending);
        assert!(reset_task.started_at.is_none());
    }

    #[tokio::test]
    async fn test_reset_interrupted_tasks_preserves_completed() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set one task to Completed, one to Running
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();

        // First task: Completed
        tasks[0].status = TaskStatus::Completed;
        tasks[0].result = Some(serde_json::json!({"done": true}));
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &tasks[0].storage_key(), &tasks[0])
            .await
            .unwrap();

        // Second task: Running (interrupted)
        tasks[1].status = TaskStatus::Running;
        tasks[1].started_at = Some(chrono::Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &tasks[1].storage_key(), &tasks[1])
            .await
            .unwrap();

        // Reset interrupted tasks
        scheduler
            .reset_interrupted_tasks(&execution_id)
            .await
            .unwrap();

        // Verify Completed task is preserved
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();

        let completed_task = tasks_after
            .iter()
            .find(|t| t.task_name == tasks[0].task_name)
            .unwrap();
        assert_eq!(completed_task.status, TaskStatus::Completed);
        assert!(completed_task.result.is_some());

        // Verify Running task is reset
        let reset_task = tasks_after
            .iter()
            .find(|t| t.task_name == tasks[1].task_name)
            .unwrap();
        assert_eq!(reset_task.status, TaskStatus::Pending);
    }

    #[tokio::test]
    async fn test_reset_interrupted_tasks_preserves_failed() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set one task to Failed
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        tasks[0].status = TaskStatus::Failed;
        tasks[0].error = Some("Connection refused".to_string());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &tasks[0].storage_key(), &tasks[0])
            .await
            .unwrap();

        // Reset interrupted tasks
        scheduler
            .reset_interrupted_tasks(&execution_id)
            .await
            .unwrap();

        // Verify Failed task is preserved (not reset)
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let failed_task = tasks_after
            .iter()
            .find(|t| t.task_name == tasks[0].task_name)
            .unwrap();
        assert_eq!(failed_task.status, TaskStatus::Failed);
        assert!(failed_task.error.is_some());
    }
}
