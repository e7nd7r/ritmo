//! Recovery methods for the Scheduler.
//!
//! This module contains methods for crash recovery, including finding
//! incomplete executions, resuming them, and verifying state consistency.

use super::{
    DagExecution, DagResult, DagStatus, ExecutionId, SchedulerError, TaskState, TaskStatus,
};
use crate::dispatcher::TriggerReceiver;
use crate::executor::Executor;
use crate::orchestration::{
    get_schema_mismatch_tasks, DAG_EXECUTIONS_COLLECTION, TASK_STATES_COLLECTION,
};
use crate::state::{InterruptedTask, ProgressMismatch, StatusCorrection, VerificationReport};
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

    // ========================================================================
    // Verification Methods (DES-009)
    // ========================================================================

    /// Verify state consistency and repair any inconsistencies.
    ///
    /// This method should be called after creating a new Scheduler instance
    /// to ensure the state is consistent after a potential crash.
    ///
    /// # What It Checks
    ///
    /// 1. **Progress counters**: Verifies `tasks_completed` and `tasks_failed`
    ///    match the actual count from task states
    /// 2. **Interrupted tasks**: Identifies tasks stuck in `Running` or `Scheduled`
    ///    state and resets them to `Pending`
    /// 3. **Stuck executions**: Detects executions where all tasks are terminal
    ///    but the execution status is not
    ///
    /// # Returns
    ///
    /// A `VerificationReport` containing details of any inconsistencies
    /// found and repairs made.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let scheduler = Scheduler::new(backend, executor, config);
    /// let report = scheduler.verify_and_repair().await?;
    ///
    /// if !report.is_clean() {
    ///     tracing::warn!(
    ///         "Repaired {} progress mismatches, {} interrupted tasks",
    ///         report.progress_mismatches.len(),
    ///         report.interrupted_tasks.len()
    ///     );
    /// }
    /// ```
    pub async fn verify_and_repair(&self) -> DagResult<VerificationReport> {
        let mut report = VerificationReport::default();

        // 1. Find all non-terminal executions
        let active_executions = self.find_active_executions().await?;
        report.executions_checked = active_executions.len();

        for execution in active_executions {
            // 2. Load task states for this execution
            let task_states = self.get_task_states(&execution.id).await?;

            // 3. Check for interrupted tasks (Running/Scheduled)
            for task in &task_states {
                if matches!(task.status, TaskStatus::Running | TaskStatus::Scheduled) {
                    report.interrupted_tasks.push(InterruptedTask {
                        execution_id: execution.id,
                        task_name: task.task_name.clone(),
                        original_status: task.status,
                    });
                }
            }

            // 4. Recalculate progress from task states (source of truth)
            // Only count non-rollback tasks for progress
            let actual_completed = task_states
                .iter()
                .filter(|t| !t.is_rollback && t.status == TaskStatus::Completed)
                .count();
            let actual_failed = task_states
                .iter()
                .filter(|t| !t.is_rollback && t.status == TaskStatus::Failed)
                .count();

            // 5. Check for progress mismatches
            if execution.tasks_completed != actual_completed
                || execution.tasks_failed != actual_failed
            {
                report.progress_mismatches.push(ProgressMismatch {
                    execution_id: execution.id,
                    dag_name: execution.dag_name.clone(),
                    stored_completed: execution.tasks_completed,
                    actual_completed,
                    stored_failed: execution.tasks_failed,
                    actual_failed,
                });

                // Repair: update execution with correct counts
                let mut fixed = execution.clone();
                fixed.tasks_completed = actual_completed;
                fixed.tasks_failed = actual_failed;
                self.backend
                    .set(DAG_EXECUTIONS_COLLECTION, &fixed.id.to_string(), &fixed)
                    .await
                    .map_err(SchedulerError::Storage)?;
            }

            // 6. Check for stuck status (all tasks terminal but execution not)
            // Only check non-rollback tasks for completion
            let all_tasks_terminal = task_states
                .iter()
                .filter(|t| !t.is_rollback)
                .all(|t| t.status.is_terminal());

            if all_tasks_terminal && !execution.status.is_terminal() {
                // Determine correct terminal status (priority: Failed > TimedOut > Completed)
                let non_rollback = task_states.iter().filter(|t| !t.is_rollback);
                let has_failed = non_rollback.clone().any(|t| t.status == TaskStatus::Failed);
                let has_timed_out = non_rollback
                    .clone()
                    .any(|t| t.status == TaskStatus::TimedOut);

                let new_status = if has_failed {
                    DagStatus::Failed
                } else if has_timed_out {
                    DagStatus::TimedOut
                } else {
                    DagStatus::Completed
                };

                report.status_corrections.push(StatusCorrection {
                    execution_id: execution.id,
                    old_status: execution.status,
                    new_status,
                    reason: "All tasks terminal but execution was not".to_string(),
                });

                // Repair: update execution status
                let mut fixed = execution.clone();
                fixed.status = new_status;
                fixed.completed_at = Some(chrono::Utc::now());
                self.backend
                    .set(DAG_EXECUTIONS_COLLECTION, &fixed.id.to_string(), &fixed)
                    .await
                    .map_err(SchedulerError::Storage)?;
            }
        }

        // 7. Reset interrupted tasks across all active executions
        // This reuses the existing reset_interrupted_tasks logic
        for interrupted in &report.interrupted_tasks {
            // Get current task state and reset it
            let filter = Filter::And(vec![
                Filter::eq("dag_execution_id", interrupted.execution_id.to_string()),
                Filter::eq("task_name", interrupted.task_name.clone()),
            ]);
            let task_states: Vec<TaskState> = self
                .backend
                .query(TASK_STATES_COLLECTION, &filter)
                .await
                .map_err(SchedulerError::Storage)?;

            if let Some(task_state) = task_states.into_iter().next() {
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

        Ok(report)
    }

    /// Find all non-terminal executions.
    ///
    /// Returns executions that are not in a terminal state (Pending, Running,
    /// RollingBack, or Cancelling). These may need verification and repair.
    async fn find_active_executions(&self) -> DagResult<Vec<DagExecution>> {
        // Query for non-terminal statuses
        let filter = Filter::Or(vec![
            Filter::eq("status", "pending"),
            Filter::eq("status", "running"),
            Filter::eq("status", "rolling_back"),
            Filter::eq("status", "cancelling"),
        ]);

        let executions: Vec<DagExecution> = self
            .backend
            .query(DAG_EXECUTIONS_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        Ok(executions)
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

    // ========================================================================
    // Verification Tests (DES-009)
    // ========================================================================

    #[tokio::test]
    async fn test_verify_and_repair_clean_state() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        // No executions - should return clean report
        let report = scheduler.verify_and_repair().await.unwrap();

        assert!(report.is_clean());
        assert_eq!(report.executions_checked, 0);
        assert_eq!(report.total_repairs(), 0);
    }

    #[tokio::test]
    async fn test_verify_and_repair_progress_mismatch() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set task to Completed but don't update execution progress
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        tasks[0].status = TaskStatus::Completed;
        tasks[0].result = Some(serde_json::json!({"done": true}));
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &tasks[0].storage_key(), &tasks[0])
            .await
            .unwrap();

        // Set execution to Running (so it's checked)
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        // Don't update tasks_completed - this creates the mismatch
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Verify and repair
        let report = scheduler.verify_and_repair().await.unwrap();

        assert!(!report.is_clean());
        assert_eq!(report.progress_mismatches.len(), 1);
        assert_eq!(report.progress_mismatches[0].stored_completed, 0);
        assert_eq!(report.progress_mismatches[0].actual_completed, 1);

        // Verify execution was repaired
        let fixed_execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fixed_execution.tasks_completed, 1);
    }

    #[tokio::test]
    async fn test_verify_and_repair_interrupted_task() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set task to Running (interrupted)
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        tasks[0].status = TaskStatus::Running;
        tasks[0].started_at = Some(chrono::Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &tasks[0].storage_key(), &tasks[0])
            .await
            .unwrap();

        // Set execution to Running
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

        // Verify and repair
        let report = scheduler.verify_and_repair().await.unwrap();

        assert!(!report.is_clean());
        assert_eq!(report.interrupted_tasks.len(), 1);
        assert_eq!(
            report.interrupted_tasks[0].original_status,
            TaskStatus::Running
        );

        // Verify task was reset to Pending
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let reset_task = tasks_after
            .iter()
            .find(|t| t.task_name == tasks[0].task_name)
            .unwrap();
        assert_eq!(reset_task.status, TaskStatus::Pending);
    }

    #[tokio::test]
    async fn test_verify_and_repair_stuck_execution() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set all tasks to Completed
        let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        for mut task in tasks {
            task.status = TaskStatus::Completed;
            task.result = Some(serde_json::json!({"done": true}));
            scheduler
                .backend
                .set(TASK_STATES_COLLECTION, &task.storage_key(), &task)
                .await
                .unwrap();
        }

        // Keep execution as Running (stuck)
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        execution.tasks_completed = execution.task_count; // Correct count
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Verify and repair
        let report = scheduler.verify_and_repair().await.unwrap();

        assert!(!report.is_clean());
        assert_eq!(report.status_corrections.len(), 1);
        assert_eq!(report.status_corrections[0].old_status, DagStatus::Running);
        assert_eq!(
            report.status_corrections[0].new_status,
            DagStatus::Completed
        );

        // Verify execution status was corrected
        let fixed_execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fixed_execution.status, DagStatus::Completed);
        assert!(fixed_execution.completed_at.is_some());
    }

    #[tokio::test]
    async fn test_verify_and_repair_stuck_execution_with_failure() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set ALL tasks to terminal states - some completed, one failed
        let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        for (i, mut task) in tasks.into_iter().enumerate() {
            if i == 1 {
                // One task failed
                task.status = TaskStatus::Failed;
                task.error = Some("Connection refused".to_string());
            } else {
                // Other tasks completed
                task.status = TaskStatus::Completed;
                task.result = Some(serde_json::json!({"done": true}));
            }
            scheduler
                .backend
                .set(TASK_STATES_COLLECTION, &task.storage_key(), &task)
                .await
                .unwrap();
        }

        // Keep execution as Running (stuck) with correct progress
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        execution.tasks_completed = execution.task_count - 1; // All but one completed
        execution.tasks_failed = 1;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Verify and repair
        let report = scheduler.verify_and_repair().await.unwrap();

        assert!(!report.is_clean());
        assert_eq!(report.status_corrections.len(), 1);
        assert_eq!(report.status_corrections[0].old_status, DagStatus::Running);
        assert_eq!(report.status_corrections[0].new_status, DagStatus::Failed);

        // Verify execution status was corrected to Failed
        let fixed_execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fixed_execution.status, DagStatus::Failed);
    }

    #[tokio::test]
    async fn test_verify_ignores_terminal_executions() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set execution to Completed (terminal)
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

        // Verify and repair - should not check terminal executions
        let report = scheduler.verify_and_repair().await.unwrap();

        assert!(report.is_clean());
        assert_eq!(report.executions_checked, 0);
    }
}
