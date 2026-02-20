//! Execution methods for the Scheduler.
//!
//! This module contains methods for scheduling and running DAG executions,
//! including the main `tick()` loop and convenience methods.

use chrono::Utc;
use tracing::{debug, error, info, instrument};
use uuid::Uuid;

use super::{DagExecution, DagResult, DagStatus, ExecutionId, SchedulerError};
use crate::events::Event;
use crate::executor::{ExecutionContext, Executor};
use crate::orchestration::{
    assemble_task_input, build_rollback_dag, check_execution_status, find_ready_tasks,
    find_rollback_task_for, handle_dag_failure, initialize_execution_with_id,
    is_dag_safely_retryable, load_task_states, mark_task_failed, mark_task_scheduled,
    needs_rollback_before_retry, prepare_for_retry, reset_for_retry, update_execution_progress,
    update_execution_status, update_task_state, validate_input_schemas, FailureAction,
    DAG_EXECUTIONS_COLLECTION, TASK_ATTEMPTS_COLLECTION,
};
use crate::registry::get_global_registry;
use crate::state::{AttemptStatus, TaskAttempt, TaskStatus};
use crate::storage::StorageBackend;
use tokio_util::sync::CancellationToken;

use super::Scheduler;

impl<B, E> Scheduler<B, E>
where
    B: StorageBackend,
    E: Executor,
{
    // ========================================================================
    // Execution Methods
    // ========================================================================

    /// Schedule a new DAG for execution.
    ///
    /// Creates `DagExecution` and `TaskState` records in storage.
    /// Returns the execution ID for tracking.
    ///
    /// This does NOT start execution - call `tick()` in a loop
    /// to actually run the DAG.
    ///
    /// # Arguments
    ///
    /// * `dag` - The DAG to schedule
    /// * `payload` - JSON payload stored alongside the execution so the
    ///   worker can rebuild the DAG struct when processing tasks
    ///
    /// # Returns
    ///
    /// The execution ID (`Uuid::now_v7()`) for tracking this execution.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let execution_id = scheduler.schedule(&dag, payload).await?;
    /// println!("Scheduled execution: {}", execution_id);
    ///
    /// // Now run it
    /// while scheduler.tick(&execution_id).await? {
    ///     let exec = scheduler.get_execution(&execution_id).await?.unwrap();
    ///     println!("Progress: {}/{}", exec.tasks_completed, exec.task_count);
    /// }
    /// ```
    pub async fn schedule(
        &self,
        dag: &crate::dag::Dag,
        payload: serde_json::Value,
    ) -> DagResult<ExecutionId> {
        let execution_id = Uuid::now_v7();
        let execution =
            initialize_execution_with_id(&self.backend, dag, &self.config, execution_id, payload)
                .await?;
        info!(
            execution_id = %execution.id,
            dag_name = %execution.dag_name,
            task_count = execution.task_count,
            "dag scheduled"
        );
        self.metrics.record_dag_started(&execution.dag_name);
        Ok(execution.id)
    }

    /// Run a single scheduling cycle.
    ///
    /// Finds ready tasks, executes them, and updates state.
    /// Returns after one batch of tasks completes.
    ///
    /// This method dispatches to the appropriate handler based on DAG status:
    /// - `DagStatus::Running` → `tick_running()` - Execute forward tasks
    /// - `DagStatus::RollingBack` → `tick_rolling_back()` - Execute rollback tasks
    ///
    /// This allows the caller to:
    /// - Report progress between cycles
    /// - Check for cancellation
    /// - Update UI/logs
    ///
    /// # Returns
    ///
    /// * `Ok(true)` - Work was done (tasks executed or state changed)
    /// * `Ok(false)` - DAG is complete or blocked (no progress possible)
    ///
    /// # Example
    ///
    /// ```ignore
    /// loop {
    ///     let work_done = scheduler.tick(&execution_id).await?;
    ///     if !work_done {
    ///         let exec = scheduler.get_execution(&execution_id).await?.unwrap();
    ///         if exec.status.is_terminal() {
    ///             break;
    ///         }
    ///     }
    ///     // Update progress UI here
    /// }
    /// ```
    pub async fn tick(&self, execution_id: &ExecutionId) -> DagResult<bool> {
        // 1. Load execution from storage
        let mut execution = self
            .get_execution(execution_id)
            .await?
            .ok_or(SchedulerError::ExecutionNotFound(*execution_id))?;

        // 2. Check if execution is in a terminal state
        if execution.status.is_terminal() {
            return Ok(false);
        }

        // 3. Transition from Pending to Running on first tick
        if execution.status == DagStatus::Pending {
            self.update_status_and_emit(&mut execution, DagStatus::Running)
                .await?;
        }

        // 4. Dispatch based on execution status
        match execution.status {
            DagStatus::Running => self.tick_running(execution_id, execution).await,
            DagStatus::RollingBack => self.tick_rolling_back(execution_id, execution).await,
            DagStatus::Cancelling => {
                // During cancellation, don't dispatch new tasks.
                // The cancel() method handles the cancellation process.
                Ok(false)
            }
            _ => Ok(false), // Terminal or pending (shouldn't reach here)
        }
    }

    /// Execute forward tasks during normal DAG execution.
    ///
    /// This is called when `execution.status == DagStatus::Running`.
    #[instrument(
        name = "scheduler::tick_running",
        skip(self, execution),
        fields(
            execution_id = %execution_id,
            dag_name = %execution.dag_name,
        )
    )]
    async fn tick_running(
        &self,
        execution_id: &ExecutionId,
        mut execution: DagExecution,
    ) -> DagResult<bool> {
        // 1. Load DAG from registry and build it
        let version = execution
            .dag_version
            .parse()
            .map_err(|_| SchedulerError::invalid_version(&execution.dag_version))?;
        let dag_def = get_global_registry()
            .get_version(&execution.dag_name, version)
            .ok_or_else(|| SchedulerError::dag_not_found(&execution.dag_name))?;
        let dag = dag_def
            .builder
            .build(&execution.payload)
            .map_err(|e| SchedulerError::dag_not_found(format!("{}: {}", execution.dag_name, e)))?;

        // 2. Load task states
        let mut task_states = load_task_states(&self.backend, *execution_id, &dag).await?;

        // 3. Validate input schemas for pending tasks (DES-007)
        // This catches schema mismatches early before dispatching tasks.
        // If rerun_on_schema_mismatch is enabled, this is a no-op (handled by reset logic).
        validate_input_schemas(&task_states, &dag, &execution)?;

        // 4. Find ready tasks
        let ready_task_ids = find_ready_tasks(&dag, &task_states);

        // 5. If no ready tasks, process events and check execution status
        if ready_task_ids.is_empty() {
            // Still process events - tasks may have completed since last check
            self.process_events().await?;

            if let Some(new_status) = check_execution_status(&dag, &task_states) {
                update_execution_progress(&mut execution, &task_states);
                self.update_status_and_emit(&mut execution, new_status)
                    .await?;
            }
            return Ok(false);
        }

        // 6. Limit to executor capacity
        let available_capacity = self
            .executor
            .max_concurrency()
            .saturating_sub(self.executor.running_count());
        let tasks_to_run: Vec<_> = ready_task_ids
            .into_iter()
            .take(available_capacity)
            .collect();

        if tasks_to_run.is_empty() {
            debug!(
                running = self.executor.running_count(),
                max_concurrency = self.executor.max_concurrency(),
                "executor at capacity"
            );
            return Ok(false);
        }

        // 6. Execute each task (with task-level rollback handling)
        let mut work_done = false;

        for task_id in tasks_to_run {
            // Get task info first (using immutable borrows)
            let task = dag.tasks.get(&task_id).expect("task should exist in DAG");
            let task_status = task_states
                .iter()
                .find(|t| t.task_id == task_id)
                .map(|t| t.status)
                .expect("task state should exist");

            // 6a. Task-level rollback before retry (DES010-03)
            // When a RetryPending task needs rollback, we dispatch the rollback
            // task first, then the retry happens on the next tick after rollback completes.
            if task_status == TaskStatus::RetryPending && needs_rollback_before_retry(&dag, task_id)
            {
                if let Some(rollback_task_id) = find_rollback_task_for(&dag, &task.name) {
                    // Get rollback task status
                    let rollback_status = task_states
                        .iter()
                        .find(|t| t.task_id == rollback_task_id)
                        .map(|t| t.status);

                    match rollback_status {
                        Some(TaskStatus::Completed) => {
                            // Rollback done! Reset rollback to Pending for next failure cycle,
                            // then proceed with dispatching the retry below.
                            if let Some(rollback_state) = task_states
                                .iter_mut()
                                .find(|t| t.task_id == rollback_task_id)
                            {
                                rollback_state.status = TaskStatus::Pending;
                                rollback_state.result = None;
                                rollback_state.error = None;
                                rollback_state.current_attempt = 0;
                                rollback_state.started_at = None;
                                rollback_state.completed_at = None;
                                update_task_state(&self.backend, rollback_state).await?;
                            }
                            // Continue to dispatch the retry below
                        }
                        Some(TaskStatus::Pending) | Some(TaskStatus::RetryPending) => {
                            // Dispatch rollback task instead of original task
                            self.dispatch_task(
                                &execution,
                                &dag,
                                &mut task_states,
                                rollback_task_id,
                            )
                            .await?;
                            work_done = true;
                            continue; // Skip original task dispatch
                        }
                        Some(TaskStatus::Running) | Some(TaskStatus::Scheduled) => {
                            // Rollback is in progress, wait for it to complete
                            continue;
                        }
                        Some(TaskStatus::Failed) | Some(TaskStatus::TimedOut) => {
                            // Rollback exhausted retries or timed out - original task cannot safely retry
                            let task_state = task_states
                                .iter_mut()
                                .find(|t| t.task_id == task_id)
                                .expect("task state should exist");
                            let current_attempt = task_state.current_attempt;
                            mark_task_failed(
                                task_state,
                                "rollback failed, cannot retry safely".to_string(),
                                current_attempt,
                            );
                            update_task_state(&self.backend, task_state).await?;
                            work_done = true;
                            continue;
                        }
                        Some(TaskStatus::Skipped) | Some(TaskStatus::Cancelled) | None => {
                            // Edge case: rollback skipped, cancelled, or not found - proceed with retry
                        }
                    }
                }
            }

            // 6b. Normal task dispatch
            self.dispatch_task(&execution, &dag, &mut task_states, task_id)
                .await?;
            work_done = true;
        }

        // 7. Process any events that arrived during execution
        self.process_events().await?;

        // 8. Update execution progress
        update_execution_progress(&mut execution, &task_states);

        // Check if execution is complete
        if let Some(new_status) = check_execution_status(&dag, &task_states) {
            self.update_status_and_emit(&mut execution, new_status)
                .await?;
        } else {
            // Just save progress update
            self.backend
                .set(
                    DAG_EXECUTIONS_COLLECTION,
                    &execution.id.to_string(),
                    &execution,
                )
                .await?;
        }

        Ok(work_done)
    }

    /// Execute rollback tasks during DAG-level rollback phase.
    ///
    /// This is called when `execution.status == DagStatus::RollingBack`.
    ///
    /// The rollback phase:
    /// 1. Builds an inverse DAG from completed forward tasks
    /// 2. Uses `find_ready_tasks()` on the inverse DAG for parallel dispatch
    /// 3. When all rollbacks complete, checks if the DAG can be safely retried
    /// 4. If retryable and has attempts left → reset and transition to Running
    /// 5. Otherwise → transition to Failed
    async fn tick_rolling_back(
        &self,
        execution_id: &ExecutionId,
        mut execution: DagExecution,
    ) -> DagResult<bool> {
        // 1. Load DAG from registry and build it
        let version = execution
            .dag_version
            .parse()
            .map_err(|_| SchedulerError::invalid_version(&execution.dag_version))?;
        let dag_def = get_global_registry()
            .get_version(&execution.dag_name, version)
            .ok_or_else(|| SchedulerError::dag_not_found(&execution.dag_name))?;
        let original_dag = dag_def
            .builder
            .build(&execution.payload)
            .map_err(|e| SchedulerError::dag_not_found(format!("{}: {}", execution.dag_name, e)))?;

        // 2. Load task states
        let mut task_states = load_task_states(&self.backend, *execution_id, &original_dag).await?;

        // 3. Build inverse DAG for rollback
        let rollback_dag = build_rollback_dag(&original_dag, &task_states);

        // 4. Check if all rollbacks are complete
        let all_rollbacks_complete = rollback_dag.tasks.keys().all(|rollback_id| {
            task_states
                .iter()
                .find(|s| s.task_id == *rollback_id)
                .is_some_and(|s| s.status.is_terminal())
        });

        if all_rollbacks_complete {
            // 5. All rollbacks done - decide whether to retry or fail

            // First check: is DAG safely retryable?
            // All forward tasks must be: idempotent, rolled back, or (failed + idempotent)
            if !is_dag_safely_retryable(&original_dag, &task_states) {
                // Cannot safely retry - some non-idempotent task wasn't rolled back
                self.update_status_and_emit(&mut execution, DagStatus::Failed)
                    .await?;
                return Ok(true);
            }

            // Second check: does DAG have retry attempts left?
            let action = handle_dag_failure(&execution);
            match action {
                FailureAction::Retry => {
                    // Reset forward task states for retry (preserves rollback states)
                    reset_for_retry(&mut task_states);
                    for task_state in &task_states {
                        update_task_state(&self.backend, task_state).await?;
                    }

                    // Increment attempt and transition to Running
                    if prepare_for_retry(&mut execution) {
                        // prepare_for_retry sets status to Pending, but we want Running
                        execution.status = DagStatus::Running;
                        self.backend
                            .set(
                                DAG_EXECUTIONS_COLLECTION,
                                &execution.id.to_string(),
                                &execution,
                            )
                            .await?;
                    }
                }
                FailureAction::Fail => {
                    self.update_status_and_emit(&mut execution, DagStatus::Failed)
                        .await?;
                }
            }
            return Ok(true);
        }

        // 6. Find ready rollback tasks using the inverse DAG
        // Note: find_ready_tasks skips rollback tasks during normal execution,
        // but we're using the rollback_dag which only contains rollback tasks
        // and they need to be marked as NOT is_rollback for dependency checking.
        // Instead, we manually check which rollback tasks are ready.
        let ready_rollback_ids: Vec<_> = rollback_dag
            .tasks
            .iter()
            .filter(|(task_id, rollback_task)| {
                // Check if this rollback task is pending
                let state = task_states.iter().find(|s| s.task_id == **task_id);
                let is_pending = state
                    .map(|s| {
                        s.status == TaskStatus::Pending || s.status == TaskStatus::RetryPending
                    })
                    .unwrap_or(false);

                if !is_pending {
                    return false;
                }

                // Check if all dependencies (other rollback tasks) are completed
                rollback_task.depends_on.iter().all(|dep_id| {
                    task_states
                        .iter()
                        .find(|s| s.task_id == *dep_id)
                        .is_some_and(|s| s.status == TaskStatus::Completed)
                })
            })
            .map(|(id, _)| *id)
            .collect();

        // 7. If no ready rollback tasks, nothing to do this tick
        if ready_rollback_ids.is_empty() {
            return Ok(false);
        }

        // 8. Limit to executor capacity
        let available_capacity = self
            .executor
            .max_concurrency()
            .saturating_sub(self.executor.running_count());
        let tasks_to_run: Vec<_> = ready_rollback_ids
            .into_iter()
            .take(available_capacity)
            .collect();

        if tasks_to_run.is_empty() {
            return Ok(false); // Executor at capacity
        }

        // 9. Dispatch rollback tasks
        let mut work_done = false;
        for task_id in tasks_to_run {
            self.dispatch_task(&execution, &original_dag, &mut task_states, task_id)
                .await?;
            work_done = true;
        }

        // 10. Process any events that arrived during execution
        self.process_events().await?;

        Ok(work_done)
    }

    /// Dispatch a single task for execution.
    ///
    /// This helper method handles the common task dispatch logic:
    /// - Mark task as scheduled
    /// - Create TaskAttempt record
    /// - Persist state
    /// - Execute via the executor
    async fn dispatch_task(
        &self,
        execution: &DagExecution,
        dag: &crate::dag::Dag,
        task_states: &mut [crate::state::TaskState],
        task_id: crate::types::TaskId,
    ) -> DagResult<()> {
        // Find task definition
        let task = dag.tasks.get(&task_id).expect("task should exist in DAG");

        let task_name_str = task.name.clone();
        let dag_name_str = execution.dag_name.clone();

        // Assemble task input from dependencies BEFORE mutable borrow (DES-007 Task I/O Model)
        // - Root tasks receive: _trigger_*, _dag, _ctx
        // - Dependent tasks receive: dependency outputs keyed by task name + _ctx
        let task_input = assemble_task_input(dag, task_id, task_states, execution)
            .map_err(|e| SchedulerError::input_assembly_failed(&task.name, e.to_string()))?;

        // Now get mutable task state for updates
        let task_state = task_states
            .iter_mut()
            .find(|t| t.task_id == task_id)
            .expect("task state should exist");

        // Mark as scheduled (increments current_attempt)
        mark_task_scheduled(task_state);

        // Create TaskAttempt for this dispatch
        let now = Utc::now();
        let attempt = TaskAttempt {
            id: Uuid::now_v7(),
            task_state_id: task_state.id,
            attempt: task_state.current_attempt,
            status: AttemptStatus::Dispatched,
            result: None,
            error: None,
            created_at: now,
            started_at: None,
            completed_at: None,
        };

        // Update task state to reference this attempt
        task_state.current_attempt_id = Some(attempt.id);

        // Persist both TaskAttempt and TaskState
        self.backend
            .set(TASK_ATTEMPTS_COLLECTION, &attempt.id.to_string(), &attempt)
            .await?;
        update_task_state(&self.backend, task_state).await?;

        // Create execution context with DAG payload (for rebuilding) and assembled task input
        let ctx = ExecutionContext::new(
            execution.id,
            &execution.dag_name,
            task_state.id,
            &task_state.task_name,
            attempt.id,
            task_state.current_attempt,
            task.retry_config.max_attempts,
            None, // Use executor default timeout
            CancellationToken::new(),
            execution.payload.clone(),
            task_input,
        );

        // Execute task via executor (non-blocking - just starts the task)
        // Task completion will be reported via events
        match self.executor.execute(task, ctx).await {
            Ok(()) => {
                info!(
                    task_name = %task_name_str,
                    attempt = task_state.current_attempt,
                    max_attempts = task_state.max_attempts,
                    "task scheduled"
                );
                self.metrics
                    .record_task_dispatched(&dag_name_str, &task_name_str);
            }
            Err(executor_err) => {
                error!(
                    task_name = %task_name_str,
                    attempt = task_state.current_attempt,
                    error = %executor_err,
                    "task dispatch failed"
                );
                // Failed to start task - use current attempt count
                mark_task_failed(
                    task_state,
                    format!("executor error: {}", executor_err),
                    task_state.current_attempt,
                );
                update_task_state(&self.backend, task_state).await?;
                self.metrics
                    .record_task_failed(&dag_name_str, &task_name_str);
            }
        }

        Ok(())
    }

    /// Update execution status and emit a DAG lifecycle event to the message channel.
    ///
    /// This wraps `update_execution_status` and emits the appropriate lifecycle
    /// event (`DagStarted`, `DagCompleted`, `DagFailed`) when the status changes.
    pub(crate) async fn update_status_and_emit(
        &self,
        execution: &mut DagExecution,
        new_status: DagStatus,
    ) -> DagResult<()> {
        update_execution_status(&self.backend, execution, new_status).await?;

        let event = match new_status {
            DagStatus::Running => {
                info!(
                    execution_id = %execution.id,
                    dag_name = %execution.dag_name,
                    task_count = execution.task_count,
                    "dag started"
                );
                Some(Event::DagStarted {
                    execution_id: execution.id,
                    dag_name: execution.dag_name.clone(),
                    dag_version: execution.dag_version.clone(),
                    task_count: execution.task_count,
                    payload: execution.payload.clone(),
                    timestamp: Utc::now(),
                })
            }
            DagStatus::Completed => {
                let duration = execution
                    .started_at
                    .map(|started| (Utc::now() - started).to_std().unwrap_or_default())
                    .unwrap_or_default();
                info!(
                    execution_id = %execution.id,
                    dag_name = %execution.dag_name,
                    tasks_completed = execution.tasks_completed,
                    duration_ms = duration.as_millis() as u64,
                    "dag completed"
                );
                self.metrics
                    .record_dag_completed(&execution.dag_name, duration);
                Some(Event::DagCompleted {
                    execution_id: execution.id,
                    dag_name: execution.dag_name.clone(),
                    dag_version: execution.dag_version.clone(),
                    tasks_completed: execution.tasks_completed,
                    payload: execution.payload.clone(),
                    timestamp: Utc::now(),
                })
            }
            DagStatus::Failed => {
                error!(
                    execution_id = %execution.id,
                    dag_name = %execution.dag_name,
                    tasks_completed = execution.tasks_completed,
                    tasks_failed = execution.tasks_failed,
                    "dag failed"
                );
                self.metrics.record_dag_failed(&execution.dag_name);
                Some(Event::DagFailed {
                    execution_id: execution.id,
                    dag_name: execution.dag_name.clone(),
                    dag_version: execution.dag_version.clone(),
                    tasks_completed: execution.tasks_completed,
                    failed_tasks: vec![], // TODO: collect failed task names
                    payload: execution.payload.clone(),
                    timestamp: Utc::now(),
                })
            }
            _ => None,
        };

        if let Some(event) = event {
            self.send_event(event);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::{SchedulerConfig, TaskStatus};
    use crate::storage::InMemoryBackend;
    use crate::test_utils::{create_simple_dag, create_test_executor};

    #[tokio::test]
    async fn test_schedule_creates_execution() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Verify execution was created
        let execution = scheduler.get_execution(&execution_id).await.unwrap();
        assert!(execution.is_some());

        let exec = execution.unwrap();
        assert_eq!(exec.dag_name, "simple");
        assert_eq!(exec.task_count, 3); // simple DAG has 3 tasks
        assert_eq!(exec.status, DagStatus::Pending);
    }

    #[tokio::test]
    async fn test_schedule_creates_task_states() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Verify task states were created
        let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        assert_eq!(tasks.len(), 3); // simple DAG has A, B, C

        // All tasks should be pending
        for task in &tasks {
            assert_eq!(task.status, TaskStatus::Pending);
            assert_eq!(task.dag_execution_id, execution_id);
        }

        // Tasks should be sorted by name
        let names: Vec<_> = tasks.iter().map(|t| t.task_name.as_str()).collect();
        assert_eq!(names, vec!["A", "B", "C"]);
    }
}
