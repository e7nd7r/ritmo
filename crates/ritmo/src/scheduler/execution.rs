//! Execution logic for the Scheduler.
//!
//! This module contains the core execution loop and dependency resolution
//! algorithms used by the Scheduler to orchestrate DAG execution.

use std::collections::HashSet;

use chrono::Utc;
use uuid::Uuid;

use crate::dag::Dag;
use crate::storage::StorageBackend;
use crate::types::TaskId;

use super::state::{DagExecution, DagStatus, TaskState, TaskStatus};
use super::{SchedulerConfig, SchedulerError};

/// Collection name for DAG executions in storage.
pub const DAG_EXECUTIONS_COLLECTION: &str = "dag_executions";

/// Collection name for task states in storage.
pub const TASK_STATES_COLLECTION: &str = "task_states";

/// Initialize a new DAG execution with all task states.
///
/// Creates:
/// - A `DagExecution` record in `Pending` status
/// - A `TaskState` record for each task in `Pending` status
///
/// All records are created atomically in a single transaction.
///
/// # Arguments
///
/// * `backend` - Storage backend for persistence
/// * `dag` - The DAG to execute
/// * `config` - Scheduler configuration
///
/// # Returns
///
/// The created `DagExecution` record.
pub async fn initialize_execution<B: StorageBackend>(
    backend: &B,
    dag: &Dag,
    config: &SchedulerConfig,
) -> Result<DagExecution, SchedulerError> {
    let execution_id = Uuid::now_v7();
    let now = Utc::now();

    let execution = DagExecution {
        id: execution_id,
        dag_name: dag.name.clone(),
        dag_version: dag.version.clone(),
        status: DagStatus::Pending,
        task_count: dag.tasks.len(),
        tasks_completed: 0,
        tasks_failed: 0,
        attempt: 1,
        max_attempts: config.dag_retry.max_attempts.max(dag.max_attempts),
        payload: serde_json::json!({}),
        created_at: now,
        started_at: None,
        completed_at: None,
    };

    // Create task states for each task in the DAG
    let task_states: Vec<TaskState> = dag
        .tasks
        .values()
        .map(|task| TaskState {
            id: Uuid::now_v7(),
            dag_execution_id: execution_id,
            task_id: task.id,
            task_name: task.name.clone(),
            status: TaskStatus::Pending,
            is_rollback: task.rollback_for.is_some(),
            rollback_for: task.rollback_for.clone(),
            payload: task.payload.clone(),
            result: None,
            error: None,
            attempt: 0,
            max_attempts: task.retry_config.max_attempts,
            created_at: now,
            started_at: None,
            completed_at: None,
        })
        .collect();

    // Store execution and all task states in a transaction
    backend
        .transaction(|mut tx| {
            let execution = execution.clone();
            let task_states = task_states.clone();

            Box::pin(async move {
                // Store the execution
                tx.set(
                    DAG_EXECUTIONS_COLLECTION,
                    &execution.id.to_string(),
                    &execution,
                )
                .await?;

                // Store all task states
                for task_state in &task_states {
                    tx.set(
                        TASK_STATES_COLLECTION,
                        &task_state.storage_key(),
                        task_state,
                    )
                    .await?;
                }

                Ok(())
            })
        })
        .await?;

    Ok(execution)
}

/// Load all task states for a DAG execution.
///
/// # Arguments
///
/// * `backend` - Storage backend
/// * `execution_id` - The execution to load states for
/// * `dag` - The DAG definition (for task IDs)
///
/// # Returns
///
/// Vector of task states, or empty if none found.
pub async fn load_task_states<B: StorageBackend>(
    backend: &B,
    execution_id: Uuid,
    dag: &Dag,
) -> Result<Vec<TaskState>, SchedulerError> {
    let mut states = Vec::with_capacity(dag.tasks.len());

    for task in dag.tasks.values() {
        let key = format!("{}:{}", execution_id, task.id.0);
        if let Some(state) = backend
            .get::<TaskState>(TASK_STATES_COLLECTION, &key)
            .await?
        {
            states.push(state);
        }
    }

    Ok(states)
}

/// Find tasks that are ready to execute.
///
/// A task is ready when:
/// - Its status is `Pending` or `Failed` (and can be retried)
/// - All dependencies have status `Completed`
/// - It is not a rollback task (during normal execution)
///
/// # Arguments
///
/// * `dag` - The DAG definition
/// * `task_states` - Current state of all tasks
///
/// # Returns
///
/// Task IDs that are ready for execution.
pub fn find_ready_tasks(dag: &Dag, task_states: &[TaskState]) -> Vec<TaskId> {
    // Build set of completed task IDs
    let completed: HashSet<TaskId> = task_states
        .iter()
        .filter(|t| t.status == TaskStatus::Completed)
        .map(|t| t.task_id)
        .collect();

    // Build set of running task IDs (to exclude from ready)
    let running: HashSet<TaskId> = task_states
        .iter()
        .filter(|t| t.status == TaskStatus::Running)
        .map(|t| t.task_id)
        .collect();

    // Find ready tasks
    task_states
        .iter()
        .filter(|state| {
            // Skip running tasks
            if running.contains(&state.task_id) {
                return false;
            }

            // Skip rollback tasks during normal execution
            if state.is_rollback {
                return false;
            }

            // Check if task can run
            let can_run = match state.status {
                TaskStatus::Pending => true,
                TaskStatus::Failed => state.can_retry(),
                _ => false,
            };

            if !can_run {
                return false;
            }

            // Check dependencies
            let task = match dag.tasks.get(&state.task_id) {
                Some(t) => t,
                None => return false,
            };

            task.depends_on.iter().all(|dep| completed.contains(dep))
        })
        .map(|state| state.task_id)
        .collect()
}

/// Determine the execution status based on task states.
///
/// Returns:
/// - `Some(DagStatus::Completed)` if all tasks completed
/// - `Some(DagStatus::Failed)` if any task failed and can't be retried
/// - `None` if execution should continue
pub fn check_execution_status(dag: &Dag, task_states: &[TaskState]) -> Option<DagStatus> {
    let non_rollback_count = dag
        .tasks
        .values()
        .filter(|t| t.rollback_for.is_none())
        .count();

    let completed_count = task_states
        .iter()
        .filter(|t| !t.is_rollback && t.status == TaskStatus::Completed)
        .count();

    let failed_count = task_states
        .iter()
        .filter(|t| !t.is_rollback && t.status == TaskStatus::Failed && !t.can_retry())
        .count();

    if completed_count == non_rollback_count {
        Some(DagStatus::Completed)
    } else if failed_count > 0 {
        Some(DagStatus::Failed)
    } else {
        None
    }
}

/// Update a DAG execution's status in storage.
pub async fn update_execution_status<B: StorageBackend>(
    backend: &B,
    execution: &mut DagExecution,
    status: DagStatus,
) -> Result<(), SchedulerError> {
    execution.status = status;

    if status == DagStatus::Running && execution.started_at.is_none() {
        execution.started_at = Some(Utc::now());
    }

    if status.is_terminal() {
        execution.completed_at = Some(Utc::now());
    }

    backend
        .set(
            DAG_EXECUTIONS_COLLECTION,
            &execution.id.to_string(),
            execution,
        )
        .await?;

    Ok(())
}

/// Update a task state in storage.
pub async fn update_task_state<B: StorageBackend>(
    backend: &B,
    task_state: &TaskState,
) -> Result<(), SchedulerError> {
    backend
        .set(
            TASK_STATES_COLLECTION,
            &task_state.storage_key(),
            task_state,
        )
        .await?;
    Ok(())
}

/// Mark a task as running.
pub fn mark_task_running(task_state: &mut TaskState) {
    task_state.status = TaskStatus::Running;
    task_state.attempt += 1;
    task_state.started_at = Some(Utc::now());
}

/// Mark a task as completed with a result.
pub fn mark_task_completed(task_state: &mut TaskState, result: serde_json::Value) {
    task_state.status = TaskStatus::Completed;
    task_state.result = Some(result);
    task_state.completed_at = Some(Utc::now());
}

/// Mark a task as failed with an error.
pub fn mark_task_failed(task_state: &mut TaskState, error: String) {
    task_state.status = TaskStatus::Failed;
    task_state.error = Some(error);
    task_state.completed_at = Some(Utc::now());
}

/// Update execution progress counters.
pub fn update_execution_progress(execution: &mut DagExecution, task_states: &[TaskState]) {
    execution.tasks_completed = task_states
        .iter()
        .filter(|t| !t.is_rollback && t.status == TaskStatus::Completed)
        .count();

    execution.tasks_failed = task_states
        .iter()
        .filter(|t| !t.is_rollback && t.status == TaskStatus::Failed)
        .count();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::Task;
    use crate::storage::InMemoryBackend;
    use crate::test_utils::{
        create_chain_dag, create_complex_dag, create_diamond_dag, create_fanin_dag,
        create_fanout_dag, create_parallel_branches_dag, create_simple_dag, dummy_executor,
        get_task_id, is_task_ready,
    };
    use crate::types::RetryConfig;
    use serde_json::json;

    fn create_test_task_states(dag: &Dag, execution_id: Uuid) -> Vec<TaskState> {
        dag.tasks
            .values()
            .map(|task| TaskState {
                id: Uuid::now_v7(),
                dag_execution_id: execution_id,
                task_id: task.id,
                task_name: task.name.clone(),
                status: TaskStatus::Pending,
                is_rollback: task.rollback_for.is_some(),
                rollback_for: task.rollback_for.clone(),
                payload: task.payload.clone(),
                result: None,
                error: None,
                attempt: 0,
                max_attempts: task.retry_config.max_attempts,
                created_at: Utc::now(),
                started_at: None,
                completed_at: None,
            })
            .collect()
    }

    /// Helper to set task status by name
    fn set_task_status(task_states: &mut [TaskState], dag: &Dag, name: &str, status: TaskStatus) {
        let id = get_task_id(dag, name);
        for state in task_states.iter_mut() {
            if state.task_id == id {
                state.status = status;
                return;
            }
        }
        panic!("Task state for {} not found", name);
    }

    /// Helper to set a task as failed with specific retry configuration
    fn set_task_failed(
        task_states: &mut [TaskState],
        dag: &Dag,
        name: &str,
        attempt: u32,
        max_attempts: u32,
    ) {
        let id = get_task_id(dag, name);
        for state in task_states.iter_mut() {
            if state.task_id == id {
                state.status = TaskStatus::Failed;
                state.attempt = attempt;
                state.max_attempts = max_attempts;
                return;
            }
        }
        panic!("Task state for {} not found", name);
    }

    // ========================================================================
    // find_ready_tasks tests (using simple DAG: A -> B, C)
    // ========================================================================

    #[test]
    fn test_find_ready_tasks_initial_state() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);

        let ready = find_ready_tasks(&dag, &task_states);

        // Only A should be ready (no dependencies)
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "A"));
    }

    #[test]
    fn test_find_ready_tasks_after_completion() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        let ready = find_ready_tasks(&dag, &task_states);

        // Both B and C should now be ready
        assert_eq!(ready.len(), 2);
        assert!(is_task_ready(&ready, &dag, "B"));
        assert!(is_task_ready(&ready, &dag, "C"));
    }

    #[test]
    fn test_find_ready_tasks_excludes_running() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Running);
        let ready = find_ready_tasks(&dag, &task_states);

        // No tasks should be ready (A is running, others depend on it)
        assert!(ready.is_empty());
    }

    #[test]
    fn test_find_ready_tasks_retryable_failed() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as failed but retryable
        set_task_failed(&mut task_states, &dag, "A", 1, 3);
        let ready = find_ready_tasks(&dag, &task_states);

        // A should be ready for retry
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "A"));
    }

    #[test]
    fn test_find_ready_tasks_non_retryable_failed() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as failed with no retries left
        set_task_failed(&mut task_states, &dag, "A", 3, 3);
        let ready = find_ready_tasks(&dag, &task_states);

        // No tasks should be ready
        assert!(ready.is_empty());
    }

    // ========================================================================
    // check_execution_status tests
    // ========================================================================

    #[test]
    fn test_check_execution_status_in_progress() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);

        let status = check_execution_status(&dag, &task_states);

        // Should be None (still in progress)
        assert!(status.is_none());
    }

    #[test]
    fn test_check_execution_status_completed() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark all tasks as completed
        for state in &mut task_states {
            state.status = TaskStatus::Completed;
        }

        let status = check_execution_status(&dag, &task_states);
        assert_eq!(status, Some(DagStatus::Completed));
    }

    #[test]
    fn test_check_execution_status_failed() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as failed with no retries
        set_task_failed(&mut task_states, &dag, "A", 3, 3);
        let status = check_execution_status(&dag, &task_states);

        assert_eq!(status, Some(DagStatus::Failed));
    }

    #[test]
    fn test_check_execution_status_failed_but_retryable() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as failed but still retryable
        set_task_failed(&mut task_states, &dag, "A", 1, 3);
        let status = check_execution_status(&dag, &task_states);

        // Should be None because task can still be retried
        assert!(status.is_none());
    }

    // ========================================================================
    // initialize_execution tests
    // ========================================================================

    #[tokio::test]
    async fn test_initialize_execution() {
        let backend = InMemoryBackend::new();
        let dag = create_simple_dag();
        let config = SchedulerConfig::default();

        let execution = initialize_execution(&backend, &dag, &config).await.unwrap();

        assert_eq!(execution.dag_name, "simple");
        assert_eq!(execution.dag_version, "1.0");
        assert_eq!(execution.status, DagStatus::Pending);
        assert_eq!(execution.task_count, 3);
        assert_eq!(execution.tasks_completed, 0);
        assert_eq!(execution.attempt, 1);

        // Verify task states were created
        let task_states = load_task_states(&backend, execution.id, &dag)
            .await
            .unwrap();
        assert_eq!(task_states.len(), 3);

        for state in &task_states {
            assert_eq!(state.dag_execution_id, execution.id);
            assert_eq!(state.status, TaskStatus::Pending);
            assert_eq!(state.attempt, 0);
        }
    }

    // ========================================================================
    // Helper function tests
    // ========================================================================

    #[test]
    fn test_mark_task_running() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        mark_task_running(&mut task_states[0]);

        assert_eq!(task_states[0].status, TaskStatus::Running);
        assert_eq!(task_states[0].attempt, 1);
        assert!(task_states[0].started_at.is_some());
    }

    #[test]
    fn test_mark_task_completed() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        let result = json!({"key": "value"});
        mark_task_completed(&mut task_states[0], result.clone());

        assert_eq!(task_states[0].status, TaskStatus::Completed);
        assert_eq!(task_states[0].result, Some(result));
        assert!(task_states[0].completed_at.is_some());
    }

    #[test]
    fn test_mark_task_failed() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        mark_task_failed(&mut task_states[0], "Connection refused".to_string());

        assert_eq!(task_states[0].status, TaskStatus::Failed);
        assert_eq!(task_states[0].error, Some("Connection refused".to_string()));
        assert!(task_states[0].completed_at.is_some());
    }

    #[test]
    fn test_update_execution_progress() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark some tasks as completed/failed
        task_states[0].status = TaskStatus::Completed;
        task_states[1].status = TaskStatus::Failed;

        let mut execution = DagExecution {
            id: execution_id,
            dag_name: "test".to_string(),
            dag_version: "1.0".to_string(),
            status: DagStatus::Running,
            task_count: 3,
            tasks_completed: 0,
            tasks_failed: 0,
            attempt: 1,
            max_attempts: 1,
            payload: json!({}),
            created_at: Utc::now(),
            started_at: None,
            completed_at: None,
        };

        update_execution_progress(&mut execution, &task_states);

        assert_eq!(execution.tasks_completed, 1);
        assert_eq!(execution.tasks_failed, 1);
    }

    // ========================================================================
    // Complex DAG topology tests
    // ========================================================================

    // ------------------------------------------------------------------------
    // Diamond DAG tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_diamond_initial_ready() {
        let dag = create_diamond_dag();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);

        let ready = find_ready_tasks(&dag, &task_states);

        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "A"));
    }

    #[test]
    fn test_diamond_after_a_completes() {
        let dag = create_diamond_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        let ready = find_ready_tasks(&dag, &task_states);

        assert_eq!(ready.len(), 2);
        assert!(is_task_ready(&ready, &dag, "B"));
        assert!(is_task_ready(&ready, &dag, "C"));
    }

    #[test]
    fn test_diamond_d_waits_for_both() {
        let dag = create_diamond_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // A completed, B completed, C still pending
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);

        let ready = find_ready_tasks(&dag, &task_states);

        // D should NOT be ready (waiting for C)
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "C"));
        assert!(!is_task_ready(&ready, &dag, "D"));
    }

    #[test]
    fn test_diamond_d_ready_when_both_complete() {
        let dag = create_diamond_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Completed);

        let ready = find_ready_tasks(&dag, &task_states);

        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "D"));
    }

    #[test]
    fn test_diamond_status_completed() {
        let dag = create_diamond_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        for state in &mut task_states {
            state.status = TaskStatus::Completed;
        }

        let status = check_execution_status(&dag, &task_states);
        assert_eq!(status, Some(DagStatus::Completed));
    }

    #[test]
    fn test_diamond_failure_propagation() {
        let dag = create_diamond_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // A completed, B failed (no retries), C still pending
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_failed(&mut task_states, &dag, "B", 1, 1);

        let status = check_execution_status(&dag, &task_states);
        assert_eq!(status, Some(DagStatus::Failed));
    }

    // ------------------------------------------------------------------------
    // Fan-out DAG tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_fanout_initial_ready() {
        let dag = create_fanout_dag();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);

        let ready = find_ready_tasks(&dag, &task_states);

        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "A"));
    }

    #[test]
    fn test_fanout_all_children_ready() {
        let dag = create_fanout_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        let ready = find_ready_tasks(&dag, &task_states);

        assert_eq!(ready.len(), 5);
        for name in ["B", "C", "D", "E", "F"] {
            assert!(
                is_task_ready(&ready, &dag, name),
                "{} should be ready",
                name
            );
        }
    }

    #[test]
    fn test_fanout_partial_completion() {
        let dag = create_fanout_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Running);

        let ready = find_ready_tasks(&dag, &task_states);

        // D, E, F should be ready; B completed, C running
        assert_eq!(ready.len(), 3);
        assert!(!is_task_ready(&ready, &dag, "B")); // Completed
        assert!(!is_task_ready(&ready, &dag, "C")); // Running
    }

    // ------------------------------------------------------------------------
    // Fan-in DAG tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_fanin_initial_ready() {
        let dag = create_fanin_dag();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);

        let ready = find_ready_tasks(&dag, &task_states);

        // All root tasks should be ready
        assert_eq!(ready.len(), 5);
        for name in ["A", "B", "C", "D", "E"] {
            assert!(is_task_ready(&ready, &dag, name));
        }
        assert!(!is_task_ready(&ready, &dag, "F"));
    }

    #[test]
    fn test_fanin_f_waits_for_all() {
        let dag = create_fanin_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Complete A, B, C, D but not E
        for name in ["A", "B", "C", "D"] {
            set_task_status(&mut task_states, &dag, name, TaskStatus::Completed);
        }

        let ready = find_ready_tasks(&dag, &task_states);

        // Only E should be ready, F still waiting
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "E"));
        assert!(!is_task_ready(&ready, &dag, "F"));
    }

    #[test]
    fn test_fanin_f_ready_when_all_complete() {
        let dag = create_fanin_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        for name in ["A", "B", "C", "D", "E"] {
            set_task_status(&mut task_states, &dag, name, TaskStatus::Completed);
        }

        let ready = find_ready_tasks(&dag, &task_states);

        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "F"));
    }

    // ------------------------------------------------------------------------
    // Chain DAG tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_chain_sequential_execution() {
        let dag = create_chain_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Initial: only A is ready
        let ready = find_ready_tasks(&dag, &task_states);
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "A"));

        // After A: only B is ready
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        let ready = find_ready_tasks(&dag, &task_states);
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "B"));

        // After A, B: only C is ready
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        let ready = find_ready_tasks(&dag, &task_states);
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "C"));

        // After A, B, C: only D is ready
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Completed);
        let ready = find_ready_tasks(&dag, &task_states);
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "D"));

        // After A, B, C, D: only E is ready
        set_task_status(&mut task_states, &dag, "D", TaskStatus::Completed);
        let ready = find_ready_tasks(&dag, &task_states);
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "E"));
    }

    #[test]
    fn test_chain_blocks_on_failure() {
        let dag = create_chain_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        // B fails with no retries
        set_task_failed(&mut task_states, &dag, "B", 1, 1);

        let ready = find_ready_tasks(&dag, &task_states);
        assert!(ready.is_empty()); // Nothing ready, B failed

        let status = check_execution_status(&dag, &task_states);
        assert_eq!(status, Some(DagStatus::Failed));
    }

    // ------------------------------------------------------------------------
    // Parallel branches DAG tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_parallel_branches_initial() {
        let dag = create_parallel_branches_dag();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);

        let ready = find_ready_tasks(&dag, &task_states);

        // A and D are both roots
        assert_eq!(ready.len(), 2);
        assert!(is_task_ready(&ready, &dag, "A"));
        assert!(is_task_ready(&ready, &dag, "D"));
    }

    #[test]
    fn test_parallel_branches_independent() {
        let dag = create_parallel_branches_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Complete only branch 1
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Completed);

        let ready = find_ready_tasks(&dag, &task_states);

        // D should still be ready (branches are independent)
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "D"));

        // Status should be in progress (branch 2 not complete)
        let status = check_execution_status(&dag, &task_states);
        assert!(status.is_none());
    }

    #[test]
    fn test_parallel_branches_both_complete() {
        let dag = create_parallel_branches_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        for state in &mut task_states {
            state.status = TaskStatus::Completed;
        }

        let status = check_execution_status(&dag, &task_states);
        assert_eq!(status, Some(DagStatus::Completed));
    }

    // ------------------------------------------------------------------------
    // Complex DAG tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_complex_dag_initial() {
        let dag = create_complex_dag();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);

        let ready = find_ready_tasks(&dag, &task_states);

        // A and B are independent roots
        assert_eq!(ready.len(), 2);
        assert!(is_task_ready(&ready, &dag, "A"));
        assert!(is_task_ready(&ready, &dag, "B"));
    }

    #[test]
    fn test_complex_dag_c_needs_both() {
        let dag = create_complex_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Only A complete
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        let ready = find_ready_tasks(&dag, &task_states);

        // B ready, C not ready (needs B too)
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "B"));
        assert!(!is_task_ready(&ready, &dag, "C"));
    }

    #[test]
    fn test_complex_dag_c_ready() {
        let dag = create_complex_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);

        let ready = find_ready_tasks(&dag, &task_states);

        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "C"));
    }

    #[test]
    fn test_complex_dag_de_parallel() {
        let dag = create_complex_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Completed);

        let ready = find_ready_tasks(&dag, &task_states);

        // D and E can run in parallel
        assert_eq!(ready.len(), 2);
        assert!(is_task_ready(&ready, &dag, "D"));
        assert!(is_task_ready(&ready, &dag, "E"));
    }

    #[test]
    fn test_complex_dag_f_waits_for_de() {
        let dag = create_complex_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "D", TaskStatus::Completed);
        // E still pending

        let ready = find_ready_tasks(&dag, &task_states);

        // Only E ready, F waiting
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "E"));
        assert!(!is_task_ready(&ready, &dag, "F"));
    }

    #[test]
    fn test_complex_dag_full_execution() {
        let dag = create_complex_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        for state in &mut task_states {
            state.status = TaskStatus::Completed;
        }

        let ready = find_ready_tasks(&dag, &task_states);
        assert!(ready.is_empty());

        let status = check_execution_status(&dag, &task_states);
        assert_eq!(status, Some(DagStatus::Completed));
    }

    // ------------------------------------------------------------------------
    // Retry scenarios with complex DAGs
    // ------------------------------------------------------------------------

    #[test]
    fn test_diamond_retry_middle_task() {
        let dag = create_diamond_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        // B failed but can retry
        set_task_failed(&mut task_states, &dag, "B", 1, 3);

        let ready = find_ready_tasks(&dag, &task_states);

        // B should be ready for retry, C should also be ready
        assert_eq!(ready.len(), 2);
        assert!(is_task_ready(&ready, &dag, "B"));
        assert!(is_task_ready(&ready, &dag, "C"));

        // Status should still be in progress
        let status = check_execution_status(&dag, &task_states);
        assert!(status.is_none());
    }

    #[test]
    fn test_fanout_multiple_failures() {
        let dag = create_fanout_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        // B and C fail, D completes
        set_task_failed(&mut task_states, &dag, "B", 1, 1);
        set_task_failed(&mut task_states, &dag, "C", 1, 1);
        set_task_status(&mut task_states, &dag, "D", TaskStatus::Completed);

        let status = check_execution_status(&dag, &task_states);
        assert_eq!(status, Some(DagStatus::Failed));
    }

    // ------------------------------------------------------------------------
    // Rollback task exclusion tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_rollback_tasks_excluded() {
        let mut dag = Dag::new("with_rollback").with_version("1.0");

        let task_a = Task::new("A", json!({}), RetryConfig::default(), None, dummy_executor);
        dag.add_task(task_a);

        // B is a rollback task for A (using static str as required by Task::new)
        let task_b = Task::new(
            "B_rollback",
            json!({}),
            RetryConfig::default(),
            Some("A"),
            dummy_executor,
        );
        dag.add_task(task_b);

        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);

        let ready = find_ready_tasks(&dag, &task_states);

        // Only A should be ready, B_rollback should be excluded
        assert_eq!(ready.len(), 1);
        assert!(is_task_ready(&ready, &dag, "A"));
    }

    #[test]
    fn test_rollback_excluded_from_completion_count() {
        let mut dag = Dag::new("with_rollback").with_version("1.0");

        let task_a = Task::new("A", json!({}), RetryConfig::default(), None, dummy_executor);
        dag.add_task(task_a);

        // B is a rollback task for A (using static str as required by Task::new)
        let task_b = Task::new(
            "B_rollback",
            json!({}),
            RetryConfig::default(),
            Some("A"),
            dummy_executor,
        );
        dag.add_task(task_b);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Complete only A
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);

        // DAG should be completed (rollback task doesn't count)
        let status = check_execution_status(&dag, &task_states);
        assert_eq!(status, Some(DagStatus::Completed));
    }
}
