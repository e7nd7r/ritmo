//! State update functions for DAG execution.
//!
//! This module contains functions for updating execution and task states
//! during DAG orchestration.

use chrono::Utc;

use crate::storage::StorageBackend;

use super::initialization::DAG_EXECUTIONS_COLLECTION;
use super::initialization::TASK_STATES_COLLECTION;
use crate::scheduler::SchedulerError;
use crate::state::{DagExecution, DagStatus, TaskState, TaskStatus};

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

/// Mark a task as scheduled (dispatched to Worker, waiting for confirmation).
///
/// Called when the Scheduler dispatches a task to the Executor.
/// The task transitions to Running when TaskStarted is received.
pub fn mark_task_scheduled(task_state: &mut TaskState) {
    task_state.status = TaskStatus::Scheduled;
    task_state.current_attempt += 1;
    // Note: started_at is set when TaskStarted is received (mark_task_started)
}

/// Mark a task as started (Worker confirmed execution began).
///
/// Called when TaskStarted event is received from the Worker.
/// Transitions task from Scheduled to Running.
pub fn mark_task_started(task_state: &mut TaskState) {
    task_state.status = TaskStatus::Running;
    task_state.started_at = Some(Utc::now());
}

/// Mark a task as completed with a result.
pub fn mark_task_completed(task_state: &mut TaskState, result: serde_json::Value) {
    task_state.status = TaskStatus::Completed;
    task_state.result = Some(result);
    task_state.completed_at = Some(Utc::now());
}

/// Mark a task as failed.
///
/// Sets status to Failed and records the error message and actual attempt count
/// from the executor. This is called when `will_retry: false`, meaning the
/// executor has exhausted all retries.
pub fn mark_task_failed(task_state: &mut TaskState, error: String, attempt: u32) {
    task_state.status = TaskStatus::Failed;
    task_state.error = Some(error);
    task_state.current_attempt = attempt;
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
    use crate::state::{DagExecution, DagStatus, TaskStatus};
    use crate::test_utils::{create_simple_dag, create_test_task_states};
    use chrono::Utc;
    use serde_json::json;
    use uuid::Uuid;

    // ========================================================================
    // Helper function tests
    // ========================================================================

    #[test]
    fn test_mark_task_scheduled() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        mark_task_scheduled(&mut task_states[0]);

        assert_eq!(task_states[0].status, TaskStatus::Scheduled);
        assert_eq!(task_states[0].current_attempt, 1);
        // started_at is NOT set until TaskStarted is received
        assert!(task_states[0].started_at.is_none());
    }

    #[test]
    fn test_mark_task_started() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // First schedule the task
        mark_task_scheduled(&mut task_states[0]);
        assert_eq!(task_states[0].status, TaskStatus::Scheduled);

        // Then mark it as started
        mark_task_started(&mut task_states[0]);

        assert_eq!(task_states[0].status, TaskStatus::Running);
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

        mark_task_failed(&mut task_states[0], "Connection refused".to_string(), 3);

        assert_eq!(task_states[0].status, TaskStatus::Failed);
        assert_eq!(task_states[0].error, Some("Connection refused".to_string()));
        assert_eq!(task_states[0].current_attempt, 3);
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
}
