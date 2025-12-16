//! DAG-level retry and rollback coordination.
//!
//! This module contains functions for handling DAG failures, including
//! determining whether to retry, finding rollback tasks, and coordinating
//! the rollback process.

use crate::dag::Dag;
use crate::types::TaskId;

use crate::state::{DagExecution, TaskState, TaskStatus};

/// Result of handling a DAG failure.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)] // Used in Phase 4 (DAG-level rollback)
pub enum FailureAction {
    /// DAG should be retried after rollback completes.
    Retry,
    /// DAG has exhausted retries, mark as failed.
    Fail,
}

/// Handle a DAG failure by determining the appropriate action.
///
/// Returns:
/// - `FailureAction::Retry` if the DAG can be retried (has attempts remaining)
/// - `FailureAction::Fail` if the DAG has exhausted all retry attempts
///
/// # Arguments
///
/// * `execution` - The current DAG execution state
///
/// # Example
///
/// ```ignore
/// let action = handle_dag_failure(&execution);
/// match action {
///     FailureAction::Retry => {
///         // Run rollback tasks, then reset and retry
///     }
///     FailureAction::Fail => {
///         // Mark DAG as permanently failed
///     }
/// }
/// ```
#[allow(dead_code)] // Used in Phase 4 (DAG-level rollback)
pub fn handle_dag_failure(execution: &DagExecution) -> FailureAction {
    if execution.can_retry() {
        FailureAction::Retry
    } else {
        FailureAction::Fail
    }
}

/// Find the rollback task for a specific forward task.
///
/// This is used for task-level rollback before retry.
///
/// # Arguments
///
/// * `dag` - The DAG definition
/// * `task_name` - Name of the forward task
///
/// # Returns
///
/// The TaskId of the rollback task, or None if the task has no rollback.
pub fn find_rollback_task_for(dag: &Dag, task_name: &str) -> Option<TaskId> {
    // Find the forward task
    let forward_task = dag.tasks.values().find(|t| t.name == task_name)?;

    // Get the rollback task name
    let rollback_name = forward_task.rollback_task.as_ref()?;

    // Find the rollback task by name
    dag.tasks
        .iter()
        .find(|(_, t)| &t.name == rollback_name && t.is_rollback)
        .map(|(id, _)| *id)
}

/// Check if a task needs rollback before retry.
///
/// A task needs rollback before retry if:
/// - It has a rollback task defined, AND
/// - It is NOT idempotent, OR it has `rollback_on_retry = true`
///
/// # Arguments
///
/// * `dag` - The DAG definition
/// * `task_id` - The task ID to check
///
/// # Returns
///
/// `true` if the task should run its rollback before retrying.
pub fn needs_rollback_before_retry(dag: &Dag, task_id: TaskId) -> bool {
    let Some(task) = dag.tasks.get(&task_id) else {
        return false;
    };

    // Must have a rollback task defined
    if task.rollback_task.is_none() {
        return false;
    }

    // Non-idempotent tasks always need rollback before retry
    // Idempotent tasks only need rollback if rollback_on_retry is set
    !task.is_idempotent || task.rollback_on_retry
}

/// Find rollback tasks that should be executed for completed forward tasks.
///
/// Returns rollback task IDs in reverse completion order of their forward tasks.
/// Only returns rollback tasks for forward tasks that:
/// - Have completed successfully
/// - Have a corresponding rollback task defined
///
/// # Arguments
///
/// * `dag` - The DAG definition
/// * `task_states` - Current state of all tasks
///
/// # Returns
///
/// Vector of (rollback_task_id, forward_task_name) pairs in execution order.
#[allow(dead_code)] // Used in Phase 4 (DAG-level rollback)
pub fn find_rollback_tasks(dag: &Dag, task_states: &[TaskState]) -> Vec<(TaskId, String)> {
    // Get completed forward tasks sorted by completion time (most recent first)
    let mut completed_tasks: Vec<&TaskState> = task_states
        .iter()
        .filter(|t| !t.is_rollback && t.status == TaskStatus::Completed)
        .collect();

    // Sort by completion time descending (most recently completed first)
    completed_tasks.sort_by(|a, b| {
        let a_time = a.completed_at.unwrap_or(a.created_at);
        let b_time = b.completed_at.unwrap_or(b.created_at);
        b_time.cmp(&a_time)
    });

    // Find rollback tasks for each completed forward task
    let mut rollback_tasks = Vec::new();

    for completed in completed_tasks {
        // Forward tasks have rollback_task pointing to their rollback task
        if let Some(rollback_name) = &completed.rollback_task {
            // Find the rollback task state by name
            if let Some(rollback_state) = task_states
                .iter()
                .find(|t| t.is_rollback && &t.task_name == rollback_name)
            {
                // Verify the rollback task exists in the DAG
                if dag.tasks.contains_key(&rollback_state.task_id) {
                    rollback_tasks.push((rollback_state.task_id, completed.task_name.clone()));
                }
            }
        }
    }

    rollback_tasks
}

/// Find rollback tasks that are ready to execute during rollback phase.
///
/// A rollback task is ready when:
/// - Its status is `Pending`
/// - Its forward task has completed (already verified when added to rollback list)
///
/// This is simpler than `find_ready_tasks` because rollback tasks don't have
/// dependencies on each other - they're executed in reverse completion order.
///
/// # Arguments
///
/// * `task_states` - Current state of all tasks
/// * `rollback_order` - Ordered list of rollback task IDs to execute
///
/// # Returns
///
/// The next rollback task ID that is ready, or None if all done.
#[allow(dead_code)] // Used in Phase 4 (DAG-level rollback)
pub fn find_next_rollback_task(
    task_states: &[TaskState],
    rollback_order: &[(TaskId, String)],
) -> Option<TaskId> {
    for (rollback_id, _forward_name) in rollback_order {
        if let Some(state) = task_states.iter().find(|t| t.task_id == *rollback_id) {
            match state.status {
                TaskStatus::Pending | TaskStatus::RetryPending => return Some(*rollback_id),
                TaskStatus::Scheduled | TaskStatus::Running => return None, // Wait for current to finish
                TaskStatus::Completed => continue, // Already done, try next
                TaskStatus::Failed | TaskStatus::Skipped => continue, // Skip failed/skipped
            }
        }
    }
    None
}

/// Check if all rollback tasks have completed.
///
/// # Arguments
///
/// * `task_states` - Current state of all tasks
/// * `rollback_order` - Ordered list of rollback task IDs that were to be executed
///
/// # Returns
///
/// `true` if all rollback tasks are in a terminal state.
#[allow(dead_code)] // Used in Phase 4 (DAG-level rollback)
pub fn is_rollback_complete(
    task_states: &[TaskState],
    rollback_order: &[(TaskId, String)],
) -> bool {
    rollback_order.iter().all(|(rollback_id, _)| {
        task_states
            .iter()
            .find(|t| t.task_id == *rollback_id)
            .is_some_and(|t| t.status.is_terminal())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::{Dag, Task};
    use crate::state::{DagExecution, DagStatus, TaskStatus};
    use crate::test_utils::{
        create_simple_dag, create_test_task_states, dummy_executor, is_task_ready, set_task_status,
    };
    use crate::types::RetryConfig;
    use chrono::Utc;
    use serde_json::json;
    use uuid::Uuid;

    use crate::orchestration::resolution::{check_execution_status, find_ready_tasks};
    use crate::orchestration::retry::{prepare_for_retry, reset_for_retry};

    // ========================================================================
    // DAG-level retry and rollback coordination tests
    // ========================================================================

    /// Create a test execution with configurable retry settings
    fn create_test_execution(attempt: u32, max_attempts: u32, status: DagStatus) -> DagExecution {
        DagExecution {
            id: Uuid::now_v7(),
            dag_name: "test".to_string(),
            dag_version: "1.0".to_string(),
            status,
            task_count: 3,
            tasks_completed: 0,
            tasks_failed: 1,
            attempt,
            max_attempts,
            payload: json!({}),
            created_at: Utc::now(),
            started_at: Some(Utc::now()),
            completed_at: None,
        }
    }

    // ------------------------------------------------------------------------
    // handle_dag_failure tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_handle_dag_failure_can_retry() {
        let execution = create_test_execution(1, 3, DagStatus::Failed);
        let action = handle_dag_failure(&execution);
        assert_eq!(action, FailureAction::Retry);
    }

    #[test]
    fn test_handle_dag_failure_exhausted_retries() {
        let execution = create_test_execution(3, 3, DagStatus::Failed);
        let action = handle_dag_failure(&execution);
        assert_eq!(action, FailureAction::Fail);
    }

    #[test]
    fn test_handle_dag_failure_single_attempt() {
        let execution = create_test_execution(1, 1, DagStatus::Failed);
        let action = handle_dag_failure(&execution);
        assert_eq!(action, FailureAction::Fail);
    }

    #[test]
    fn test_handle_dag_failure_running_status() {
        // Even with attempts remaining, can't retry if not failed
        let execution = create_test_execution(1, 3, DagStatus::Running);
        let action = handle_dag_failure(&execution);
        assert_eq!(action, FailureAction::Fail);
    }

    // ------------------------------------------------------------------------
    // find_rollback_tasks tests
    // ------------------------------------------------------------------------

    /// Create a DAG with rollback tasks:
    ///
    /// ```text
    ///      ┌───┐       ┌────────────┐
    ///      │ A │       │ A_rollback │
    ///      └─┬─┘       └────────────┘
    ///        ▼
    ///      ┌───┐       ┌────────────┐
    ///      │ B │       │ B_rollback │
    ///      └─┬─┘       └────────────┘
    ///        ▼
    ///      ┌───┐
    ///      │ C │  (no rollback)
    ///      └───┘
    /// ```
    fn create_dag_with_rollbacks() -> Dag {
        let mut dag = Dag::new("with_rollbacks").with_version("1.0");

        // Forward tasks with rollback_task pointing to their rollback
        let task_a = Task::new(
            "A",
            json!({}),
            RetryConfig::default(),
            Some("A_rollback"),
            dummy_executor,
        );
        let task_b = Task::new(
            "B",
            json!({}),
            RetryConfig::default(),
            Some("B_rollback"),
            dummy_executor,
        );
        // C has no rollback and is idempotent
        let task_c = Task::new("C", json!({}), RetryConfig::default(), None, dummy_executor)
            .with_idempotent(true);

        // Rollback tasks marked with is_rollback = true
        let rollback_a = Task::new(
            "A_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true)
        .with_idempotent(true);
        let rollback_b = Task::new(
            "B_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true)
        .with_idempotent(true);

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        dag.add_task(task_c);
        dag.add_task(rollback_a);
        dag.add_task(rollback_b);

        dag.add_dependency(id_b, id_a);

        dag
    }

    #[test]
    fn test_find_rollback_tasks_none_completed() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);

        let rollbacks = find_rollback_tasks(&dag, &task_states);
        assert!(rollbacks.is_empty());
    }

    #[test]
    fn test_find_rollback_tasks_one_completed() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as completed
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        // Set completion time
        for state in task_states.iter_mut() {
            if state.task_name == "A" {
                state.completed_at = Some(Utc::now());
            }
        }

        let rollbacks = find_rollback_tasks(&dag, &task_states);
        assert_eq!(rollbacks.len(), 1);
        assert_eq!(rollbacks[0].1, "A");
    }

    #[test]
    fn test_find_rollback_tasks_multiple_completed_reverse_order() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A completed first, then B
        let base_time = Utc::now();
        for state in task_states.iter_mut() {
            if state.task_name == "A" {
                state.status = TaskStatus::Completed;
                state.completed_at = Some(base_time - chrono::Duration::seconds(10));
            } else if state.task_name == "B" {
                state.status = TaskStatus::Completed;
                state.completed_at = Some(base_time);
            }
        }

        let rollbacks = find_rollback_tasks(&dag, &task_states);

        // Should return in reverse completion order: B_rollback first, then A_rollback
        assert_eq!(rollbacks.len(), 2);
        assert_eq!(rollbacks[0].1, "B"); // B completed last, rollback first
        assert_eq!(rollbacks[1].1, "A"); // A completed first, rollback last
    }

    #[test]
    fn test_find_rollback_tasks_no_rollback_for_task() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // C has no rollback task
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Completed);

        let rollbacks = find_rollback_tasks(&dag, &task_states);
        assert!(rollbacks.is_empty());
    }

    // ------------------------------------------------------------------------
    // find_next_rollback_task tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_find_next_rollback_task_first_pending() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Complete A and B
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);

        let rollback_order = find_rollback_tasks(&dag, &task_states);
        let next = find_next_rollback_task(&task_states, &rollback_order);

        // First rollback should be ready
        assert!(next.is_some());
    }

    #[test]
    fn test_find_next_rollback_task_running_blocks() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Complete A and B
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);

        let rollback_order = find_rollback_tasks(&dag, &task_states);

        // Mark first rollback as running
        if let Some((first_id, _)) = rollback_order.first() {
            for state in task_states.iter_mut() {
                if state.task_id == *first_id {
                    state.status = TaskStatus::Running;
                }
            }
        }

        let next = find_next_rollback_task(&task_states, &rollback_order);
        assert!(next.is_none()); // Should wait for running task
    }

    #[test]
    fn test_find_next_rollback_task_completed_skips() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Complete A and B
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);

        let rollback_order = find_rollback_tasks(&dag, &task_states);

        // Mark first rollback as completed
        if let Some((first_id, _)) = rollback_order.first() {
            for state in task_states.iter_mut() {
                if state.task_id == *first_id {
                    state.status = TaskStatus::Completed;
                }
            }
        }

        let next = find_next_rollback_task(&task_states, &rollback_order);

        // Should skip to second rollback
        if rollback_order.len() > 1 {
            assert_eq!(next, Some(rollback_order[1].0));
        }
    }

    // ------------------------------------------------------------------------
    // is_rollback_complete tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_is_rollback_complete_empty() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);

        let empty_order: Vec<(TaskId, String)> = vec![];
        assert!(is_rollback_complete(&task_states, &empty_order));
    }

    #[test]
    fn test_is_rollback_complete_all_done() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Complete forward tasks
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);

        let rollback_order = find_rollback_tasks(&dag, &task_states);

        // Mark all rollbacks as completed
        for (rollback_id, _) in &rollback_order {
            for state in task_states.iter_mut() {
                if state.task_id == *rollback_id {
                    state.status = TaskStatus::Completed;
                }
            }
        }

        assert!(is_rollback_complete(&task_states, &rollback_order));
    }

    #[test]
    fn test_is_rollback_complete_partial() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Complete forward tasks
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);

        let rollback_order = find_rollback_tasks(&dag, &task_states);

        // Only mark first rollback as completed
        if let Some((first_id, _)) = rollback_order.first() {
            for state in task_states.iter_mut() {
                if state.task_id == *first_id {
                    state.status = TaskStatus::Completed;
                }
            }
        }

        // Should not be complete if we have more than one rollback
        if rollback_order.len() > 1 {
            assert!(!is_rollback_complete(&task_states, &rollback_order));
        }
    }

    // ------------------------------------------------------------------------
    // reset_for_retry tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_reset_for_retry_clears_states() {
        let dag = create_simple_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark tasks with various states
        task_states[0].status = TaskStatus::Completed;
        task_states[0].result = Some(json!({"key": "value"}));
        task_states[0].current_attempt = 2;
        task_states[0].started_at = Some(Utc::now());
        task_states[0].completed_at = Some(Utc::now());

        task_states[1].status = TaskStatus::Failed;
        task_states[1].error = Some("Connection refused".to_string());
        task_states[1].current_attempt = 3;

        reset_for_retry(&mut task_states);

        for state in &task_states {
            assert_eq!(state.status, TaskStatus::Pending);
            assert!(state.result.is_none());
            assert!(state.error.is_none());
            assert_eq!(state.current_attempt, 0);
            assert!(state.started_at.is_none());
            assert!(state.completed_at.is_none());
        }
    }

    #[test]
    fn test_reset_for_retry_includes_rollbacks() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark rollback task as completed
        for state in task_states.iter_mut() {
            if state.is_rollback {
                state.status = TaskStatus::Completed;
                state.result = Some(json!({"rolled_back": true}));
            }
        }

        reset_for_retry(&mut task_states);

        // Rollback tasks should also be reset
        for state in &task_states {
            assert_eq!(state.status, TaskStatus::Pending);
            assert!(state.result.is_none());
        }
    }

    // ------------------------------------------------------------------------
    // prepare_for_retry tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_prepare_for_retry_success() {
        let mut execution = create_test_execution(1, 3, DagStatus::Failed);
        execution.tasks_completed = 2;
        execution.tasks_failed = 1;
        execution.started_at = Some(Utc::now());
        execution.completed_at = Some(Utc::now());

        let result = prepare_for_retry(&mut execution);

        assert!(result);
        assert_eq!(execution.attempt, 2);
        assert_eq!(execution.status, DagStatus::Pending);
        assert_eq!(execution.tasks_completed, 0);
        assert_eq!(execution.tasks_failed, 0);
        assert!(execution.started_at.is_none());
        assert!(execution.completed_at.is_none());
    }

    #[test]
    fn test_prepare_for_retry_exhausted() {
        let mut execution = create_test_execution(3, 3, DagStatus::Failed);

        let result = prepare_for_retry(&mut execution);

        assert!(!result);
        assert_eq!(execution.attempt, 3); // Unchanged
    }

    #[test]
    fn test_prepare_for_retry_not_failed() {
        let mut execution = create_test_execution(1, 3, DagStatus::Running);

        let result = prepare_for_retry(&mut execution);

        assert!(!result);
        assert_eq!(execution.status, DagStatus::Running); // Unchanged
    }

    // ------------------------------------------------------------------------
    // Integration scenario: Full retry flow
    // ------------------------------------------------------------------------

    #[test]
    fn test_full_retry_scenario() {
        // Scenario: DAG with A -> B -> C, A and B have rollbacks
        // A completes, B fails, trigger rollback and retry

        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);
        let mut execution = create_test_execution(1, 3, DagStatus::Running);

        // Step 1: A completes
        let base_time = Utc::now();
        for state in task_states.iter_mut() {
            if state.task_name == "A" {
                state.status = TaskStatus::Completed;
                state.completed_at = Some(base_time - chrono::Duration::seconds(10));
            }
        }

        // Step 2: B fails (no more task-level retries)
        for state in task_states.iter_mut() {
            if state.task_name == "B" {
                state.status = TaskStatus::Failed;
                state.current_attempt = 3;
                state.max_attempts = 3;
                state.error = Some("Connection refused".to_string());
            }
        }

        // Step 3: Check DAG status - should be RollingBack since A completed with rollback
        let status = check_execution_status(&dag, &task_states);
        assert_eq!(status, Some(DagStatus::RollingBack));

        // Step 4: Handle failure - should retry
        execution.status = DagStatus::Failed;
        let action = handle_dag_failure(&execution);
        assert_eq!(action, FailureAction::Retry);

        // Step 5: Find rollback tasks
        let rollbacks = find_rollback_tasks(&dag, &task_states);
        assert_eq!(rollbacks.len(), 1); // Only A completed and has rollback

        // Step 6: Execute rollbacks
        for (rollback_id, _) in &rollbacks {
            for state in task_states.iter_mut() {
                if state.task_id == *rollback_id {
                    state.status = TaskStatus::Completed;
                }
            }
        }

        assert!(is_rollback_complete(&task_states, &rollbacks));

        // Step 7: Prepare for retry
        let can_retry = prepare_for_retry(&mut execution);
        assert!(can_retry);
        assert_eq!(execution.attempt, 2);

        // Step 8: Reset task states
        reset_for_retry(&mut task_states);

        // Verify all tasks are pending again
        for state in &task_states {
            assert_eq!(state.status, TaskStatus::Pending);
        }

        // Verify ready tasks includes root
        let ready = find_ready_tasks(&dag, &task_states);
        assert!(is_task_ready(&ready, &dag, "A"));
    }

    // ------------------------------------------------------------------------
    // find_rollback_task_for tests (task-level rollback)
    // ------------------------------------------------------------------------

    #[test]
    fn test_find_rollback_task_for_existing() {
        let dag = create_dag_with_rollbacks();

        // Task A has rollback A_rollback
        let rollback_id = find_rollback_task_for(&dag, "A");
        assert!(rollback_id.is_some());

        // Verify it's the right task
        let rollback_task = dag.tasks.get(&rollback_id.unwrap()).unwrap();
        assert_eq!(rollback_task.name, "A_rollback");
        assert!(rollback_task.is_rollback);
    }

    #[test]
    fn test_find_rollback_task_for_no_rollback() {
        let dag = create_dag_with_rollbacks();

        // Task C has no rollback (idempotent)
        let rollback_id = find_rollback_task_for(&dag, "C");
        assert!(rollback_id.is_none());
    }

    #[test]
    fn test_find_rollback_task_for_nonexistent_task() {
        let dag = create_dag_with_rollbacks();

        // Task that doesn't exist
        let rollback_id = find_rollback_task_for(&dag, "NonExistent");
        assert!(rollback_id.is_none());
    }

    // ------------------------------------------------------------------------
    // needs_rollback_before_retry tests
    // ------------------------------------------------------------------------

    #[test]
    fn test_needs_rollback_before_retry_non_idempotent() {
        let dag = create_dag_with_rollbacks();

        // Task A is non-idempotent with rollback - needs rollback before retry
        let task_a_id = dag.tasks.iter().find(|(_, t)| t.name == "A").unwrap().0;
        assert!(needs_rollback_before_retry(&dag, *task_a_id));
    }

    #[test]
    fn test_needs_rollback_before_retry_idempotent_no_flag() {
        let dag = create_dag_with_rollbacks();

        // Task C is idempotent with no rollback - doesn't need rollback
        let task_c_id = dag.tasks.iter().find(|(_, t)| t.name == "C").unwrap().0;
        assert!(!needs_rollback_before_retry(&dag, *task_c_id));
    }

    #[test]
    fn test_needs_rollback_before_retry_idempotent_with_flag() {
        let mut dag = Dag::new("test").with_version("1.0");

        // Create idempotent task with rollback and rollback_on_retry = true
        let task = Task::new(
            "D",
            json!({}),
            RetryConfig::default(),
            Some("D_rollback"),
            dummy_executor,
        )
        .with_idempotent(true)
        .with_rollback_on_retry(true);
        let rollback = Task::new(
            "D_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true)
        .with_idempotent(true);

        let task_id = dag.add_task(task);
        dag.add_task(rollback);

        // Idempotent + rollback_on_retry = true → needs rollback
        assert!(needs_rollback_before_retry(&dag, task_id));
    }

    #[test]
    fn test_needs_rollback_before_retry_idempotent_with_rollback_no_flag() {
        let mut dag = Dag::new("test").with_version("1.0");

        // Create idempotent task with rollback but rollback_on_retry = false (default)
        let task = Task::new(
            "E",
            json!({}),
            RetryConfig::default(),
            Some("E_rollback"),
            dummy_executor,
        )
        .with_idempotent(true);
        let rollback = Task::new(
            "E_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true)
        .with_idempotent(true);

        let task_id = dag.add_task(task);
        dag.add_task(rollback);

        // Idempotent + rollback_on_retry = false → doesn't need rollback
        assert!(!needs_rollback_before_retry(&dag, task_id));
    }
}
