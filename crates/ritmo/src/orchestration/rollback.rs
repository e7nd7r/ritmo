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

/// Check if a DAG is safely retryable after rollback phase.
///
/// A DAG is safely retryable only if ALL forward tasks satisfy one of these conditions:
/// 1. The task is **idempotent** - safe to re-run anytime
/// 2. The task has been **rolled back** (its rollback task completed)
/// 3. The task **never completed** (Pending, Failed, or Skipped) AND is idempotent
///
/// # Arguments
///
/// * `dag` - The original DAG definition
/// * `task_states` - Current state of all tasks (after rollback phase)
///
/// # Returns
///
/// `true` if the DAG can be safely retried, `false` otherwise.
///
/// # Example
///
/// ```ignore
/// // After rollback completes, check if we can retry
/// if is_dag_safely_retryable(&dag, &task_states) && execution.can_retry() {
///     reset_for_retry(&mut task_states);
///     execution.status = DagStatus::Running;
/// } else {
///     execution.status = DagStatus::Failed;
/// }
/// ```
#[allow(dead_code)] // Used in Phase 4 (DAG-level rollback)
pub fn is_dag_safely_retryable(dag: &Dag, task_states: &[TaskState]) -> bool {
    for state in task_states.iter().filter(|t| !t.is_rollback) {
        let Some(task) = dag.tasks.get(&state.task_id) else {
            // Task not found in DAG - shouldn't happen, but treat as unsafe
            return false;
        };

        let is_safe = match state.status {
            // Completed non-idempotent tasks MUST have been rolled back
            TaskStatus::Completed => {
                task.is_idempotent || has_completed_rollback(dag, task_states, &task.name)
            }
            // Failed tasks are safe if idempotent (no side effects to worry about)
            // Non-idempotent failed tasks may have partial state - check if rolled back
            TaskStatus::Failed => {
                task.is_idempotent || has_completed_rollback(dag, task_states, &task.name)
            }
            // Pending/Skipped tasks never ran, always safe
            TaskStatus::Pending | TaskStatus::Skipped => true,
            // RetryPending means task will retry - safe if idempotent or rolled back
            TaskStatus::RetryPending => {
                task.is_idempotent || has_completed_rollback(dag, task_states, &task.name)
            }
            // Running/Scheduled shouldn't exist after rollback phase completes
            // Treat as unsafe since state is uncertain
            TaskStatus::Running | TaskStatus::Scheduled => false,
        };

        if !is_safe {
            return false;
        }
    }
    true
}

/// Check if a forward task has a completed rollback task.
///
/// # Arguments
///
/// * `dag` - The DAG definition
/// * `task_states` - Current state of all tasks
/// * `task_name` - Name of the forward task to check
///
/// # Returns
///
/// `true` if the task has a rollback task that completed successfully.
/// Returns `true` if the task has no rollback task defined (assumed idempotent).
fn has_completed_rollback(dag: &Dag, task_states: &[TaskState], task_name: &str) -> bool {
    // Find the forward task to get its rollback task name
    let forward_task = dag
        .tasks
        .values()
        .find(|t| t.name == task_name && !t.is_rollback);

    let Some(forward_task) = forward_task else {
        return true; // Task not found, assume safe
    };

    let Some(rollback_name) = &forward_task.rollback_task else {
        // No rollback defined - task should be idempotent (validation elsewhere)
        // For safety purposes, treat as "rolled back" since there's nothing to do
        return true;
    };

    // Find the rollback task state by name
    task_states
        .iter()
        .find(|s| s.is_rollback && &s.task_name == rollback_name)
        .is_some_and(|s| s.status == TaskStatus::Completed)
}

/// Build a rollback DAG with inverted dependencies for parallel rollback execution.
///
/// The rollback DAG inverts the dependency order:
/// - If A → B in original (B depends on A), then rollback_A → rollback_B in inverse
///   (rollback_A depends on rollback_B completing first)
///
/// Idempotent tasks without rollback are skipped - dependencies are computed transitively.
///
/// # Arguments
///
/// * `original_dag` - The original DAG definition
/// * `task_states` - Current state of all tasks
///
/// # Returns
///
/// A new DAG containing only rollback tasks with inverted dependencies.
/// Only includes rollback tasks for completed forward tasks.
///
/// # Example
///
/// ```text
/// Original:     A → B → C → D
///               (B is idempotent with no rollback)
///
/// Inverse:      rollback_D (no deps)
///               rollback_C depends on rollback_D
///               rollback_A depends on rollback_C (skips B)
/// ```
#[allow(dead_code)] // Used in Phase 4 (DAG-level rollback)
pub fn build_rollback_dag(original_dag: &Dag, task_states: &[TaskState]) -> Dag {
    use crate::dag::Task;
    use crate::EventSender;
    use crate::TaskResult;
    use futures::future::BoxFuture;
    use serde_json::json;
    use std::collections::{HashMap, HashSet, VecDeque};

    fn dummy_executor(_: EventSender) -> BoxFuture<'static, TaskResult<serde_json::Value>> {
        Box::pin(async { Ok(json!({})) })
    }

    let mut rollback_dag =
        Dag::new(format!("{}_rollback", original_dag.name)).with_version(&original_dag.version);

    // Find completed forward tasks that have rollback tasks defined
    let completed_with_rollback: Vec<_> = task_states
        .iter()
        .filter(|state| !state.is_rollback && state.status == TaskStatus::Completed)
        .filter_map(|state| {
            let forward_task = original_dag.tasks.get(&state.task_id)?;
            let rollback_name = state.rollback_task.as_ref()?;
            let rollback_task = original_dag
                .tasks
                .values()
                .find(|t| &t.name == rollback_name && t.is_rollback)?;
            Some((forward_task.id, rollback_task))
        })
        .collect();

    // Create a set of forward task IDs that have rollback
    let has_rollback: HashSet<TaskId> = completed_with_rollback
        .iter()
        .map(|(forward_id, _)| *forward_id)
        .collect();

    // Create a map from forward task ID to rollback task ID
    let forward_to_rollback: HashMap<TaskId, TaskId> = completed_with_rollback
        .iter()
        .map(|(forward_id, rollback)| (*forward_id, rollback.id))
        .collect();

    // Helper: find all forward tasks that transitively depend on a given task
    // and have rollback tasks (skipping those without)
    let find_transitive_dependents_with_rollback = |start_id: TaskId| -> Vec<TaskId> {
        let mut result = Vec::new();
        let mut visited = HashSet::new();
        let mut queue = VecDeque::new();

        // Find immediate dependents
        for task in original_dag.tasks.values() {
            if task.depends_on.contains(&start_id) {
                queue.push_back(task.id);
            }
        }

        while let Some(task_id) = queue.pop_front() {
            if visited.contains(&task_id) {
                continue;
            }
            visited.insert(task_id);

            if has_rollback.contains(&task_id) {
                // This task has rollback - add it as a dependency
                if let Some(&rollback_id) = forward_to_rollback.get(&task_id) {
                    result.push(rollback_id);
                }
            } else {
                // This task has no rollback - continue searching through its dependents
                for task in original_dag.tasks.values() {
                    if task.depends_on.contains(&task_id) {
                        queue.push_back(task.id);
                    }
                }
            }
        }

        result
    };

    // Add rollback tasks with inverted dependencies
    for (forward_id, rollback_task) in &completed_with_rollback {
        // Create a structural copy of the rollback task
        let mut rollback_copy = Task::new(
            &rollback_task.name,
            rollback_task.payload.clone(),
            rollback_task.retry_config.clone(),
            None,
            dummy_executor,
        )
        .with_idempotent(true)
        .with_rollback(true);

        rollback_copy.id = rollback_task.id;

        // Invert dependencies: rollback_A depends on rollback tasks of all tasks
        // that transitively depend on A (skipping tasks without rollback)
        rollback_copy.depends_on = find_transitive_dependents_with_rollback(*forward_id);

        rollback_dag.tasks.insert(rollback_task.id, rollback_copy);
    }

    rollback_dag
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
    fn test_reset_for_retry_preserves_rollback_states() {
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark forward tasks as various states
        for state in task_states.iter_mut() {
            if !state.is_rollback {
                state.status = TaskStatus::Completed;
                state.result = Some(json!({"done": true}));
                state.current_attempt = 2;
            }
        }

        // Mark rollback tasks as completed
        for state in task_states.iter_mut() {
            if state.is_rollback {
                state.status = TaskStatus::Completed;
                state.result = Some(json!({"rolled_back": true}));
            }
        }

        reset_for_retry(&mut task_states);

        // Forward tasks should be reset
        for state in &task_states {
            if !state.is_rollback {
                assert_eq!(state.status, TaskStatus::Pending);
                assert!(state.result.is_none());
                assert_eq!(state.current_attempt, 0);
            }
        }

        // Rollback tasks should be PRESERVED (not reset)
        for state in &task_states {
            if state.is_rollback {
                assert_eq!(
                    state.status,
                    TaskStatus::Completed,
                    "Rollback task '{}' should preserve Completed status",
                    state.task_name
                );
                assert_eq!(state.result, Some(json!({"rolled_back": true})));
            }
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

        // Verify forward tasks are pending again
        for state in &task_states {
            if !state.is_rollback {
                assert_eq!(
                    state.status,
                    TaskStatus::Pending,
                    "Forward task '{}' should be Pending",
                    state.task_name
                );
            } else {
                // Rollback tasks preserve their state (Completed stays Completed)
                // A_rollback was executed and completed, so it should stay Completed
                if state.task_name == "A_rollback" {
                    assert_eq!(
                        state.status,
                        TaskStatus::Completed,
                        "Rollback task '{}' should preserve Completed status",
                        state.task_name
                    );
                }
                // B_rollback was never executed (B failed, wasn't completed), so stays Pending
            }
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

    // ========================================================================
    // build_rollback_dag tests
    // ========================================================================

    #[test]
    fn test_build_rollback_dag_simple_chain() {
        // A → B → C (all have rollbacks)
        // Inverse: rollback_C (no deps), rollback_B (depends on rollback_C),
        //          rollback_A (depends on rollback_B)
        let mut dag = Dag::new("test").with_version("1.0");

        let task_a = Task::new(
            "A",
            json!({}),
            RetryConfig::default(),
            Some("A_rollback"),
            dummy_executor,
        );
        let rollback_a = Task::new(
            "A_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_b = Task::new(
            "B",
            json!({}),
            RetryConfig::default(),
            Some("B_rollback"),
            dummy_executor,
        );
        let rollback_b = Task::new(
            "B_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_c = Task::new(
            "C",
            json!({}),
            RetryConfig::default(),
            Some("C_rollback"),
            dummy_executor,
        );
        let rollback_c = Task::new(
            "C_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);

        let id_a = dag.add_task(task_a);
        let id_ra = dag.add_task(rollback_a);
        let id_b = dag.add_task(task_b);
        let id_rb = dag.add_task(rollback_b);
        let id_c = dag.add_task(task_c);
        let id_rc = dag.add_task(rollback_c);

        dag.add_dependency(id_b, id_a); // B depends on A
        dag.add_dependency(id_c, id_b); // C depends on B

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark all forward tasks as completed
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Completed);

        let rollback_dag = build_rollback_dag(&dag, &task_states);

        // Should have 3 rollback tasks
        assert_eq!(rollback_dag.tasks.len(), 3);

        // rollback_C should have no dependencies (leaf in original)
        let rc = rollback_dag.tasks.get(&id_rc).unwrap();
        assert!(rc.depends_on.is_empty(), "rollback_C should have no deps");

        // rollback_B should depend on rollback_C
        let rb = rollback_dag.tasks.get(&id_rb).unwrap();
        assert_eq!(rb.depends_on.len(), 1, "rollback_B should have 1 dep");
        assert!(
            rb.depends_on.contains(&id_rc),
            "rollback_B should depend on rollback_C"
        );

        // rollback_A should depend on rollback_B
        let ra = rollback_dag.tasks.get(&id_ra).unwrap();
        assert_eq!(ra.depends_on.len(), 1, "rollback_A should have 1 dep");
        assert!(
            ra.depends_on.contains(&id_rb),
            "rollback_A should depend on rollback_B"
        );
    }

    #[test]
    fn test_build_rollback_dag_skips_idempotent_without_rollback() {
        // A → B → C where B is idempotent without rollback
        // Inverse: rollback_C (no deps), rollback_A (depends on rollback_C, skipping B)
        let mut dag = Dag::new("test").with_version("1.0");

        let task_a = Task::new(
            "A",
            json!({}),
            RetryConfig::default(),
            Some("A_rollback"),
            dummy_executor,
        );
        let rollback_a = Task::new(
            "A_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_b = Task::new("B", json!({}), RetryConfig::default(), None, dummy_executor)
            .with_idempotent(true); // Idempotent, no rollback
        let task_c = Task::new(
            "C",
            json!({}),
            RetryConfig::default(),
            Some("C_rollback"),
            dummy_executor,
        );
        let rollback_c = Task::new(
            "C_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);

        let id_a = dag.add_task(task_a);
        let id_ra = dag.add_task(rollback_a);
        let id_b = dag.add_task(task_b);
        let id_c = dag.add_task(task_c);
        let id_rc = dag.add_task(rollback_c);

        dag.add_dependency(id_b, id_a); // B depends on A
        dag.add_dependency(id_c, id_b); // C depends on B

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark all forward tasks as completed
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Completed);

        let rollback_dag = build_rollback_dag(&dag, &task_states);

        // Should have 2 rollback tasks (B has no rollback)
        assert_eq!(rollback_dag.tasks.len(), 2);

        // rollback_C should have no dependencies
        let rc = rollback_dag.tasks.get(&id_rc).unwrap();
        assert!(rc.depends_on.is_empty(), "rollback_C should have no deps");

        // rollback_A should depend on rollback_C (skipping B)
        let ra = rollback_dag.tasks.get(&id_ra).unwrap();
        assert_eq!(ra.depends_on.len(), 1, "rollback_A should have 1 dep");
        assert!(
            ra.depends_on.contains(&id_rc),
            "rollback_A should depend on rollback_C"
        );
    }

    #[test]
    fn test_build_rollback_dag_diamond() {
        //     A
        //    / \
        //   B   C
        //    \ /
        //     D
        // Inverse: rollback_D (no deps)
        //          rollback_B and rollback_C depend on rollback_D
        //          rollback_A depends on rollback_B AND rollback_C
        let mut dag = Dag::new("test").with_version("1.0");

        let task_a = Task::new(
            "A",
            json!({}),
            RetryConfig::default(),
            Some("A_rollback"),
            dummy_executor,
        );
        let rollback_a = Task::new(
            "A_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_b = Task::new(
            "B",
            json!({}),
            RetryConfig::default(),
            Some("B_rollback"),
            dummy_executor,
        );
        let rollback_b = Task::new(
            "B_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_c = Task::new(
            "C",
            json!({}),
            RetryConfig::default(),
            Some("C_rollback"),
            dummy_executor,
        );
        let rollback_c = Task::new(
            "C_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_d = Task::new(
            "D",
            json!({}),
            RetryConfig::default(),
            Some("D_rollback"),
            dummy_executor,
        );
        let rollback_d = Task::new(
            "D_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);

        let id_a = dag.add_task(task_a);
        let id_ra = dag.add_task(rollback_a);
        let id_b = dag.add_task(task_b);
        let id_rb = dag.add_task(rollback_b);
        let id_c = dag.add_task(task_c);
        let id_rc = dag.add_task(rollback_c);
        let id_d = dag.add_task(task_d);
        let id_rd = dag.add_task(rollback_d);

        dag.add_dependency(id_b, id_a); // B depends on A
        dag.add_dependency(id_c, id_a); // C depends on A
        dag.add_dependency(id_d, id_b); // D depends on B
        dag.add_dependency(id_d, id_c); // D depends on C

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark all forward tasks as completed
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "D", TaskStatus::Completed);

        let rollback_dag = build_rollback_dag(&dag, &task_states);

        // Should have 4 rollback tasks
        assert_eq!(rollback_dag.tasks.len(), 4);

        // rollback_D should have no dependencies (leaf)
        let rd = rollback_dag.tasks.get(&id_rd).unwrap();
        assert!(rd.depends_on.is_empty(), "rollback_D should have no deps");

        // rollback_B should depend on rollback_D
        let rb = rollback_dag.tasks.get(&id_rb).unwrap();
        assert_eq!(rb.depends_on.len(), 1);
        assert!(
            rb.depends_on.contains(&id_rd),
            "rollback_B should depend on rollback_D"
        );

        // rollback_C should depend on rollback_D
        let rc = rollback_dag.tasks.get(&id_rc).unwrap();
        assert_eq!(rc.depends_on.len(), 1);
        assert!(
            rc.depends_on.contains(&id_rd),
            "rollback_C should depend on rollback_D"
        );

        // rollback_A should depend on rollback_B AND rollback_C
        let ra = rollback_dag.tasks.get(&id_ra).unwrap();
        assert_eq!(ra.depends_on.len(), 2);
        assert!(
            ra.depends_on.contains(&id_rb),
            "rollback_A should depend on rollback_B"
        );
        assert!(
            ra.depends_on.contains(&id_rc),
            "rollback_A should depend on rollback_C"
        );
    }

    #[test]
    fn test_build_rollback_dag_partial_completion() {
        // A → B → C, only A and B completed
        // Should only have rollback_A and rollback_B
        let mut dag = Dag::new("test").with_version("1.0");

        let task_a = Task::new(
            "A",
            json!({}),
            RetryConfig::default(),
            Some("A_rollback"),
            dummy_executor,
        );
        let rollback_a = Task::new(
            "A_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_b = Task::new(
            "B",
            json!({}),
            RetryConfig::default(),
            Some("B_rollback"),
            dummy_executor,
        );
        let rollback_b = Task::new(
            "B_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_c = Task::new(
            "C",
            json!({}),
            RetryConfig::default(),
            Some("C_rollback"),
            dummy_executor,
        );
        let rollback_c = Task::new(
            "C_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);

        let id_a = dag.add_task(task_a);
        let id_ra = dag.add_task(rollback_a);
        let id_b = dag.add_task(task_b);
        let id_rb = dag.add_task(rollback_b);
        let id_c = dag.add_task(task_c);
        let _id_rc = dag.add_task(rollback_c);

        dag.add_dependency(id_b, id_a);
        dag.add_dependency(id_c, id_b);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Only A and B completed, C is still pending
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        // C stays Pending

        let rollback_dag = build_rollback_dag(&dag, &task_states);

        // Should have 2 rollback tasks (only A and B completed)
        assert_eq!(rollback_dag.tasks.len(), 2);
        assert!(rollback_dag.tasks.contains_key(&id_ra));
        assert!(rollback_dag.tasks.contains_key(&id_rb));

        // rollback_B has no deps (C didn't complete, so no dependent rollbacks)
        let rb = rollback_dag.tasks.get(&id_rb).unwrap();
        assert!(
            rb.depends_on.is_empty(),
            "rollback_B should have no deps since C didn't complete"
        );

        // rollback_A depends on rollback_B
        let ra = rollback_dag.tasks.get(&id_ra).unwrap();
        assert_eq!(ra.depends_on.len(), 1);
        assert!(ra.depends_on.contains(&id_rb));
    }

    #[test]
    fn test_build_rollback_dag_complex_with_idempotent_gaps() {
        // Complex DAG with idempotent tasks without rollback at various depths:
        //
        //            A (root, has rollback)
        //          / | \
        //         B  C  D (all have rollback)
        //         |  |  |
        //         E  F  G (E is idempotent NO rollback, F & G have rollback)
        //          \ | /
        //            H (has rollback, fan-in)
        //            |
        //            I (idempotent, NO rollback)
        //            |
        //            J (has rollback, leaf)
        //
        // Expected rollback order (reverse of forward):
        // - rollback_J: no deps (leaf)
        // - rollback_H: depends on rollback_J (skipping I)
        // - rollback_F: depends on rollback_H
        // - rollback_G: depends on rollback_H
        // - rollback_B: depends on rollback_H (skipping E)
        // - rollback_C: depends on rollback_F
        // - rollback_D: depends on rollback_G
        // - rollback_A: depends on rollback_B, rollback_C, rollback_D

        let mut dag = Dag::new("complex").with_version("1.0");

        // Tasks with rollback (use static strings for rollback names)
        let task_a = Task::new(
            "A",
            json!({}),
            RetryConfig::default(),
            Some("A_rollback"),
            dummy_executor,
        );
        let rollback_a = Task::new(
            "A_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_b = Task::new(
            "B",
            json!({}),
            RetryConfig::default(),
            Some("B_rollback"),
            dummy_executor,
        );
        let rollback_b = Task::new(
            "B_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_c = Task::new(
            "C",
            json!({}),
            RetryConfig::default(),
            Some("C_rollback"),
            dummy_executor,
        );
        let rollback_c = Task::new(
            "C_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_d = Task::new(
            "D",
            json!({}),
            RetryConfig::default(),
            Some("D_rollback"),
            dummy_executor,
        );
        let rollback_d = Task::new(
            "D_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        // E is idempotent with NO rollback
        let task_e = Task::new("E", json!({}), RetryConfig::default(), None, dummy_executor)
            .with_idempotent(true);
        let task_f = Task::new(
            "F",
            json!({}),
            RetryConfig::default(),
            Some("F_rollback"),
            dummy_executor,
        );
        let rollback_f = Task::new(
            "F_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_g = Task::new(
            "G",
            json!({}),
            RetryConfig::default(),
            Some("G_rollback"),
            dummy_executor,
        );
        let rollback_g = Task::new(
            "G_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        let task_h = Task::new(
            "H",
            json!({}),
            RetryConfig::default(),
            Some("H_rollback"),
            dummy_executor,
        );
        let rollback_h = Task::new(
            "H_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);
        // I is idempotent with NO rollback
        let task_i = Task::new("I", json!({}), RetryConfig::default(), None, dummy_executor)
            .with_idempotent(true);
        let task_j = Task::new(
            "J",
            json!({}),
            RetryConfig::default(),
            Some("J_rollback"),
            dummy_executor,
        );
        let rollback_j = Task::new(
            "J_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true);

        // Add all tasks
        let id_a = dag.add_task(task_a);
        let id_ra = dag.add_task(rollback_a);
        let id_b = dag.add_task(task_b);
        let id_rb = dag.add_task(rollback_b);
        let id_c = dag.add_task(task_c);
        let id_rc = dag.add_task(rollback_c);
        let id_d = dag.add_task(task_d);
        let id_rd = dag.add_task(rollback_d);
        let id_e = dag.add_task(task_e);
        let id_f = dag.add_task(task_f);
        let id_rf = dag.add_task(rollback_f);
        let id_g = dag.add_task(task_g);
        let id_rg = dag.add_task(rollback_g);
        let id_h = dag.add_task(task_h);
        let id_rh = dag.add_task(rollback_h);
        let id_i = dag.add_task(task_i);
        let id_j = dag.add_task(task_j);
        let id_rj = dag.add_task(rollback_j);

        // Set up dependencies (forward direction)
        dag.add_dependency(id_b, id_a); // B depends on A
        dag.add_dependency(id_c, id_a); // C depends on A
        dag.add_dependency(id_d, id_a); // D depends on A
        dag.add_dependency(id_e, id_b); // E depends on B
        dag.add_dependency(id_f, id_c); // F depends on C
        dag.add_dependency(id_g, id_d); // G depends on D
        dag.add_dependency(id_h, id_e); // H depends on E
        dag.add_dependency(id_h, id_f); // H depends on F
        dag.add_dependency(id_h, id_g); // H depends on G
        dag.add_dependency(id_i, id_h); // I depends on H
        dag.add_dependency(id_j, id_i); // J depends on I

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark ALL forward tasks as completed
        for name in ["A", "B", "C", "D", "E", "F", "G", "H", "I", "J"] {
            set_task_status(&mut task_states, &dag, name, TaskStatus::Completed);
        }

        let rollback_dag = build_rollback_dag(&dag, &task_states);

        // Should have 8 rollback tasks (all except E and I which are idempotent without rollback)
        assert_eq!(rollback_dag.tasks.len(), 8, "Should have 8 rollback tasks");

        // Verify rollback_J (leaf) has no dependencies
        let rj = rollback_dag.tasks.get(&id_rj).unwrap();
        assert!(rj.depends_on.is_empty(), "rollback_J should have no deps");

        // Verify rollback_H depends on rollback_J (skipping I)
        let rh = rollback_dag.tasks.get(&id_rh).unwrap();
        assert_eq!(rh.depends_on.len(), 1, "rollback_H should have 1 dep");
        assert!(
            rh.depends_on.contains(&id_rj),
            "rollback_H should depend on rollback_J"
        );

        // Verify rollback_F depends on rollback_H
        let rf = rollback_dag.tasks.get(&id_rf).unwrap();
        assert_eq!(rf.depends_on.len(), 1);
        assert!(
            rf.depends_on.contains(&id_rh),
            "rollback_F should depend on rollback_H"
        );

        // Verify rollback_G depends on rollback_H
        let rg = rollback_dag.tasks.get(&id_rg).unwrap();
        assert_eq!(rg.depends_on.len(), 1);
        assert!(
            rg.depends_on.contains(&id_rh),
            "rollback_G should depend on rollback_H"
        );

        // Verify rollback_B depends on rollback_H (skipping E which has no rollback)
        let rb = rollback_dag.tasks.get(&id_rb).unwrap();
        assert_eq!(
            rb.depends_on.len(),
            1,
            "rollback_B should have 1 dep (skipping E)"
        );
        assert!(
            rb.depends_on.contains(&id_rh),
            "rollback_B should depend on rollback_H"
        );

        // Verify rollback_C depends on rollback_F
        let rc = rollback_dag.tasks.get(&id_rc).unwrap();
        assert_eq!(rc.depends_on.len(), 1);
        assert!(
            rc.depends_on.contains(&id_rf),
            "rollback_C should depend on rollback_F"
        );

        // Verify rollback_D depends on rollback_G
        let rd = rollback_dag.tasks.get(&id_rd).unwrap();
        assert_eq!(rd.depends_on.len(), 1);
        assert!(
            rd.depends_on.contains(&id_rg),
            "rollback_D should depend on rollback_G"
        );

        // Verify rollback_A depends on rollback_B, rollback_C, and rollback_D
        let ra = rollback_dag.tasks.get(&id_ra).unwrap();
        assert_eq!(ra.depends_on.len(), 3, "rollback_A should have 3 deps");
        assert!(
            ra.depends_on.contains(&id_rb),
            "rollback_A should depend on rollback_B"
        );
        assert!(
            ra.depends_on.contains(&id_rc),
            "rollback_A should depend on rollback_C"
        );
        assert!(
            ra.depends_on.contains(&id_rd),
            "rollback_A should depend on rollback_D"
        );
    }

    // ========================================================================
    // is_dag_safely_retryable tests
    // ========================================================================

    #[test]
    fn test_is_dag_safely_retryable_all_idempotent() {
        // All tasks are idempotent - always safe to retry
        let mut dag = Dag::new("test").with_version("1.0");

        let task_a = Task::new("A", json!({}), RetryConfig::default(), None, dummy_executor)
            .with_idempotent(true);
        let task_b = Task::new("B", json!({}), RetryConfig::default(), None, dummy_executor)
            .with_idempotent(true);

        dag.add_task(task_a);
        dag.add_task(task_b);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as completed, B as failed
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Failed);

        assert!(
            is_dag_safely_retryable(&dag, &task_states),
            "All idempotent tasks should be safe to retry"
        );
    }

    #[test]
    fn test_is_dag_safely_retryable_non_idempotent_with_rollback_completed() {
        // Non-idempotent task completed and was rolled back - safe
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A (non-idempotent) as completed
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        // Mark A_rollback as completed
        set_task_status(&mut task_states, &dag, "A_rollback", TaskStatus::Completed);
        // Mark B as failed (will trigger retry)
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Failed);
        // Mark B_rollback as completed (optional - B failed so no state to clean)
        set_task_status(&mut task_states, &dag, "B_rollback", TaskStatus::Completed);

        assert!(
            is_dag_safely_retryable(&dag, &task_states),
            "Non-idempotent with completed rollback should be safe"
        );
    }

    #[test]
    fn test_is_dag_safely_retryable_non_idempotent_without_rollback_completed() {
        // Non-idempotent task completed but rollback NOT completed - unsafe
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A (non-idempotent) as completed
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        // A_rollback stays Pending - NOT rolled back
        // Mark B as failed
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Failed);

        assert!(
            !is_dag_safely_retryable(&dag, &task_states),
            "Non-idempotent without completed rollback should be unsafe"
        );
    }

    #[test]
    fn test_is_dag_safely_retryable_pending_tasks() {
        // Tasks that never ran are always safe
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);
        // All tasks are Pending

        assert!(
            is_dag_safely_retryable(&dag, &task_states),
            "Pending tasks should be safe to retry"
        );
    }

    #[test]
    fn test_is_dag_safely_retryable_mixed_tasks() {
        // Mix of idempotent and non-idempotent tasks
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // A (non-idempotent) completed and rolled back
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "A_rollback", TaskStatus::Completed);
        // B (non-idempotent) completed and rolled back
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "B_rollback", TaskStatus::Completed);
        // C (idempotent, no rollback) completed - safe because idempotent
        set_task_status(&mut task_states, &dag, "C", TaskStatus::Completed);

        assert!(
            is_dag_safely_retryable(&dag, &task_states),
            "Mixed tasks with proper rollbacks should be safe"
        );
    }

    #[test]
    fn test_is_dag_safely_retryable_rollback_failed() {
        // If rollback task failed, the forward task is not safely rolled back
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // A completed but rollback failed
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &dag, "A_rollback", TaskStatus::Failed);

        assert!(
            !is_dag_safely_retryable(&dag, &task_states),
            "Failed rollback means task is not safely rolled back"
        );
    }
}
