//! Dependency resolution for DAG execution.
//!
//! This module determines which tasks are ready to execute based on
//! their status and dependency satisfaction.

use std::collections::HashSet;

use crate::dag::Dag;
use crate::types::TaskId;

use crate::state::{DagStatus, TaskState, TaskStatus};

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

    // Build set of in-progress task IDs (Scheduled or Running - to exclude from ready)
    let in_progress: HashSet<TaskId> = task_states
        .iter()
        .filter(|t| t.status == TaskStatus::Scheduled || t.status == TaskStatus::Running)
        .map(|t| t.task_id)
        .collect();

    // Find ready tasks
    task_states
        .iter()
        .filter(|state| {
            // Skip tasks already scheduled or running
            if in_progress.contains(&state.task_id) {
                return false;
            }

            // Skip rollback tasks during normal execution
            if state.is_rollback {
                return false;
            }

            // Check if task can run
            let can_run = match state.status {
                TaskStatus::Pending => true,
                TaskStatus::RetryPending => true, // Task failed but has retries available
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
/// - `Some(DagStatus::RollingBack)` if any task failed/timed out AND completed tasks have rollback
/// - `Some(DagStatus::Failed)` if any task failed AND no rollback needed
/// - `Some(DagStatus::TimedOut)` if any task timed out (none failed) AND no rollback needed
/// - `None` if execution should continue
///
/// Priority: Failed > TimedOut > Completed
pub fn check_execution_status(dag: &Dag, task_states: &[TaskState]) -> Option<DagStatus> {
    let non_rollback_tasks: Vec<_> = task_states.iter().filter(|t| !t.is_rollback).collect();
    let non_rollback_count = dag.tasks.values().filter(|t| !t.is_rollback).count();

    let completed = non_rollback_tasks
        .iter()
        .filter(|t| t.status == TaskStatus::Completed)
        .count();
    let failed = non_rollback_tasks
        .iter()
        .any(|t| t.status == TaskStatus::Failed);
    let timed_out = non_rollback_tasks
        .iter()
        .any(|t| t.status == TaskStatus::TimedOut);

    // All completed successfully
    if completed == non_rollback_count {
        return Some(DagStatus::Completed);
    }

    // Determine terminal status (Failed > TimedOut)
    let terminal_status = if failed {
        DagStatus::Failed
    } else if timed_out {
        DagStatus::TimedOut
    } else {
        return None; // Still running
    };

    // Check if rollback needed before transitioning to terminal
    let needs_rollback = task_states
        .iter()
        .any(|s| !s.is_rollback && s.status == TaskStatus::Completed && s.rollback_task.is_some());

    Some(if needs_rollback {
        DagStatus::RollingBack
    } else {
        terminal_status
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::{Dag, TaskDefinition};
    use crate::state::{TaskState, TaskStatus};
    use crate::test_utils::{
        create_chain_dag, create_complex_dag, create_diamond_dag, create_fanin_dag,
        create_fanout_dag, create_parallel_branches_dag, create_simple_dag,
        create_test_task_states, dummy_factory, get_task_id, is_task_ready, set_task_status,
        test_dag_context,
    };
    use crate::types::RetryConfig;
    use serde_json::json;
    use uuid::Uuid;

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
                state.current_attempt = attempt;
                state.max_attempts = max_attempts;
                // Use RetryPending if retries available, Failed if exhausted
                state.status = if attempt < max_attempts {
                    TaskStatus::RetryPending
                } else {
                    TaskStatus::Failed
                };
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

    #[test]
    fn test_check_execution_status_rolling_back() {
        // Create a DAG with rollback tasks
        let mut dag = Dag::new("with_rollback").with_version("1.0");

        // Task A has a rollback task
        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            Some("A_rollback"),
            dummy_factory,
        );
        // Task B has no rollback and is idempotent
        let task_b = TaskDefinition::new(
            "B",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

        // Rollback task for A
        let rollback_a = TaskDefinition::new(
            "A_rollback",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_rollback(true)
        .with_idempotent(true);

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        dag.add_task(rollback_a);
        dag.add_dependency(id_b, id_a); // B depends on A

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // A completes, then B fails
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_failed(&mut task_states, &dag, "B", 3, 3);

        let status = check_execution_status(&dag, &task_states);

        // Should be RollingBack because A completed and has a rollback task
        assert_eq!(status, Some(DagStatus::RollingBack));
    }

    #[test]
    fn test_check_execution_status_failed_no_rollback_needed() {
        // Create a DAG where the failing task's predecessors have no rollback
        let mut dag = Dag::new("no_rollback").with_version("1.0");

        // All tasks are idempotent with no rollback
        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);
        let task_b = TaskDefinition::new(
            "B",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        dag.add_dependency(id_b, id_a);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // A completes, then B fails
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        set_task_failed(&mut task_states, &dag, "B", 3, 3);

        let status = check_execution_status(&dag, &task_states);

        // Should be Failed because no completed task has a rollback
        assert_eq!(status, Some(DagStatus::Failed));
    }

    #[test]
    fn test_check_execution_status_failed_first_task_no_rollback() {
        // First task fails - nothing completed yet, so no rollback needed
        let mut dag = Dag::new("with_rollback").with_version("1.0");

        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            Some("A_rollback"),
            dummy_factory,
        );
        let rollback_a = TaskDefinition::new(
            "A_rollback",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_rollback(true)
        .with_idempotent(true);

        dag.add_task(task_a);
        dag.add_task(rollback_a);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // A fails immediately (nothing completed)
        set_task_failed(&mut task_states, &dag, "A", 3, 3);

        let status = check_execution_status(&dag, &task_states);

        // Should be Failed because no completed task has rollback (A didn't complete)
        assert_eq!(status, Some(DagStatus::Failed));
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

        // Forward task A with rollback pointing to B_rollback
        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            Some("B_rollback"),
            dummy_factory,
        );
        dag.add_task(task_a);

        // B_rollback is a rollback task (is_rollback = true)
        let task_b = TaskDefinition::new(
            "B_rollback",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_rollback(true)
        .with_idempotent(true);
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

        // Forward task A with rollback pointing to B_rollback
        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            Some("B_rollback"),
            dummy_factory,
        );
        dag.add_task(task_a);

        // B_rollback is a rollback task
        let task_b = TaskDefinition::new(
            "B_rollback",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_rollback(true)
        .with_idempotent(true);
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
