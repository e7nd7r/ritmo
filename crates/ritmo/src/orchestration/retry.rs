//! Retry coordination for DAG execution.
//!
//! This module contains functions for resetting state before retry attempts.

use chrono::Utc;

use crate::state::{DagExecution, DagStatus, TaskState, TaskStatus};

/// Reset task states for a retry attempt.
///
/// This function:
/// - Resets **forward** task states to `Pending`
/// - Preserves **rollback** task states (they already did their job)
/// - Clears results, errors, and timing fields for forward tasks
/// - Resets attempt counters to 0 for forward tasks
///
/// # Arguments
///
/// * `task_states` - Mutable slice of task states to reset
///
/// # Note
///
/// The caller is responsible for:
/// - Incrementing `execution.attempt`
/// - Persisting the updated states to storage
///
/// # Rationale
///
/// Rollback tasks are cleanup operations, not part of the forward workflow.
/// Once cleanup is done, the state is clean for retry. Resetting rollback
/// tasks to Pending would cause them to be skipped during normal execution
/// (since they're only dispatched during rollback phase), but keeping them
/// in their completed state provides better observability.
pub fn reset_for_retry(task_states: &mut [TaskState]) {
    let now = Utc::now();

    for state in task_states.iter_mut() {
        // Only reset forward tasks; rollback tasks keep their state
        if !state.is_rollback {
            state.status = TaskStatus::Pending;
            state.result = None;
            state.error = None;
            state.current_attempt = 0;
            state.current_attempt_id = None;
            state.started_at = None;
            state.completed_at = None;
            // Update created_at to reflect retry timing
            state.created_at = now;
        }
    }
}

/// Prepare execution for retry by incrementing attempt counter.
///
/// # Arguments
///
/// * `execution` - The execution to prepare for retry
///
/// # Returns
///
/// `true` if retry is allowed, `false` if max attempts reached.
pub fn prepare_for_retry(execution: &mut DagExecution) -> bool {
    if !execution.can_retry() {
        return false;
    }

    execution.attempt += 1;
    execution.status = DagStatus::Pending;
    execution.tasks_completed = 0;
    execution.tasks_failed = 0;
    execution.started_at = None;
    execution.completed_at = None;

    true
}
