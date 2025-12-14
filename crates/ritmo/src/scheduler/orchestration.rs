//! Orchestration logic for the Scheduler.
//!
//! This module contains the coordination and state management logic for DAG execution:
//! - Dependency resolution (determining which tasks are ready to run)
//! - State transitions (marking tasks as running/completed/failed)
//! - Retry and rollback coordination (DAG-level failure handling)
//!
//! Note: This module does NOT execute tasks - it only coordinates *what* should run.
//! Actual task execution is handled by Executor implementations (threads, k8s, etc.).

use std::collections::HashSet;

use chrono::Utc;
use uuid::Uuid;

use crate::dag::Dag;
use crate::storage::StorageBackend;
use crate::types::TaskId;

use super::state::{DagExecution, DagStatus, TaskState, TaskStatus};
use super::{SchedulerConfig, SchedulerError};

// ============================================================================
// Compatibility validation for resume/retry
// ============================================================================

/// Result of compatibility validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatibilityResult {
    /// Tasks that completed in the original execution but are missing in the new version.
    pub missing_tasks: Vec<String>,
    /// New tasks in the current version that weren't in the original execution.
    /// These are informational only (logged as warnings).
    pub new_tasks: Vec<String>,
}

impl CompatibilityResult {
    /// Check if the versions are compatible (no missing completed tasks).
    pub fn is_compatible(&self) -> bool {
        self.missing_tasks.is_empty()
    }
}

/// Validate that a DAG version is compatible with a previous execution for resume/retry.
///
/// This function checks that all completed tasks from the previous execution exist
/// in the current DAG version. This ensures that completed work can be recognized
/// and the DAG can resume from where it left off.
///
/// # Validation Rules
///
/// - **Completed tasks must exist**: Any task that completed successfully in the
///   original execution must exist in the new version. Otherwise, the execution
///   cannot be resumed because we can't verify dependency satisfaction.
///
/// - **Pending tasks can change**: Tasks that haven't run yet don't need to exist
///   in the new version. The new version may have different pending tasks.
///
/// - **New tasks are allowed**: The new version may have additional tasks that
///   weren't in the original. These will be logged as warnings but won't fail
///   validation.
///
/// # Arguments
///
/// * `task_states` - Task states from the previous execution
/// * `dag` - The current DAG version to validate against
///
/// # Returns
///
/// `Ok(CompatibilityResult)` with details about the comparison, or
/// `Err(SchedulerError::IncompatibleVersion)` if completed tasks are missing.
///
/// # Example
///
/// ```ignore
/// let task_states = scheduler.get_task_states(&execution_id).await?;
/// let dag = registry.get_latest_minor("provision", 1)?;
/// let dag_instance = dag.builder.build(&execution.payload)?;
///
/// validate_compatibility(&task_states, &dag_instance, "1.3", "1.5")?;
/// // If we get here, it's safe to resume with the new version
/// ```
pub fn validate_compatibility(
    task_states: &[TaskState],
    dag: &Dag,
    original_version: &str,
    current_version: &str,
) -> Result<CompatibilityResult, SchedulerError> {
    // Collect completed task names from the previous execution
    // Get completed forward tasks (tasks that aren't rollback tasks)
    // Rollback tasks are excluded from compatibility validation
    let completed_task_names: std::collections::HashSet<&str> = task_states
        .iter()
        .filter(|t| t.status == TaskStatus::Completed && !t.is_rollback)
        .map(|t| t.task_name.as_str())
        .collect();

    // Collect all task names from the current DAG version
    let current_task_names: std::collections::HashSet<&str> =
        dag.tasks.values().map(|t| t.name.as_str()).collect();

    // Find completed tasks that are missing in the new version
    let missing_tasks: Vec<String> = completed_task_names
        .difference(&current_task_names)
        .map(|s| s.to_string())
        .collect();

    // Find new tasks that weren't in the original (informational)
    let original_task_names: std::collections::HashSet<&str> =
        task_states.iter().map(|t| t.task_name.as_str()).collect();

    let new_tasks: Vec<String> = current_task_names
        .difference(&original_task_names)
        .map(|s| s.to_string())
        .collect();

    // Note: New tasks are informational only. The caller can check
    // `result.new_tasks` if they want to log a warning about tasks
    // that weren't in the original execution.

    let result = CompatibilityResult {
        missing_tasks: missing_tasks.clone(),
        new_tasks,
    };

    // Fail if any completed tasks are missing
    if !result.is_compatible() {
        return Err(SchedulerError::incompatible_version(
            original_version,
            current_version,
            missing_tasks,
        ));
    }

    Ok(result)
}

/// Validate that completed task results conform to the current schema definitions.
///
/// This function checks that all completed task results match the output schema
/// defined in the current DAG version. This ensures that previous execution results
/// are compatible with the current code when resuming a DAG.
///
/// # Arguments
///
/// * `task_states` - Task states from the previous execution
/// * `dag` - The current DAG version with schema definitions
///
/// # Returns
///
/// `Ok(())` if all schemas validate, or `Err(SchedulerError::IncompatibleResultSchema)`
/// if any completed task's result doesn't match its declared schema.
///
/// # Example
///
/// ```ignore
/// let task_states = scheduler.get_task_states(&execution_id).await?;
/// let dag = registry.get_latest_minor("provision", 1)?;
/// let dag_instance = dag.builder.build(&execution.payload)?;
///
/// // First check task name compatibility
/// validate_compatibility(&task_states, &dag_instance, "1.3", "1.5")?;
///
/// // Then check result schema compatibility
/// validate_result_schemas(&task_states, &dag_instance)?;
/// ```
pub fn validate_result_schemas(task_states: &[TaskState], dag: &Dag) -> Result<(), SchedulerError> {
    // If rerun_on_schema_mismatch is enabled, we don't fail on mismatches
    // The caller should use get_schema_mismatch_tasks() to handle them
    if dag.rerun_on_schema_mismatch {
        return Ok(());
    }

    // Validate output schemas for completed forward tasks (skip rollback tasks)
    for completed_task in task_states
        .iter()
        .filter(|t| t.status == TaskStatus::Completed && !t.is_rollback)
    {
        // Find the corresponding task in the current DAG
        let Some(dag_task) = dag
            .tasks
            .values()
            .find(|t| t.name == completed_task.task_name)
        else {
            // Task not found in DAG - this should have been caught by validate_compatibility
            continue;
        };

        // If the task has a schema defined, validate the result against it
        if let Some(ref schema) = dag_task.output_schema {
            if let Some(ref result) = completed_task.result {
                schema.validate(result).map_err(|e| {
                    SchedulerError::incompatible_schema(&completed_task.task_name, e.to_string())
                })?;
            }
            // Note: If there's no result but there is a schema, we don't fail here.
            // The task marked as Completed without a result is unusual but could
            // be valid for tasks that return null/unit values.
        }
    }

    Ok(())
}

/// Get the names of completed tasks whose results don't match their current schema.
///
/// This is used when `rerun_on_schema_mismatch = true` to identify tasks that
/// need to be reset to Pending during resume.
///
/// # Arguments
///
/// * `task_states` - Current task states from storage
/// * `dag` - Current DAG definition with output schemas
///
/// # Returns
///
/// A vector of task names that have schema mismatches and need to be re-run.
pub fn get_schema_mismatch_tasks(task_states: &[TaskState], dag: &Dag) -> Vec<String> {
    let mut mismatched_tasks = Vec::new();

    for completed_task in task_states
        .iter()
        .filter(|t| t.status == TaskStatus::Completed && !t.is_rollback)
    {
        // Find the corresponding task in the current DAG
        let Some(dag_task) = dag
            .tasks
            .values()
            .find(|t| t.name == completed_task.task_name)
        else {
            continue;
        };

        // If the task has a schema defined, check if the result matches
        if let Some(ref schema) = dag_task.output_schema {
            if let Some(ref result) = completed_task.result {
                if schema.validate(result).is_err() {
                    mismatched_tasks.push(completed_task.task_name.clone());
                }
            }
        }
    }

    mismatched_tasks
}

/// Validate that assembled inputs match their expected schemas for pending tasks.
///
/// This validates that tasks waiting to execute will receive valid input based on:
/// - Root tasks: trigger output, DAG fields, and execution context
/// - Dependent tasks: outputs from completed dependencies and execution context
///
/// If `rerun_on_schema_mismatch = true`, this function returns `Ok(())` without
/// performing validation. Use [`get_input_schema_mismatch_tasks`] to identify
/// tasks that need upstream re-runs.
///
/// # Arguments
///
/// * `task_states` - Current task states from storage
/// * `dag` - Current DAG definition with input schemas
/// * `execution` - Current DAG execution (for trigger output and context)
///
/// # Returns
///
/// * `Ok(())` if all pending tasks have valid inputs (or none have schemas)
/// * `Err(IncompatibleInputSchema)` if validation fails
///
/// # Example
///
/// ```ignore
/// // After loading execution state
/// let task_states = load_task_states(&backend, &execution_id).await?;
/// let execution = get_execution(&backend, &execution_id).await?.unwrap();
///
/// // Validate input schemas before resuming
/// validate_input_schemas(&task_states, &dag, &execution)?;
/// ```
pub fn validate_input_schemas(
    task_states: &[TaskState],
    dag: &Dag,
    execution: &DagExecution,
) -> Result<(), SchedulerError> {
    // If rerun_on_schema_mismatch is enabled, we don't fail on mismatches
    // The caller should use get_input_schema_mismatch_tasks() to handle them
    if dag.rerun_on_schema_mismatch {
        return Ok(());
    }

    // Validate input schemas for pending forward tasks (tasks that will be executed)
    for task in dag.tasks.values().filter(|t| !t.is_rollback) {
        // Only validate tasks that have an input schema
        let Some(ref input_schema) = task.input_schema else {
            continue;
        };

        // Check if this task is still pending (needs to execute)
        let is_pending = task_states
            .iter()
            .any(|ts| ts.task_name == task.name && ts.status == TaskStatus::Pending);

        if !is_pending {
            continue;
        }

        // For dependent tasks, we can only validate if all dependencies are completed
        // (otherwise we can't assemble the input yet)
        let all_deps_completed = task.depends_on.iter().all(|dep_id| {
            if let Some(dep_task) = dag.tasks.get(dep_id) {
                task_states
                    .iter()
                    .any(|ts| ts.task_name == dep_task.name && ts.status == TaskStatus::Completed)
            } else {
                false
            }
        });

        // For root tasks, we can always validate (they use trigger output)
        // For dependent tasks, only validate if deps are complete
        if !task.depends_on.is_empty() && !all_deps_completed {
            continue;
        }

        // Assemble the input for this task
        let input = match assemble_task_input(dag, task.id, task_states, execution) {
            Ok(input) => input,
            Err(_) => {
                // If we can't assemble input, skip validation
                // (will fail at execution time with a more specific error)
                continue;
            }
        };

        // Validate against the schema
        input_schema
            .validate(&input)
            .map_err(|e| SchedulerError::incompatible_input_schema(&task.name, e.to_string()))?;
    }

    Ok(())
}

/// Get the names of pending tasks whose expected inputs don't match their schema.
///
/// This is used when `rerun_on_schema_mismatch = true` to identify upstream tasks
/// that need to be reset to produce compatible outputs.
///
/// # Arguments
///
/// * `task_states` - Current task states from storage
/// * `dag` - Current DAG definition with input schemas
/// * `execution` - Current DAG execution (for trigger output and context)
///
/// # Returns
///
/// A vector of task names whose inputs have schema mismatches.
pub fn get_input_schema_mismatch_tasks(
    task_states: &[TaskState],
    dag: &Dag,
    execution: &DagExecution,
) -> Vec<String> {
    let mut mismatched_tasks = Vec::new();

    for task in dag.tasks.values().filter(|t| !t.is_rollback) {
        let Some(ref input_schema) = task.input_schema else {
            continue;
        };

        // Check if this task is still pending
        let is_pending = task_states
            .iter()
            .any(|ts| ts.task_name == task.name && ts.status == TaskStatus::Pending);

        if !is_pending {
            continue;
        }

        // For dependent tasks, check if all dependencies are completed
        let all_deps_completed = task.depends_on.iter().all(|dep_id| {
            if let Some(dep_task) = dag.tasks.get(dep_id) {
                task_states
                    .iter()
                    .any(|ts| ts.task_name == dep_task.name && ts.status == TaskStatus::Completed)
            } else {
                false
            }
        });

        if !task.depends_on.is_empty() && !all_deps_completed {
            continue;
        }

        // Assemble and validate
        let input = match assemble_task_input(dag, task.id, task_states, execution) {
            Ok(input) => input,
            Err(_) => continue,
        };

        if input_schema.validate(&input).is_err() {
            mismatched_tasks.push(task.name.clone());
        }
    }

    mismatched_tasks
}

/// Collection name for DAG executions in storage.
pub const DAG_EXECUTIONS_COLLECTION: &str = "dag_executions";

/// Collection name for task states in storage.
pub const TASK_STATES_COLLECTION: &str = "task_states";

/// Collection name for task attempts in storage.
pub const TASK_ATTEMPTS_COLLECTION: &str = "task_attempts";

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
            rollback_task: task.rollback_task.clone(),
            is_idempotent: task.is_idempotent,
            is_rollback: task.is_rollback,
            always_rerun: task.always_rerun,
            payload: task.payload.clone(),
            result: None,
            error: None,
            current_attempt: 0,
            current_attempt_id: None,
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

/// Initialize a new DAG execution with a specific execution ID.
///
/// This variant allows the caller to provide the execution ID, which is useful
/// when the ID is generated externally (e.g., by the dispatcher for correlation).
///
/// # Arguments
///
/// * `backend` - Storage backend
/// * `dag` - The DAG to execute
/// * `config` - Scheduler configuration
/// * `execution_id` - The execution ID to use
/// * `payload` - The payload used to build the DAG (stored for tick() to rebuild)
///
/// # Returns
///
/// The created `DagExecution` record.
pub async fn initialize_execution_with_id<B: StorageBackend>(
    backend: &B,
    dag: &Dag,
    config: &SchedulerConfig,
    execution_id: Uuid,
    payload: serde_json::Value,
) -> Result<DagExecution, SchedulerError> {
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
        payload,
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
            rollback_task: task.rollback_task.clone(),
            is_idempotent: task.is_idempotent,
            is_rollback: task.is_rollback,
            always_rerun: task.always_rerun,
            payload: task.payload.clone(),
            result: None,
            error: None,
            current_attempt: 0,
            current_attempt_id: None,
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
    let non_rollback_count = dag.tasks.values().filter(|t| !t.is_rollback).count();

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

/// Mark a task as failed with an error.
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

// ============================================================================
// DAG-level retry and rollback coordination
// ============================================================================

/// Result of handling a DAG failure.
#[derive(Debug, Clone, PartialEq, Eq)]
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
pub fn handle_dag_failure(execution: &DagExecution) -> FailureAction {
    if execution.can_retry() {
        FailureAction::Retry
    } else {
        FailureAction::Fail
    }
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
pub fn find_next_rollback_task(
    task_states: &[TaskState],
    rollback_order: &[(TaskId, String)],
) -> Option<TaskId> {
    for (rollback_id, _forward_name) in rollback_order {
        if let Some(state) = task_states.iter().find(|t| t.task_id == *rollback_id) {
            match state.status {
                TaskStatus::Pending => return Some(*rollback_id),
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

// ============================================================================
// Task input assembly
// ============================================================================

/// Error type for input assembly failures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InputAssemblyError {
    /// A dependency task has not completed yet.
    DependencyNotCompleted {
        task_name: String,
        dependency_name: String,
    },
    /// A dependency task completed but has no result.
    DependencyMissingResult {
        task_name: String,
        dependency_name: String,
    },
    /// Task not found in DAG.
    TaskNotFound { task_id: TaskId },
}

impl std::fmt::Display for InputAssemblyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InputAssemblyError::DependencyNotCompleted {
                task_name,
                dependency_name,
            } => {
                write!(
                    f,
                    "task '{}' dependency '{}' has not completed",
                    task_name, dependency_name
                )
            }
            InputAssemblyError::DependencyMissingResult {
                task_name,
                dependency_name,
            } => {
                write!(
                    f,
                    "task '{}' dependency '{}' completed but has no result",
                    task_name, dependency_name
                )
            }
            InputAssemblyError::TaskNotFound { task_id } => {
                write!(f, "task with id {:?} not found in DAG", task_id)
            }
        }
    }
}

impl std::error::Error for InputAssemblyError {}

/// Context information passed to root tasks.
///
/// This is included in the `_ctx` field of root task input.
#[derive(Debug, Clone, serde::Serialize)]
pub struct TaskExecutionContext {
    /// Unique identifier for this DAG execution.
    pub execution_id: Uuid,
    /// Current attempt number (1-indexed).
    pub attempt: u32,
    /// Maximum allowed attempts.
    pub max_attempts: u32,
}

/// Assemble the input JSON for a task.
///
/// This function constructs the input that will be passed to a task's executor
/// based on whether it's a root task or has dependencies. All tasks receive
/// execution context (`_ctx`).
///
/// # Root Task Input Structure
///
/// Root tasks (no dependencies) receive:
/// ```json
/// {
///   "_trigger_<name>": { ... },  // Trigger output (one trigger per execution)
///   "_dag": { ... },              // DAG-level fields from payload
///   "_ctx": {                     // Execution context
///     "execution_id": "...",
///     "attempt": 1,
///     "max_attempts": 3
///   }
/// }
/// ```
///
/// Note: While a DAG can be registered with multiple triggers, each execution
/// is started by exactly one trigger, so there will be at most one `_trigger_*` field.
///
/// # Non-Root Task Input Structure
///
/// Tasks with dependencies receive:
/// ```json
/// {
///   "dependency_task_name": { ... },  // Output from completed dependency
///   "another_dependency": { ... },    // Output from another dependency
///   "_ctx": { ... }                   // Execution context (all tasks receive this)
/// }
/// ```
///
/// # Arguments
///
/// * `dag` - The DAG definition
/// * `task_id` - The task to assemble input for
/// * `task_states` - Current state of all tasks (for dependency outputs)
/// * `execution` - The DAG execution (for payload and context)
///
/// # Returns
///
/// The assembled input JSON, or an error if dependencies are not satisfied.
pub fn assemble_task_input(
    dag: &Dag,
    task_id: TaskId,
    task_states: &[TaskState],
    execution: &DagExecution,
) -> Result<serde_json::Value, InputAssemblyError> {
    let task = dag
        .tasks
        .get(&task_id)
        .ok_or(InputAssemblyError::TaskNotFound { task_id })?;

    // Check if this is a root task (no dependencies)
    if task.depends_on.is_empty() {
        assemble_root_task_input(task, execution)
    } else {
        assemble_dependent_task_input(dag, task, task_states, execution)
    }
}

/// Assemble input for a root task (no dependencies).
///
/// Root tasks receive the trigger output, DAG fields, and execution context.
fn assemble_root_task_input(
    task: &crate::dag::Task,
    execution: &DagExecution,
) -> Result<serde_json::Value, InputAssemblyError> {
    let mut input = serde_json::Map::new();

    // Extract components from the execution payload
    if let Some(payload_obj) = execution.payload.as_object() {
        // Copy trigger output fields (_trigger_*)
        for (key, value) in payload_obj {
            if key.starts_with("_trigger_") {
                input.insert(key.clone(), value.clone());
            }
        }

        // Copy _dag if present
        if let Some(dag_fields) = payload_obj.get("_dag") {
            input.insert("_dag".to_string(), dag_fields.clone());
        }
    }

    // Add execution context
    let ctx = TaskExecutionContext {
        execution_id: execution.id,
        attempt: execution.attempt,
        max_attempts: execution.max_attempts,
    };
    input.insert(
        "_ctx".to_string(),
        serde_json::to_value(ctx).unwrap_or_default(),
    );

    // Also include task-specific payload if it has meaningful content
    if !task.payload.is_null() && task.payload != serde_json::json!({}) {
        if let Some(task_payload) = task.payload.as_object() {
            for (key, value) in task_payload {
                // Don't overwrite special fields
                if !key.starts_with('_') && !input.contains_key(key) {
                    input.insert(key.clone(), value.clone());
                }
            }
        }
    }

    Ok(serde_json::Value::Object(input))
}

/// Assemble input for a task with dependencies.
///
/// The input is constructed by collecting outputs from all completed dependencies,
/// keyed by the dependency task's name, plus the execution context.
fn assemble_dependent_task_input(
    dag: &Dag,
    task: &crate::dag::Task,
    task_states: &[TaskState],
    execution: &DagExecution,
) -> Result<serde_json::Value, InputAssemblyError> {
    let mut input = serde_json::Map::new();

    // Build a map of task_id -> task_state for quick lookup
    let state_by_id: std::collections::HashMap<TaskId, &TaskState> =
        task_states.iter().map(|s| (s.task_id, s)).collect();

    for dep_id in &task.depends_on {
        // Get the dependency task definition to get its name
        let dep_task = dag
            .tasks
            .get(dep_id)
            .ok_or(InputAssemblyError::TaskNotFound { task_id: *dep_id })?;

        // Get the dependency's state
        let dep_state =
            state_by_id
                .get(dep_id)
                .ok_or_else(|| InputAssemblyError::DependencyNotCompleted {
                    task_name: task.name.clone(),
                    dependency_name: dep_task.name.clone(),
                })?;

        // Verify dependency is completed
        if dep_state.status != TaskStatus::Completed {
            return Err(InputAssemblyError::DependencyNotCompleted {
                task_name: task.name.clone(),
                dependency_name: dep_task.name.clone(),
            });
        }

        // Get the dependency's result
        let result = dep_state.result.clone().ok_or_else(|| {
            InputAssemblyError::DependencyMissingResult {
                task_name: task.name.clone(),
                dependency_name: dep_task.name.clone(),
            }
        })?;

        // Add to input keyed by dependency task name
        input.insert(dep_task.name.clone(), result);
    }

    // All tasks receive execution context
    let ctx = TaskExecutionContext {
        execution_id: execution.id,
        attempt: execution.attempt,
        max_attempts: execution.max_attempts,
    };
    input.insert(
        "_ctx".to_string(),
        serde_json::to_value(ctx).unwrap_or_default(),
    );

    Ok(serde_json::Value::Object(input))
}

/// Reset task states for a retry attempt.
///
/// This function:
/// - Resets all task states (both forward and rollback) to `Pending`
/// - Clears results, errors, and timing fields
/// - Resets attempt counters to 0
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
pub fn reset_for_retry(task_states: &mut [TaskState]) {
    let now = Utc::now();

    for state in task_states.iter_mut() {
        // Reset all tasks (both forward and rollback) for retry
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
                rollback_task: task.rollback_task.clone(),
                is_idempotent: task.is_idempotent,
                is_rollback: task.is_rollback,
                always_rerun: task.always_rerun,
                payload: task.payload.clone(),
                result: None,
                error: None,
                current_attempt: 0,
                current_attempt_id: None,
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
                state.current_attempt = attempt;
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
            assert_eq!(state.current_attempt, 0);
        }
    }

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
        let task_a = Task::new(
            "A",
            json!({}),
            RetryConfig::default(),
            Some("B_rollback"),
            dummy_executor,
        );
        dag.add_task(task_a);

        // B_rollback is a rollback task (is_rollback = true)
        let task_b = Task::new(
            "B_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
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
        let task_a = Task::new(
            "A",
            json!({}),
            RetryConfig::default(),
            Some("B_rollback"),
            dummy_executor,
        );
        dag.add_task(task_a);

        // B_rollback is a rollback task
        let task_b = Task::new(
            "B_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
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

        // Step 3: Check DAG status
        let status = check_execution_status(&dag, &task_states);
        assert_eq!(status, Some(DagStatus::Failed));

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

    // ========================================================================
    // Compatibility validation tests
    // ========================================================================

    /// Create a DAG with tasks A, B, C for compatibility testing
    fn create_abc_dag() -> Dag {
        let mut dag = Dag::new("test").with_version("1.0");

        let task_a = Task::new("A", json!({}), RetryConfig::default(), None, dummy_executor);
        let task_b = Task::new("B", json!({}), RetryConfig::default(), None, dummy_executor);
        let task_c = Task::new("C", json!({}), RetryConfig::default(), None, dummy_executor);

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        dag.add_task(task_c);

        dag.add_dependency(id_b, id_a);

        dag
    }

    /// Create a DAG with tasks A, B (C removed) for compatibility testing
    fn create_ab_dag() -> Dag {
        let mut dag = Dag::new("test").with_version("1.5");

        let task_a = Task::new("A", json!({}), RetryConfig::default(), None, dummy_executor);
        let task_b = Task::new("B", json!({}), RetryConfig::default(), None, dummy_executor);

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);

        dag.add_dependency(id_b, id_a);

        dag
    }

    /// Create a DAG with tasks A, B, C, D (D added) for compatibility testing
    fn create_abcd_dag() -> Dag {
        let mut dag = Dag::new("test").with_version("1.5");

        let task_a = Task::new("A", json!({}), RetryConfig::default(), None, dummy_executor);
        let task_b = Task::new("B", json!({}), RetryConfig::default(), None, dummy_executor);
        let task_c = Task::new("C", json!({}), RetryConfig::default(), None, dummy_executor);
        let task_d = Task::new("D", json!({}), RetryConfig::default(), None, dummy_executor);

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        let id_c = dag.add_task(task_c);
        dag.add_task(task_d);

        dag.add_dependency(id_b, id_a);
        dag.add_dependency(id_c, id_b);

        dag
    }

    #[test]
    fn test_validate_compatibility_all_tasks_present() {
        // Original: A, B, C with A completed
        // New version: A, B, C (same tasks)
        // Should be compatible
        let original_dag = create_abc_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&original_dag, execution_id);

        // Mark A as completed
        set_task_status(&mut task_states, &original_dag, "A", TaskStatus::Completed);

        // Validate against the same DAG (simulating same task structure)
        let new_dag = create_abc_dag();
        let result = validate_compatibility(&task_states, &new_dag, "1.0", "1.0");

        assert!(result.is_ok());
        let compat = result.unwrap();
        assert!(compat.is_compatible());
        assert!(compat.missing_tasks.is_empty());
        assert!(compat.new_tasks.is_empty());
    }

    #[test]
    fn test_validate_compatibility_missing_completed_task() {
        // Original: A, B, C with A and C completed
        // New version: A, B (C removed)
        // Should fail because C completed but is missing
        let original_dag = create_abc_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&original_dag, execution_id);

        // Mark A and C as completed
        set_task_status(&mut task_states, &original_dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &original_dag, "C", TaskStatus::Completed);

        // Validate against DAG without C
        let new_dag = create_ab_dag();
        let result = validate_compatibility(&task_states, &new_dag, "1.0", "1.5");

        assert!(result.is_err());
        let err = result.unwrap_err();
        match err {
            SchedulerError::IncompatibleVersion {
                original,
                current,
                missing_tasks,
            } => {
                assert_eq!(original, "1.0");
                assert_eq!(current, "1.5");
                assert_eq!(missing_tasks, vec!["C"]);
            }
            _ => panic!("Expected IncompatibleVersion error"),
        }
    }

    #[test]
    fn test_validate_compatibility_pending_task_can_be_removed() {
        // Original: A, B, C with A completed, C pending
        // New version: A, B (C removed)
        // Should be compatible because C was pending (not completed)
        let original_dag = create_abc_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&original_dag, execution_id);

        // Mark A as completed (C stays pending)
        set_task_status(&mut task_states, &original_dag, "A", TaskStatus::Completed);

        // Validate against DAG without C
        let new_dag = create_ab_dag();
        let result = validate_compatibility(&task_states, &new_dag, "1.0", "1.5");

        assert!(result.is_ok());
        let compat = result.unwrap();
        assert!(compat.is_compatible());
        assert!(compat.missing_tasks.is_empty());
    }

    #[test]
    fn test_validate_compatibility_new_tasks_allowed() {
        // Original: A, B, C with A completed
        // New version: A, B, C, D (D added)
        // Should be compatible (new tasks are allowed, just logged as warning)
        let original_dag = create_abc_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&original_dag, execution_id);

        // Mark A as completed
        set_task_status(&mut task_states, &original_dag, "A", TaskStatus::Completed);

        // Validate against DAG with D added
        let new_dag = create_abcd_dag();
        let result = validate_compatibility(&task_states, &new_dag, "1.0", "1.5");

        assert!(result.is_ok());
        let compat = result.unwrap();
        assert!(compat.is_compatible());
        assert!(compat.missing_tasks.is_empty());
        assert!(compat.new_tasks.contains(&"D".to_string()));
    }

    #[test]
    fn test_validate_compatibility_no_completed_tasks() {
        // Original: A, B, C with none completed (all pending)
        // New version: A, B (C removed)
        // Should be compatible (no completed tasks to preserve)
        let original_dag = create_abc_dag();
        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&original_dag, execution_id);

        // No tasks completed - all pending

        // Validate against DAG without C
        let new_dag = create_ab_dag();
        let result = validate_compatibility(&task_states, &new_dag, "1.0", "1.5");

        assert!(result.is_ok());
        let compat = result.unwrap();
        assert!(compat.is_compatible());
    }

    #[test]
    fn test_validate_compatibility_rollback_tasks_excluded() {
        // Rollback tasks shouldn't affect compatibility validation
        let dag = create_dag_with_rollbacks();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as completed, and A_rollback as completed
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        for state in task_states.iter_mut() {
            if state.task_name == "A_rollback" {
                state.status = TaskStatus::Completed;
            }
        }

        // Create a new DAG without the rollback task
        let mut new_dag = Dag::new("with_rollbacks").with_version("1.5");
        let task_a = Task::new("A", json!({}), RetryConfig::default(), None, dummy_executor);
        let task_b = Task::new("B", json!({}), RetryConfig::default(), None, dummy_executor);
        let task_c = Task::new("C", json!({}), RetryConfig::default(), None, dummy_executor);
        // No A_rollback task

        let id_a = new_dag.add_task(task_a);
        let id_b = new_dag.add_task(task_b);
        new_dag.add_task(task_c);
        new_dag.add_dependency(id_b, id_a);

        // Should be compatible (rollback tasks are excluded from validation)
        let result = validate_compatibility(&task_states, &new_dag, "1.0", "1.5");

        assert!(result.is_ok());
        let compat = result.unwrap();
        assert!(compat.is_compatible());
    }

    #[test]
    fn test_validate_compatibility_failed_task_not_counted() {
        // Failed tasks shouldn't block compatibility (only completed tasks matter)
        let original_dag = create_abc_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&original_dag, execution_id);

        // Mark A as completed, C as failed
        set_task_status(&mut task_states, &original_dag, "A", TaskStatus::Completed);
        set_task_status(&mut task_states, &original_dag, "C", TaskStatus::Failed);

        // Validate against DAG without C
        let new_dag = create_ab_dag();
        let result = validate_compatibility(&task_states, &new_dag, "1.0", "1.5");

        // Should be compatible because C was failed, not completed
        assert!(result.is_ok());
        let compat = result.unwrap();
        assert!(compat.is_compatible());
    }

    #[test]
    fn test_validate_compatibility_multiple_missing_tasks() {
        // Original: A, B, C with A, B, C all completed
        // New version: A (B and C removed)
        // Should fail with multiple missing tasks
        let original_dag = create_abc_dag();
        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&original_dag, execution_id);

        // Mark all as completed
        for state in task_states.iter_mut() {
            if !state.is_rollback {
                state.status = TaskStatus::Completed;
            }
        }

        // Create a DAG with only A
        let mut new_dag = Dag::new("test").with_version("2.0");
        let task_a = Task::new("A", json!({}), RetryConfig::default(), None, dummy_executor);
        new_dag.add_task(task_a);

        let result = validate_compatibility(&task_states, &new_dag, "1.0", "2.0");

        assert!(result.is_err());
        let err = result.unwrap_err();
        match err {
            SchedulerError::IncompatibleVersion { missing_tasks, .. } => {
                assert_eq!(missing_tasks.len(), 2);
                assert!(missing_tasks.contains(&"B".to_string()));
                assert!(missing_tasks.contains(&"C".to_string()));
            }
            _ => panic!("Expected IncompatibleVersion error"),
        }
    }

    #[test]
    fn test_compatibility_result_is_compatible() {
        let compatible = CompatibilityResult {
            missing_tasks: vec![],
            new_tasks: vec!["D".to_string()],
        };
        assert!(compatible.is_compatible());

        let incompatible = CompatibilityResult {
            missing_tasks: vec!["C".to_string()],
            new_tasks: vec![],
        };
        assert!(!incompatible.is_compatible());
    }

    // ========================================================================
    // Input assembly tests
    // ========================================================================

    use super::{assemble_task_input, InputAssemblyError, TaskExecutionContext};

    /// Create an execution with a given payload
    fn create_execution_with_payload(payload: serde_json::Value) -> DagExecution {
        DagExecution {
            id: Uuid::now_v7(),
            dag_name: "test".to_string(),
            dag_version: "1.0".to_string(),
            status: DagStatus::Running,
            task_count: 3,
            tasks_completed: 0,
            tasks_failed: 0,
            attempt: 1,
            max_attempts: 3,
            payload,
            created_at: Utc::now(),
            started_at: Some(Utc::now()),
            completed_at: None,
        }
    }

    #[test]
    fn test_assemble_root_task_input_basic() {
        let dag = create_simple_dag();
        let execution = create_execution_with_payload(json!({
            "_trigger_create_account": {"account_name": "test-account"},
            "_dag": {"tenant_id": "tenant-123"}
        }));
        let task_states = create_test_task_states(&dag, execution.id);

        // Get the root task (A)
        let root_task_id = get_task_id(&dag, "A");
        let input = assemble_task_input(&dag, root_task_id, &task_states, &execution).unwrap();

        // Verify trigger output is included
        assert_eq!(
            input["_trigger_create_account"]["account_name"],
            "test-account"
        );

        // Verify DAG fields are included
        assert_eq!(input["_dag"]["tenant_id"], "tenant-123");

        // Verify context is included
        assert!(input["_ctx"]["execution_id"].is_string());
        assert_eq!(input["_ctx"]["attempt"], 1);
        assert_eq!(input["_ctx"]["max_attempts"], 3);
    }

    #[test]
    fn test_assemble_root_task_input_empty_payload() {
        let dag = create_simple_dag();
        let execution = create_execution_with_payload(json!({}));
        let task_states = create_test_task_states(&dag, execution.id);

        let root_task_id = get_task_id(&dag, "A");
        let input = assemble_task_input(&dag, root_task_id, &task_states, &execution).unwrap();

        // Should still have context
        assert!(input["_ctx"]["execution_id"].is_string());
        assert_eq!(input["_ctx"]["attempt"], 1);

        // No trigger or dag fields
        assert!(input.get("_trigger_create_account").is_none());
        assert!(input.get("_dag").is_none());
    }

    #[test]
    fn test_assemble_dependent_task_input_single_dependency() {
        let dag = create_simple_dag(); // A -> B, A -> C
        let execution = create_execution_with_payload(json!({}));
        let mut task_states = create_test_task_states(&dag, execution.id);

        // Complete task A with a result
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        for state in task_states.iter_mut() {
            if state.task_name == "A" {
                state.result = Some(json!({"db_url": "postgres://...", "port": 5432}));
            }
        }

        // Get task B (depends on A)
        let task_b_id = get_task_id(&dag, "B");
        let input = assemble_task_input(&dag, task_b_id, &task_states, &execution).unwrap();

        // Input should contain A's output keyed by task name
        assert_eq!(input["A"]["db_url"], "postgres://...");
        assert_eq!(input["A"]["port"], 5432);

        // All tasks (including dependent) should receive _ctx
        assert!(input["_ctx"]["execution_id"].is_string());
        assert_eq!(input["_ctx"]["attempt"], 1);
        assert_eq!(input["_ctx"]["max_attempts"], 3);
    }

    #[test]
    fn test_assemble_dependent_task_input_multiple_dependencies() {
        let dag = create_diamond_dag(); // A -> B, A -> C, B -> D, C -> D
        let execution = create_execution_with_payload(json!({}));
        let mut task_states = create_test_task_states(&dag, execution.id);

        // Complete A, B, C with results
        for state in task_states.iter_mut() {
            match state.task_name.as_str() {
                "A" => {
                    state.status = TaskStatus::Completed;
                    state.result = Some(json!({"from_a": true}));
                }
                "B" => {
                    state.status = TaskStatus::Completed;
                    state.result = Some(json!({"from_b": "value_b"}));
                }
                "C" => {
                    state.status = TaskStatus::Completed;
                    state.result = Some(json!({"from_c": 42}));
                }
                _ => {}
            }
        }

        // Get task D (depends on B and C)
        let task_d_id = get_task_id(&dag, "D");
        let input = assemble_task_input(&dag, task_d_id, &task_states, &execution).unwrap();

        // Input should contain both B and C's outputs
        assert_eq!(input["B"]["from_b"], "value_b");
        assert_eq!(input["C"]["from_c"], 42);

        // Should NOT contain A's output (D doesn't directly depend on A)
        assert!(input.get("A").is_none());
    }

    #[test]
    fn test_assemble_task_input_dependency_not_completed() {
        let dag = create_simple_dag();
        let execution = create_execution_with_payload(json!({}));
        let task_states = create_test_task_states(&dag, execution.id);
        // A is still Pending

        // Get task B (depends on A)
        let task_b_id = get_task_id(&dag, "B");
        let result = assemble_task_input(&dag, task_b_id, &task_states, &execution);

        assert!(result.is_err());
        match result.unwrap_err() {
            InputAssemblyError::DependencyNotCompleted {
                task_name,
                dependency_name,
            } => {
                assert_eq!(task_name, "B");
                assert_eq!(dependency_name, "A");
            }
            e => panic!("Expected DependencyNotCompleted, got {:?}", e),
        }
    }

    #[test]
    fn test_assemble_task_input_dependency_missing_result() {
        let dag = create_simple_dag();
        let execution = create_execution_with_payload(json!({}));
        let mut task_states = create_test_task_states(&dag, execution.id);

        // Mark A as completed but without a result
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        // Note: result stays None

        let task_b_id = get_task_id(&dag, "B");
        let result = assemble_task_input(&dag, task_b_id, &task_states, &execution);

        assert!(result.is_err());
        match result.unwrap_err() {
            InputAssemblyError::DependencyMissingResult {
                task_name,
                dependency_name,
            } => {
                assert_eq!(task_name, "B");
                assert_eq!(dependency_name, "A");
            }
            e => panic!("Expected DependencyMissingResult, got {:?}", e),
        }
    }

    #[test]
    fn test_assemble_task_input_task_not_found() {
        let dag = create_simple_dag();
        let execution = create_execution_with_payload(json!({}));
        let task_states = create_test_task_states(&dag, execution.id);

        // Use an invalid task ID
        let invalid_id = TaskId(99999);
        let result = assemble_task_input(&dag, invalid_id, &task_states, &execution);

        assert!(result.is_err());
        match result.unwrap_err() {
            InputAssemblyError::TaskNotFound { task_id } => {
                assert_eq!(task_id, invalid_id);
            }
            e => panic!("Expected TaskNotFound, got {:?}", e),
        }
    }

    #[test]
    fn test_assemble_task_input_chain_dag() {
        // Test with a chain: A -> B -> C -> D -> E
        let dag = create_chain_dag();
        let execution = create_execution_with_payload(json!({
            "_trigger_start": {"initial": "data"},
            "_dag": {"workflow_id": "w1"}
        }));
        let mut task_states = create_test_task_states(&dag, execution.id);

        // A is root - should get trigger + dag + ctx
        let task_a_id = get_task_id(&dag, "A");
        let input_a = assemble_task_input(&dag, task_a_id, &task_states, &execution).unwrap();
        assert_eq!(input_a["_trigger_start"]["initial"], "data");
        assert_eq!(input_a["_dag"]["workflow_id"], "w1");
        assert!(input_a["_ctx"]["execution_id"].is_string());

        // Complete A
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        for state in task_states.iter_mut() {
            if state.task_name == "A" {
                state.result = Some(json!({"step_a": "done"}));
            }
        }

        // B depends on A - should get A's output
        let task_b_id = get_task_id(&dag, "B");
        let input_b = assemble_task_input(&dag, task_b_id, &task_states, &execution).unwrap();
        assert_eq!(input_b["A"]["step_a"], "done");

        // Complete B
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        for state in task_states.iter_mut() {
            if state.task_name == "B" {
                state.result = Some(json!({"step_b": "processed"}));
            }
        }

        // C depends on B - should get B's output only
        let task_c_id = get_task_id(&dag, "C");
        let input_c = assemble_task_input(&dag, task_c_id, &task_states, &execution).unwrap();
        assert_eq!(input_c["B"]["step_b"], "processed");
        assert!(input_c.get("A").is_none()); // C doesn't directly depend on A
    }

    #[test]
    fn test_assemble_task_input_fanin_all_dependencies() {
        // Fan-in: A, B, C, D, E all flow into F
        let dag = create_fanin_dag();
        let execution = create_execution_with_payload(json!({}));
        let mut task_states = create_test_task_states(&dag, execution.id);

        // Complete all root tasks with different results
        for state in task_states.iter_mut() {
            match state.task_name.as_str() {
                "A" => {
                    state.status = TaskStatus::Completed;
                    state.result = Some(json!({"source": "A"}));
                }
                "B" => {
                    state.status = TaskStatus::Completed;
                    state.result = Some(json!({"source": "B"}));
                }
                "C" => {
                    state.status = TaskStatus::Completed;
                    state.result = Some(json!({"source": "C"}));
                }
                "D" => {
                    state.status = TaskStatus::Completed;
                    state.result = Some(json!({"source": "D"}));
                }
                "E" => {
                    state.status = TaskStatus::Completed;
                    state.result = Some(json!({"source": "E"}));
                }
                _ => {}
            }
        }

        // F depends on A, B, C, D, E
        let task_f_id = get_task_id(&dag, "F");
        let input_f = assemble_task_input(&dag, task_f_id, &task_states, &execution).unwrap();

        // All 5 dependencies should be in the input
        assert_eq!(input_f["A"]["source"], "A");
        assert_eq!(input_f["B"]["source"], "B");
        assert_eq!(input_f["C"]["source"], "C");
        assert_eq!(input_f["D"]["source"], "D");
        assert_eq!(input_f["E"]["source"], "E");
    }

    #[test]
    fn test_task_execution_context_serialization() {
        let ctx = TaskExecutionContext {
            execution_id: Uuid::nil(),
            attempt: 2,
            max_attempts: 5,
        };

        let json = serde_json::to_value(&ctx).unwrap();
        assert_eq!(json["attempt"], 2);
        assert_eq!(json["max_attempts"], 5);
        assert!(json["execution_id"].is_string());
    }

    #[test]
    fn test_input_assembly_error_display() {
        let err1 = InputAssemblyError::DependencyNotCompleted {
            task_name: "B".to_string(),
            dependency_name: "A".to_string(),
        };
        assert!(err1.to_string().contains("B"));
        assert!(err1.to_string().contains("A"));
        assert!(err1.to_string().contains("not completed"));

        let err2 = InputAssemblyError::DependencyMissingResult {
            task_name: "C".to_string(),
            dependency_name: "B".to_string(),
        };
        assert!(err2.to_string().contains("no result"));

        let err3 = InputAssemblyError::TaskNotFound {
            task_id: TaskId(42),
        };
        assert!(err3.to_string().contains("42"));
    }

    // ========================================================================
    // Result schema validation tests
    // ========================================================================

    use super::validate_result_schemas;
    use crate::schema::{OutputSchema, SchemaField, SchemaType};

    /// Helper to create a task with an output schema
    fn create_task_with_schema(name: &'static str, schema: Option<OutputSchema>) -> Task {
        Task::new(
            name,
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_output_schema(schema)
    }

    #[test]
    fn test_validate_result_schemas_no_schema() {
        // Task without schema should always pass validation
        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_schema("A", None);
        dag.add_task(task);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as completed with some result
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        task_states[0].result = Some(json!({"anything": "goes"}));

        let result = validate_result_schemas(&task_states, &dag);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_result_schemas_valid_result() {
        // Task with schema, result matches schema
        let schema = OutputSchema::object([
            ("name", SchemaField::required(SchemaType::String)),
            ("count", SchemaField::required(SchemaType::Number)),
        ]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_schema("A", Some(schema));
        dag.add_task(task);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as completed with matching result
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        task_states[0].result = Some(json!({"name": "test", "count": 42}));

        let result = validate_result_schemas(&task_states, &dag);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_result_schemas_invalid_result_missing_field() {
        // Task with schema, result is missing a required field
        let schema = OutputSchema::object([
            ("name", SchemaField::required(SchemaType::String)),
            ("count", SchemaField::required(SchemaType::Number)),
        ]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_schema("A", Some(schema));
        dag.add_task(task);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as completed with missing field
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        task_states[0].result = Some(json!({"name": "test"})); // missing count

        let result = validate_result_schemas(&task_states, &dag);
        assert!(result.is_err());

        match result.unwrap_err() {
            SchedulerError::IncompatibleResultSchema { task, error } => {
                assert_eq!(task, "A");
                assert!(error.contains("count") || error.contains("Missing"));
            }
            e => panic!("Expected IncompatibleResultSchema, got {:?}", e),
        }
    }

    #[test]
    fn test_validate_result_schemas_invalid_result_wrong_type() {
        // Task with schema, result has wrong type
        let schema = OutputSchema::object([("port", SchemaField::required(SchemaType::Number))]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_schema("A", Some(schema));
        dag.add_task(task);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as completed with wrong type
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        task_states[0].result = Some(json!({"port": "5432"})); // string instead of number

        let result = validate_result_schemas(&task_states, &dag);
        assert!(result.is_err());

        match result.unwrap_err() {
            SchedulerError::IncompatibleResultSchema { task, error } => {
                assert_eq!(task, "A");
                assert!(error.contains("type") || error.contains("mismatch"));
            }
            e => panic!("Expected IncompatibleResultSchema, got {:?}", e),
        }
    }

    #[test]
    fn test_validate_result_schemas_pending_tasks_skipped() {
        // Pending tasks should not be validated
        let schema =
            OutputSchema::object([("required", SchemaField::required(SchemaType::String))]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_schema("A", Some(schema));
        dag.add_task(task);

        let execution_id = Uuid::now_v7();
        let task_states = create_test_task_states(&dag, execution_id);
        // Task stays Pending (no result)

        let result = validate_result_schemas(&task_states, &dag);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_result_schemas_failed_tasks_skipped() {
        // Failed tasks should not be validated
        let schema =
            OutputSchema::object([("required", SchemaField::required(SchemaType::String))]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_schema("A", Some(schema));
        dag.add_task(task);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as failed (would fail schema validation if checked)
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Failed);
        task_states[0].result = Some(json!({"wrong": "schema"}));

        let result = validate_result_schemas(&task_states, &dag);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_result_schemas_rollback_tasks_skipped() {
        // Rollback tasks should not be validated
        let schema =
            OutputSchema::object([("required", SchemaField::required(SchemaType::String))]);

        let mut dag = Dag::new("test").with_version("1.0");

        // Add forward task without schema
        let task_a = create_task_with_schema("A", None);
        dag.add_task(task_a);

        // Add rollback task with schema (would fail if checked)
        let rollback = Task::new(
            "A_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true)
        .with_idempotent(true)
        .with_output_schema(Some(schema));
        dag.add_task(rollback);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark rollback as completed with invalid result
        for state in task_states.iter_mut() {
            if state.task_name == "A_rollback" {
                state.status = TaskStatus::Completed;
                state.result = Some(json!({"wrong": "schema"}));
            }
        }

        // Should pass because rollback tasks are skipped
        let result = validate_result_schemas(&task_states, &dag);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_result_schemas_multiple_tasks() {
        // Multiple tasks, first one passes, second one fails
        let schema_a = OutputSchema::object([("name", SchemaField::required(SchemaType::String))]);
        let schema_b = OutputSchema::object([("count", SchemaField::required(SchemaType::Number))]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task_a = create_task_with_schema("A", Some(schema_a));
        let task_b = create_task_with_schema("B", Some(schema_b));
        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        dag.add_dependency(id_b, id_a);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as completed with valid result
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        for state in task_states.iter_mut() {
            if state.task_name == "A" {
                state.result = Some(json!({"name": "test"}));
            }
        }

        // Mark B as completed with invalid result
        set_task_status(&mut task_states, &dag, "B", TaskStatus::Completed);
        for state in task_states.iter_mut() {
            if state.task_name == "B" {
                state.result = Some(json!({"count": "not a number"}));
            }
        }

        let result = validate_result_schemas(&task_states, &dag);
        assert!(result.is_err());

        match result.unwrap_err() {
            SchedulerError::IncompatibleResultSchema { task, .. } => {
                assert_eq!(task, "B");
            }
            e => panic!("Expected IncompatibleResultSchema, got {:?}", e),
        }
    }

    #[test]
    fn test_validate_result_schemas_completed_without_result() {
        // Edge case: task marked as completed but has no result (shouldn't fail)
        let schema =
            OutputSchema::object([("required", SchemaField::required(SchemaType::String))]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_schema("A", Some(schema));
        dag.add_task(task);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as completed but no result
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        // result stays None

        // Should pass - we don't fail on missing results
        let result = validate_result_schemas(&task_states, &dag);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_result_schemas_optional_fields() {
        // Schema with optional field, result omits it
        let schema = OutputSchema::object([
            ("required", SchemaField::required(SchemaType::String)),
            ("optional", SchemaField::optional(SchemaType::Number)),
        ]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_schema("A", Some(schema));
        dag.add_task(task);

        let execution_id = Uuid::now_v7();
        let mut task_states = create_test_task_states(&dag, execution_id);

        // Mark A as completed without optional field
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        task_states[0].result = Some(json!({"required": "value"}));

        let result = validate_result_schemas(&task_states, &dag);
        assert!(result.is_ok());
    }

    // ========================================================================
    // Input Schema Validation Tests
    // ========================================================================

    use super::{get_input_schema_mismatch_tasks, validate_input_schemas};

    /// Helper to create a task with an input schema
    fn create_task_with_input_schema(name: &'static str, schema: Option<OutputSchema>) -> Task {
        Task::new(
            name,
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_input_schema(schema)
    }

    /// Helper to create an execution with trigger output in payload
    fn create_execution_with_trigger(
        trigger_name: &str,
        trigger_output: serde_json::Value,
    ) -> DagExecution {
        let mut payload = serde_json::Map::new();
        payload.insert(format!("_trigger_{}", trigger_name), trigger_output);
        payload.insert("_dag".to_string(), json!({"dag_field": "value"}));

        DagExecution {
            id: Uuid::now_v7(),
            dag_name: "test".to_string(),
            dag_version: "1.0".to_string(),
            status: DagStatus::Running,
            task_count: 1,
            tasks_completed: 0,
            tasks_failed: 0,
            attempt: 1,
            max_attempts: 3,
            payload: serde_json::Value::Object(payload),
            created_at: Utc::now(),
            started_at: Some(Utc::now()),
            completed_at: None,
        }
    }

    #[test]
    fn test_validate_input_schemas_no_schema() {
        // Task without input schema should always pass validation
        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_input_schema("A", None);
        dag.add_task(task);

        let execution = create_execution_with_trigger("test", json!({"value": 123}));
        let task_states = create_test_task_states(&dag, execution.id);

        let result = validate_input_schemas(&task_states, &dag, &execution);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_input_schemas_root_task_valid() {
        // Root task with input schema, trigger output matches schema
        let schema = OutputSchema::object([
            (
                "_trigger_test",
                SchemaField::required(SchemaType::AnyObject),
            ),
            ("_dag", SchemaField::required(SchemaType::AnyObject)),
            ("_ctx", SchemaField::required(SchemaType::AnyObject)),
        ]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_input_schema("A", Some(schema));
        dag.add_task(task);

        let execution = create_execution_with_trigger("test", json!({"value": 123}));
        let task_states = create_test_task_states(&dag, execution.id);

        let result = validate_input_schemas(&task_states, &dag, &execution);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_input_schemas_root_task_invalid() {
        // Root task with schema expecting a field that doesn't exist
        let schema =
            OutputSchema::object([("missing_field", SchemaField::required(SchemaType::String))]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_input_schema("A", Some(schema));
        dag.add_task(task);

        let execution = create_execution_with_trigger("test", json!({"value": 123}));
        let task_states = create_test_task_states(&dag, execution.id);

        let result = validate_input_schemas(&task_states, &dag, &execution);
        assert!(result.is_err());

        match result.unwrap_err() {
            SchedulerError::IncompatibleInputSchema { task, error } => {
                assert_eq!(task, "A");
                assert!(error.contains("missing_field") || error.contains("Missing"));
            }
            e => panic!("Expected IncompatibleInputSchema, got {:?}", e),
        }
    }

    #[test]
    fn test_validate_input_schemas_dependent_task_valid() {
        // Dependent task with schema, dependency output matches
        let schema = OutputSchema::object([
            ("A", SchemaField::required(SchemaType::AnyObject)),
            ("_ctx", SchemaField::required(SchemaType::AnyObject)),
        ]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task_a = create_task_with_input_schema("A", None);
        let task_b = create_task_with_input_schema("B", Some(schema));
        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        dag.add_dependency(id_b, id_a);

        let execution = create_execution_with_trigger("test", json!({}));
        let mut task_states = create_test_task_states(&dag, execution.id);

        // Complete task A with valid output
        for state in task_states.iter_mut() {
            if state.task_name == "A" {
                state.status = TaskStatus::Completed;
                state.result = Some(json!({"field": "value"}));
            }
        }

        let result = validate_input_schemas(&task_states, &dag, &execution);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_input_schemas_dependent_task_invalid() {
        // Dependent task expects a field that won't exist in its input
        // B expects "missing_dep" but only has "A" (from dependency output)
        let schema = OutputSchema::object([
            ("A", SchemaField::required(SchemaType::AnyObject)),
            ("missing_dep", SchemaField::required(SchemaType::String)),
            ("_ctx", SchemaField::required(SchemaType::AnyObject)),
        ]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task_a = create_task_with_input_schema("A", None);
        let task_b = create_task_with_input_schema("B", Some(schema));
        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        dag.add_dependency(id_b, id_a);

        let execution = create_execution_with_trigger("test", json!({}));
        let mut task_states = create_test_task_states(&dag, execution.id);

        // Complete task A with valid output
        for state in task_states.iter_mut() {
            if state.task_name == "A" {
                state.status = TaskStatus::Completed;
                state.result = Some(json!({"field": "value"}));
            }
        }

        // B will receive {"A": {...}, "_ctx": {...}} but expects "missing_dep"
        let result = validate_input_schemas(&task_states, &dag, &execution);
        assert!(result.is_err());

        match result.unwrap_err() {
            SchedulerError::IncompatibleInputSchema { task, error } => {
                assert_eq!(task, "B");
                assert!(error.contains("missing_dep") || error.contains("Missing"));
            }
            e => panic!("Expected IncompatibleInputSchema, got {:?}", e),
        }
    }

    #[test]
    fn test_validate_input_schemas_skips_completed_tasks() {
        // Completed tasks should not be validated
        let schema = OutputSchema::object([(
            "impossible_field",
            SchemaField::required(SchemaType::String),
        )]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_input_schema("A", Some(schema));
        dag.add_task(task);

        let execution = create_execution_with_trigger("test", json!({}));
        let mut task_states = create_test_task_states(&dag, execution.id);

        // Mark A as completed - its input schema shouldn't be validated
        set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
        task_states[0].result = Some(json!({"result": "done"}));

        let result = validate_input_schemas(&task_states, &dag, &execution);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_input_schemas_skips_deps_not_complete() {
        // If dependencies aren't complete, we can't validate the dependent task's input
        let schema = OutputSchema::object([("A", SchemaField::required(SchemaType::AnyObject))]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task_a = create_task_with_input_schema("A", None);
        let task_b = create_task_with_input_schema("B", Some(schema));
        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        dag.add_dependency(id_b, id_a);

        let execution = create_execution_with_trigger("test", json!({}));
        let task_states = create_test_task_states(&dag, execution.id);
        // A is still pending, so B's input can't be assembled yet

        // Should pass - B skipped because A isn't complete
        let result = validate_input_schemas(&task_states, &dag, &execution);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_input_schemas_rerun_on_mismatch_skips() {
        // When rerun_on_schema_mismatch = true, validation is skipped
        let schema = OutputSchema::object([(
            "impossible_field",
            SchemaField::required(SchemaType::String),
        )]);

        let mut dag = Dag::new("test")
            .with_version("1.0")
            .with_rerun_on_schema_mismatch(true);
        let task = create_task_with_input_schema("A", Some(schema));
        dag.add_task(task);

        let execution = create_execution_with_trigger("test", json!({}));
        let task_states = create_test_task_states(&dag, execution.id);

        // Should pass even though schema would fail - rerun mode skips validation
        let result = validate_input_schemas(&task_states, &dag, &execution);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_input_schemas_rollback_tasks_skipped() {
        // Rollback tasks should not be validated
        let schema = OutputSchema::object([(
            "impossible_field",
            SchemaField::required(SchemaType::String),
        )]);

        let mut dag = Dag::new("test").with_version("1.0");

        // Add forward task
        let task_a = create_task_with_input_schema("A", None);
        dag.add_task(task_a);

        // Add rollback task with impossible schema
        let rollback = Task::new(
            "A_rollback",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        )
        .with_rollback(true)
        .with_idempotent(true)
        .with_input_schema(Some(schema));
        dag.add_task(rollback);

        let execution = create_execution_with_trigger("test", json!({}));
        let task_states = create_test_task_states(&dag, execution.id);

        // Should pass because rollback tasks are skipped
        let result = validate_input_schemas(&task_states, &dag, &execution);
        assert!(result.is_ok());
    }

    #[test]
    fn test_get_input_schema_mismatch_tasks_empty() {
        // No tasks with input schemas = no mismatches
        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_input_schema("A", None);
        dag.add_task(task);

        let execution = create_execution_with_trigger("test", json!({}));
        let task_states = create_test_task_states(&dag, execution.id);

        let mismatched = get_input_schema_mismatch_tasks(&task_states, &dag, &execution);
        assert!(mismatched.is_empty());
    }

    #[test]
    fn test_get_input_schema_mismatch_tasks_finds_mismatches() {
        // Task with schema that won't match the trigger output
        let schema =
            OutputSchema::object([("missing_field", SchemaField::required(SchemaType::String))]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_input_schema("A", Some(schema));
        dag.add_task(task);

        let execution = create_execution_with_trigger("test", json!({"value": 123}));
        let task_states = create_test_task_states(&dag, execution.id);

        let mismatched = get_input_schema_mismatch_tasks(&task_states, &dag, &execution);
        assert_eq!(mismatched, vec!["A"]);
    }

    #[test]
    fn test_get_input_schema_mismatch_tasks_ignores_valid() {
        // Task with schema that matches
        let schema = OutputSchema::object([
            (
                "_trigger_test",
                SchemaField::required(SchemaType::AnyObject),
            ),
            ("_dag", SchemaField::required(SchemaType::AnyObject)),
            ("_ctx", SchemaField::required(SchemaType::AnyObject)),
        ]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task = create_task_with_input_schema("A", Some(schema));
        dag.add_task(task);

        let execution = create_execution_with_trigger("test", json!({"value": 123}));
        let task_states = create_test_task_states(&dag, execution.id);

        let mismatched = get_input_schema_mismatch_tasks(&task_states, &dag, &execution);
        assert!(mismatched.is_empty());
    }

    #[test]
    fn test_get_input_schema_mismatch_tasks_multiple() {
        // Multiple tasks, some valid, some invalid
        let valid_schema = OutputSchema::object([
            (
                "_trigger_test",
                SchemaField::required(SchemaType::AnyObject),
            ),
            ("_dag", SchemaField::required(SchemaType::AnyObject)),
            ("_ctx", SchemaField::required(SchemaType::AnyObject)),
        ]);
        let invalid_schema =
            OutputSchema::object([("missing", SchemaField::required(SchemaType::String))]);

        let mut dag = Dag::new("test").with_version("1.0");
        let task_a = create_task_with_input_schema("A", Some(valid_schema));
        let task_b = create_task_with_input_schema("B", Some(invalid_schema.clone()));
        let task_c = create_task_with_input_schema("C", Some(invalid_schema));
        dag.add_task(task_a);
        dag.add_task(task_b);
        dag.add_task(task_c);

        let execution = create_execution_with_trigger("test", json!({}));
        let task_states = create_test_task_states(&dag, execution.id);

        let mismatched = get_input_schema_mismatch_tasks(&task_states, &dag, &execution);
        assert_eq!(mismatched.len(), 2);
        assert!(mismatched.contains(&"B".to_string()));
        assert!(mismatched.contains(&"C".to_string()));
    }
}
