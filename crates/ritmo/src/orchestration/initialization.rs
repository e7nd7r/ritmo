//! DAG execution initialization.
//!
//! This module contains functions for creating new DAG executions
//! and their associated task states.

use chrono::Utc;
use uuid::Uuid;

use crate::dag::Dag;
use crate::storage::StorageBackend;

use crate::scheduler::{SchedulerConfig, SchedulerError};
use crate::state::{DagExecution, DagStatus, TaskState, TaskStatus};

/// Collection name for DAG executions in storage.
pub const DAG_EXECUTIONS_COLLECTION: &str = "dag_executions";

/// Collection name for task states in storage.
pub const TASK_STATES_COLLECTION: &str = "task_states";

/// Collection name for task attempts in storage.
#[allow(dead_code)]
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::SchedulerConfig;
    use crate::state::{DagStatus, TaskStatus};
    use crate::storage::InMemoryBackend;
    use crate::test_utils::create_simple_dag;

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
}
