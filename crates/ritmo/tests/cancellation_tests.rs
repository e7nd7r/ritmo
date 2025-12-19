#![cfg(feature = "integration")]
//! Integration tests for cancellation feature (DES-011).
//!
//! Tests the complete cancellation flow:
//! - Cooperative cancellation (task checks is_cancelled and exits gracefully)
//! - Cancel during rollback (allowed per DES-011 design)
//! - Worker receives TaskCancel via transport
//! - tick() returns early for Cancelling status

mod common;

use pergamini_orchestrator::dag::Dag;
use pergamini_orchestrator::scheduler::{DagStatus, Scheduler, TaskStatus};
use pergamini_orchestrator::storage::InMemoryBackend;
use pergamini_orchestrator::test_utils::{dummy_factory, test_dag_context};
use pergamini_orchestrator::types::RetryConfig;
use pergamini_orchestrator::TaskDefinition;
use pergamini_orchestrator::{DAG_EXECUTIONS_COLLECTION, TASK_STATES_COLLECTION};
use serde_json::json;
use std::sync::Arc;

// =============================================================================
// Test Helpers
// =============================================================================

/// Create a mock DAG with specified tasks.
fn mock_dag_with_tasks(name: &str, version: &str, task_names: &[&str]) -> Dag {
    let mut dag = Dag::new(name).with_version(version);
    let ctx = test_dag_context();

    for &task_name in task_names {
        let task = TaskDefinition::new(
            task_name,
            Arc::clone(&ctx),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        dag.add_task(task);
    }

    dag
}

/// Create a mock DAG with dependencies.
fn mock_dag_with_deps(name: &str, version: &str, tasks_with_deps: &[(&str, &[&str])]) -> Dag {
    let mut dag = Dag::new(name).with_version(version);
    let ctx = test_dag_context();

    // First pass: add all tasks
    for &(task_name, _) in tasks_with_deps {
        let task = TaskDefinition::new(
            task_name,
            Arc::clone(&ctx),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        dag.add_task(task);
    }

    // Second pass: add dependencies
    for &(task_name, deps) in tasks_with_deps {
        let task_id = dag.task_id(task_name).unwrap();

        for &dep_name in deps {
            let dep_id = dag.task_id(dep_name).unwrap();
            dag.add_dependency(task_id, dep_id);
        }
    }

    dag
}

/// Set execution status directly in storage.
async fn set_execution_status<B, E>(
    scheduler: &Scheduler<B, E>,
    execution_id: &uuid::Uuid,
    status: DagStatus,
) where
    B: pergamini_orchestrator::storage::StorageBackend,
    E: pergamini_orchestrator::executor::Executor,
{
    let mut execution = scheduler
        .get_execution(execution_id)
        .await
        .unwrap()
        .unwrap();
    execution.status = status;
    scheduler
        .backend()
        .set(
            DAG_EXECUTIONS_COLLECTION,
            &execution.id.to_string(),
            &execution,
        )
        .await
        .unwrap();
}

/// Set task status directly in storage.
async fn set_task_status<B, E>(
    scheduler: &Scheduler<B, E>,
    execution_id: &uuid::Uuid,
    task_name: &str,
    status: TaskStatus,
) where
    B: pergamini_orchestrator::storage::StorageBackend,
    E: pergamini_orchestrator::executor::Executor,
{
    let mut tasks = scheduler.get_task_states(execution_id).await.unwrap();
    if let Some(task) = tasks.iter_mut().find(|t| t.task_name == task_name) {
        task.status = status;
        scheduler
            .backend()
            .set(TASK_STATES_COLLECTION, &task.storage_key(), task)
            .await
            .unwrap();
    }
}

// =============================================================================
// Cancellation Tests
// =============================================================================

mod cancellation {
    use super::*;
    use common::create_test_scheduler;

    /// Test that cancel() transitions a pending execution to Cancelled.
    #[tokio::test]
    async fn test_cancel_execution_with_pending_tasks() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("cancel_test", "1.0", &["task_a", "task_b"]);
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // After schedule(), execution starts as Pending (not yet tick'd)
        let execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(execution.status, DagStatus::Pending);

        // Verify tasks are pending
        let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        for task in &tasks {
            assert_eq!(task.status, TaskStatus::Pending);
        }

        // Cancel the execution
        scheduler.cancel(&execution_id).await.unwrap();

        // Verify execution is cancelled
        let execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(execution.status, DagStatus::Cancelled);

        // Verify all tasks are cancelled
        let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        for task in tasks {
            assert_eq!(task.status, TaskStatus::Cancelled);
        }
    }

    /// Test that cancel() on a running execution transitions to Cancelled.
    #[tokio::test]
    async fn test_cancel_running_execution_integration() {
        let backend = InMemoryBackend::new();
        // Note: grace period is short for tests - create_test_scheduler uses default config
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("cancel_running", "1.0", &["task_a", "task_b"]);
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Simulate that task_a is running
        set_task_status(&scheduler, &execution_id, "task_a", TaskStatus::Running).await;

        // Cancel should transition through Cancelling to Cancelled
        scheduler.cancel(&execution_id).await.unwrap();

        let execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(execution.status, DagStatus::Cancelled);
    }

    /// Test that cancel() during rollback is allowed and transitions to Cancelled.
    #[tokio::test]
    async fn test_cancel_during_rollback_integration() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("cancel_rollback", "1.0", &["task_a"]);
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set execution to RollingBack
        set_execution_status(&scheduler, &execution_id, DagStatus::RollingBack).await;

        // Cancel should succeed for RollingBack status (per DES-011 design)
        scheduler.cancel(&execution_id).await.unwrap();

        let execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(execution.status, DagStatus::Cancelled);
    }

    /// Test that cancel() on already completed execution returns error.
    #[tokio::test]
    async fn test_cancel_completed_execution_returns_error() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("cancel_completed", "1.0", &["task_a"]);
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set execution to Completed
        set_execution_status(&scheduler, &execution_id, DagStatus::Completed).await;

        // Cancel should fail
        let result = scheduler.cancel(&execution_id).await;
        assert!(result.is_err());
    }

    /// Test that cancel() on already cancelled execution returns error.
    #[tokio::test]
    async fn test_cancel_already_cancelled_returns_error() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("cancel_twice", "1.0", &["task_a"]);
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Cancel first time - should succeed
        scheduler.cancel(&execution_id).await.unwrap();

        // Cancel second time - should fail
        let result = scheduler.cancel(&execution_id).await;
        assert!(result.is_err());
    }

    /// Test that tick() does not dispatch new tasks for Cancelling status.
    #[tokio::test]
    async fn test_tick_returns_early_for_cancelling() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_deps(
            "tick_cancel",
            "1.0",
            &[("task_a", &[]), ("task_b", &["task_a"])],
        );
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Complete task_a
        set_task_status(&scheduler, &execution_id, "task_a", TaskStatus::Completed).await;

        // Set execution to Cancelling (between cooperative signal and finalization)
        set_execution_status(&scheduler, &execution_id, DagStatus::Cancelling).await;

        // tick() should return false without dispatching task_b
        let had_work = scheduler.tick(&execution_id).await.unwrap();
        assert!(!had_work);

        // task_b should still be pending (not dispatched)
        let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_b = tasks.iter().find(|t| t.task_name == "task_b").unwrap();
        assert_eq!(task_b.status, TaskStatus::Pending);
    }

    /// Test that cancel() on non-existent execution returns error.
    #[tokio::test]
    async fn test_cancel_nonexistent_execution() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let fake_id = uuid::Uuid::now_v7();
        let result = scheduler.cancel(&fake_id).await;
        assert!(result.is_err());
    }
}

// =============================================================================
// Status Transition Tests
// =============================================================================

mod status_transitions {
    use super::*;

    /// Verify DagStatus::Cancelling is not a terminal state.
    #[test]
    fn test_cancelling_is_not_terminal() {
        assert!(!DagStatus::Cancelling.is_terminal());
    }

    /// Verify DagStatus::Cancelled is a terminal state.
    #[test]
    fn test_cancelled_is_terminal() {
        assert!(DagStatus::Cancelled.is_terminal());
    }

    /// Verify TaskStatus::Cancelled is a terminal state.
    #[test]
    fn test_task_cancelled_is_terminal() {
        assert!(TaskStatus::Cancelled.is_terminal());
    }

    /// Verify DagStatus::Cancelling is an active state.
    #[test]
    fn test_cancelling_is_active() {
        assert!(DagStatus::Cancelling.is_active());
    }
}
