#![cfg(feature = "integration")]
//! Integration tests for Scheduler according to DES-003-T testing scenarios.
//!
//! This test file implements the testing scenarios defined in
//! `docs/pctl/designs/003-scheduler-testing.md`.
//!
//! Test categories:
//! - Version Resolution (1.x)
//! - Compatibility Validation (2.x)
//! - Resume & Recovery (3.x)
//! - Rollback (4.x)
//! - Schema Validation (6.x)
//! - Active Execution Protection (7.x)

mod common;

use pergamini_orchestrator::dag::Dag;
use pergamini_orchestrator::scheduler::{DagStatus, Scheduler, TaskStatus};
use pergamini_orchestrator::schema::{OutputSchema, SchemaField, SchemaType};
use pergamini_orchestrator::storage::{InMemoryBackend, StorageBackend};
use pergamini_orchestrator::test_utils::{dummy_factory, test_dag_context};
use pergamini_orchestrator::types::RetryConfig;
use pergamini_orchestrator::TaskDefinition;
use pergamini_orchestrator::{
    get_schema_mismatch_tasks, validate_compatibility, DAG_EXECUTIONS_COLLECTION,
    TASK_STATES_COLLECTION,
};
use serde_json::json;
use std::sync::Arc;

// =============================================================================
// Test Helpers
// =============================================================================

/// Create a mock DAG with specified version and tasks.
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

/// Create a mock execution with task states.
async fn create_execution_with_states<B, E>(
    scheduler: &Scheduler<B, E>,
    dag: &Dag,
    task_states: Vec<(&str, TaskStatus, Option<serde_json::Value>)>,
) -> uuid::Uuid
where
    B: StorageBackend,
    E: pergamini_orchestrator::executor::Executor,
{
    // Schedule to create initial execution
    let execution_id = scheduler.schedule(dag).await.unwrap();

    // Update task states as specified
    let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();

    for (task_name, status, result) in task_states {
        if let Some(task) = tasks.iter_mut().find(|t| t.task_name == task_name) {
            task.status = status;
            task.result = result;
            if status == TaskStatus::Completed {
                task.completed_at = Some(chrono::Utc::now());
            }
            scheduler
                .backend()
                .set(TASK_STATES_COLLECTION, &task.storage_key(), task)
                .await
                .unwrap();
        }
    }

    execution_id
}

/// Set execution status directly.
async fn set_execution_status<B, E>(
    scheduler: &Scheduler<B, E>,
    execution_id: &uuid::Uuid,
    status: DagStatus,
) where
    B: StorageBackend,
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

// =============================================================================
// 1. Version Resolution Tests
// =============================================================================

mod version_resolution {
    use super::*;
    use crate::common::create_test_scheduler;

    /// Test 1.1: New Run - Latest Major Selected
    ///
    /// Registry contains multiple versions. Running a new DAG should select
    /// the highest major version with the highest minor version.
    #[tokio::test]
    async fn test_latest_version_selected_on_new_run() {
        // This is more of a registry test than a scheduler test.
        // The scheduler receives an already-resolved DAG.
        // Here we verify the DAG carries its version correctly.
        let dag_v15 = mock_dag_with_tasks("provision", "1.5", &["task_a"]);
        let dag_v23 = mock_dag_with_tasks("provision", "2.3", &["task_a"]);

        assert_eq!(dag_v15.version, "1.5");
        assert_eq!(dag_v23.version, "2.3");

        // When scheduling with v2.3, execution should reflect that version
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let execution_id = scheduler.schedule(&dag_v23).await.unwrap();
        let execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(execution.dag_version, "2.3");
    }

    /// Test 1.2: Single Version Available
    ///
    /// When only one version exists, it should be used without issues.
    #[tokio::test]
    async fn test_single_version_works() {
        let dag = mock_dag_with_tasks("provision", "1.0", &["task_a"]);

        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let execution_id = scheduler.schedule(&dag).await.unwrap();
        let execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(execution.dag_version, "1.0");
        assert_eq!(execution.status, DagStatus::Pending);
    }

    /// Test 1.5: Version Parsing - Invalid Format
    ///
    /// Version parsing should handle various formats correctly.
    #[test]
    fn test_version_format_validation() {
        // Valid formats
        let dag1 = mock_dag_with_tasks("test", "1.0", &["a"]);
        assert_eq!(dag1.version, "1.0");

        let dag2 = mock_dag_with_tasks("test", "2.15", &["a"]);
        assert_eq!(dag2.version, "2.15");

        // The DAG accepts any string as version - validation happens at registry level
        let dag3 = mock_dag_with_tasks("test", "1", &["a"]);
        assert_eq!(dag3.version, "1");
    }

    /// Test 1.6: DAG Not Found
    ///
    /// This is handled at the registry level, not scheduler.
    /// Scheduler receives an already-resolved DAG.
    /// We test that execution captures dag_name correctly.
    #[tokio::test]
    async fn test_execution_captures_dag_name() {
        let dag = mock_dag_with_tasks("deprovision", "1.0", &["cleanup"]);

        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let execution_id = scheduler.schedule(&dag).await.unwrap();
        let execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(execution.dag_name, "deprovision");
    }
}

// =============================================================================
// 2. Compatibility Validation Tests
// =============================================================================

mod compatibility_validation {
    use super::*;
    use crate::common::create_test_scheduler;

    /// Test 2.1: All Completed Tasks Exist - Valid
    ///
    /// Validation should pass when all completed tasks exist in the new DAG version.
    #[tokio::test]
    async fn test_validation_passes_when_completed_tasks_exist() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        // Create execution with v1.3 - some tasks completed
        let dag_v13 = mock_dag_with_tasks(
            "provision",
            "1.3",
            &["create_db", "run_migrations", "finalize"],
        );
        let execution_id = create_execution_with_states(
            &scheduler,
            &dag_v13,
            vec![
                (
                    "create_db",
                    TaskStatus::Completed,
                    Some(json!({"db_id": "123"})),
                ),
                (
                    "run_migrations",
                    TaskStatus::Completed,
                    Some(json!({"migrated": true})),
                ),
                ("finalize", TaskStatus::Pending, None),
            ],
        )
        .await;

        // v1.5 DAG has all the same tasks
        let dag_v15 = mock_dag_with_tasks(
            "provision",
            "1.5",
            &["create_db", "run_migrations", "finalize"],
        );

        // Get task states
        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        // Validation should pass
        let result = validate_compatibility(&task_states, &dag_v15, "1.3", "1.5");
        assert!(result.is_ok(), "Expected validation to pass");
    }

    /// Test 2.2: Completed Task Removed - Invalid
    ///
    /// Validation should fail when a completed task is missing from the new DAG.
    #[tokio::test]
    async fn test_validation_fails_on_removed_completed_task() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        // Create execution with v1.3 - includes legacy_auth which completed
        let dag_v13 = mock_dag_with_tasks(
            "provision",
            "1.3",
            &["create_db", "legacy_auth", "run_migrations"],
        );
        let execution_id = create_execution_with_states(
            &scheduler,
            &dag_v13,
            vec![
                ("create_db", TaskStatus::Completed, Some(json!({}))),
                ("legacy_auth", TaskStatus::Completed, Some(json!({}))),
                ("run_migrations", TaskStatus::Pending, None),
            ],
        )
        .await;

        // v1.5 DAG removed legacy_auth
        let dag_v15 = mock_dag_with_tasks(
            "provision",
            "1.5",
            &["create_db", "run_migrations", "finalize"],
        );

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        // Validation should fail
        let result = validate_compatibility(&task_states, &dag_v15, "1.3", "1.5");
        assert!(result.is_err(), "Expected validation to fail");

        // Check error message mentions the missing task
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("legacy_auth"),
            "Error should mention missing task: {}",
            err
        );
    }

    /// Test 2.4: New Task Added - Valid
    ///
    /// Adding new tasks to the DAG should pass validation.
    #[tokio::test]
    async fn test_validation_allows_new_tasks() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        // Create execution with v1.3 - create_db completed
        let dag_v13 = mock_dag_with_tasks("provision", "1.3", &["create_db", "finalize"]);
        let execution_id = create_execution_with_states(
            &scheduler,
            &dag_v13,
            vec![
                ("create_db", TaskStatus::Completed, Some(json!({}))),
                ("finalize", TaskStatus::Pending, None),
            ],
        )
        .await;

        // v1.5 DAG adds setup_monitoring
        let dag_v15 = mock_dag_with_tasks(
            "provision",
            "1.5",
            &["create_db", "setup_monitoring", "finalize"],
        );

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        // Validation should pass (new task is okay)
        let result = validate_compatibility(&task_states, &dag_v15, "1.3", "1.5");
        assert!(result.is_ok(), "Expected validation to pass with new task");
    }

    /// Test 2.5: Multiple Tasks Removed - Invalid
    ///
    /// Removing multiple completed tasks should fail validation and list all missing.
    #[tokio::test]
    async fn test_validation_fails_with_multiple_missing_tasks() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        // Create execution with v1.3 - task_a, task_b, task_c completed
        let dag_v13 = mock_dag_with_tasks("provision", "1.3", &["task_a", "task_b", "task_c"]);
        let execution_id = create_execution_with_states(
            &scheduler,
            &dag_v13,
            vec![
                ("task_a", TaskStatus::Completed, Some(json!({}))),
                ("task_b", TaskStatus::Completed, Some(json!({}))),
                ("task_c", TaskStatus::Completed, Some(json!({}))),
            ],
        )
        .await;

        // v1.5 DAG only has task_a and task_d (task_b and task_c removed)
        let dag_v15 = mock_dag_with_tasks("provision", "1.5", &["task_a", "task_d"]);

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        // Validation should fail
        let result = validate_compatibility(&task_states, &dag_v15, "1.3", "1.5");
        assert!(result.is_err(), "Expected validation to fail");
    }

    /// Test 2.6: Only Pending Tasks Changed - Valid
    ///
    /// Changing pending tasks should not affect validation.
    #[tokio::test]
    async fn test_validation_passes_when_only_pending_tasks_changed() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        // Create execution with v1.3 - create_db completed, old_migration pending
        let dag_v13 = mock_dag_with_tasks("provision", "1.3", &["create_db", "old_migration_task"]);
        let execution_id = create_execution_with_states(
            &scheduler,
            &dag_v13,
            vec![
                ("create_db", TaskStatus::Completed, Some(json!({}))),
                ("old_migration_task", TaskStatus::Pending, None),
            ],
        )
        .await;

        // v1.5 DAG replaced pending task with new_migration_task
        let dag_v15 = mock_dag_with_tasks("provision", "1.5", &["create_db", "new_migration_task"]);

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        // Validation should pass (only completed tasks matter)
        let result = validate_compatibility(&task_states, &dag_v15, "1.3", "1.5");
        assert!(result.is_ok(), "Expected validation to pass");
    }

    /// Test 2.7: Task Dependencies Changed - Valid
    ///
    /// Changing task dependencies should not affect compatibility check.
    #[tokio::test]
    async fn test_validation_passes_when_dependencies_changed() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        // Create execution with v1.3 - create_db completed
        let dag_v13 = mock_dag_with_deps(
            "provision",
            "1.3",
            &[("create_db", &[]), ("finalize", &["create_db"])],
        );
        let execution_id = create_execution_with_states(
            &scheduler,
            &dag_v13,
            vec![
                ("create_db", TaskStatus::Completed, Some(json!({}))),
                ("finalize", TaskStatus::Pending, None),
            ],
        )
        .await;

        // v1.5 DAG adds run_migrations between create_db and finalize
        let dag_v15 = mock_dag_with_deps(
            "provision",
            "1.5",
            &[
                ("create_db", &[]),
                ("run_migrations", &["create_db"]),
                ("finalize", &["create_db", "run_migrations"]),
            ],
        );

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        // Validation should pass (create_db exists)
        let result = validate_compatibility(&task_states, &dag_v15, "1.3", "1.5");
        assert!(result.is_ok(), "Expected validation to pass");
    }
}

// =============================================================================
// 3. Resume & Recovery Tests
// =============================================================================
//
// NOTE: Tests for `reset_interrupted_tasks` behavior (3.1, 3.5, 3.6, 3.7, 3.8)
// are covered by unit tests in `scheduler/mod.rs` which have access to private methods.
// Integration tests here focus on public API behavior.

mod resume_recovery {
    use super::*;
    use crate::common::create_test_scheduler;

    /// Test 3.2: Resume With No Incomplete Executions
    ///
    /// When all executions are complete, find_incomplete should return empty.
    #[tokio::test]
    async fn test_find_incomplete_returns_empty_when_all_complete() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("provision", "1.0", &["task_a"]);
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Mark as completed
        set_execution_status(&scheduler, &execution_id, DagStatus::Completed).await;

        // Should find no incomplete executions
        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert!(incomplete.is_empty());
    }

    /// Test 3.3: Resume Multiple Incomplete Executions
    ///
    /// find_incomplete should return all executions with Running status.
    #[tokio::test]
    async fn test_find_incomplete_returns_multiple_running() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("provision", "1.0", &["task_a"]);

        // Create multiple executions
        let id1 = scheduler.schedule(&dag).await.unwrap();
        let id2 = scheduler.schedule(&dag).await.unwrap();
        let id3 = scheduler.schedule(&dag).await.unwrap();

        // Set different statuses
        set_execution_status(&scheduler, &id1, DagStatus::Running).await;
        set_execution_status(&scheduler, &id2, DagStatus::Completed).await;
        set_execution_status(&scheduler, &id3, DagStatus::Running).await;

        // Should find only the running executions
        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert_eq!(incomplete.len(), 2);

        let incomplete_ids: Vec<_> = incomplete.iter().map(|e| e.id).collect();
        assert!(incomplete_ids.contains(&id1));
        assert!(incomplete_ids.contains(&id3));
        assert!(!incomplete_ids.contains(&id2));
    }

    /// Test 3.4: Resume After All Tasks Completed But DAG Not Marked Complete
    ///
    /// This edge case happens if the scheduler crashes after all tasks complete
    /// but before the DagCompleted event is emitted.
    #[tokio::test]
    async fn test_find_incomplete_finds_dag_with_completed_tasks_but_running_status() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("provision", "1.0", &["task_a", "task_b"]);
        let execution_id = create_execution_with_states(
            &scheduler,
            &dag,
            vec![
                ("task_a", TaskStatus::Completed, Some(json!({}))),
                ("task_b", TaskStatus::Completed, Some(json!({}))),
            ],
        )
        .await;

        // DAG is still "Running" even though all tasks completed
        set_execution_status(&scheduler, &execution_id, DagStatus::Running).await;

        // Should find this as incomplete
        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert_eq!(incomplete.len(), 1);
        assert_eq!(incomplete[0].id, execution_id);

        // All tasks are completed
        let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        assert!(tasks.iter().all(|t| t.status == TaskStatus::Completed));
    }

    /// Test: find_incomplete ignores Failed executions
    #[tokio::test]
    async fn test_find_incomplete_ignores_failed_executions() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("provision", "1.0", &["task_a"]);
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Mark as failed
        set_execution_status(&scheduler, &execution_id, DagStatus::Failed).await;

        // Should not find failed executions
        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert!(incomplete.is_empty());
    }

    /// Test: Resume returns error for non-existent execution
    #[tokio::test]
    async fn test_resume_returns_error_for_nonexistent_execution() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let fake_id = uuid::Uuid::now_v7();
        let result = scheduler.resume(&fake_id).await;

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains(&fake_id.to_string()) || err.to_string().contains("not found"),
            "Error should mention execution not found: {}",
            err
        );
    }
}

// =============================================================================
// 6. Schema Validation Tests
// =============================================================================

mod schema_validation {
    use super::*;
    use crate::common::create_test_scheduler;

    /// Helper to create an OutputSchema with required string fields.
    fn schema_with_required_fields(fields: &[&str]) -> OutputSchema {
        let field_map: std::collections::BTreeMap<String, SchemaField> = fields
            .iter()
            .map(|&f| (f.to_string(), SchemaField::required(SchemaType::String)))
            .collect();
        OutputSchema::new(SchemaType::Object(field_map))
    }

    /// Helper to create an OutputSchema with typed fields.
    fn schema_with_typed_fields(fields: &[(&str, SchemaType)]) -> OutputSchema {
        let field_map: std::collections::BTreeMap<String, SchemaField> = fields
            .iter()
            .map(|(name, schema_type)| {
                (name.to_string(), SchemaField::required(schema_type.clone()))
            })
            .collect();
        OutputSchema::new(SchemaType::Object(field_map))
    }

    /// Test 6.4: DAG-Level Rerun On Schema Mismatch
    ///
    /// When rerun_on_schema_mismatch = true, tasks with schema mismatches
    /// should be identified for reset.
    #[tokio::test]
    async fn test_get_schema_mismatch_tasks_identifies_mismatches() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        // Create a DAG with output schema requiring db_url and db_name
        let mut dag = Dag::new("provision").with_version("1.5");
        let ctx = test_dag_context();

        // Add task with output schema
        let mut task = TaskDefinition::new(
            "create_db",
            ctx,
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        task.output_schema = Some(schema_with_required_fields(&["db_url", "db_name"]));
        dag.add_task(task);

        let execution_id = create_execution_with_states(
            &scheduler,
            &dag,
            vec![
                // Old result missing db_name
                (
                    "create_db",
                    TaskStatus::Completed,
                    Some(json!({"db_url": "postgres://test"})),
                ),
            ],
        )
        .await;

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        // Identify tasks with schema mismatches
        let mismatched = get_schema_mismatch_tasks(&task_states, &dag);

        assert_eq!(mismatched.len(), 1);
        assert_eq!(mismatched[0], "create_db");
    }

    /// Test 6.5: Schema Validation - No Schema Defined
    ///
    /// Tasks without output_schema should not cause validation issues.
    #[tokio::test]
    async fn test_no_schema_defined_passes_validation() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        // DAG with task that has no output schema
        let dag = mock_dag_with_tasks("provision", "1.0", &["task_a"]);

        let execution_id = create_execution_with_states(
            &scheduler,
            &dag,
            vec![(
                "task_a",
                TaskStatus::Completed,
                Some(json!({"anything": "works"})),
            )],
        )
        .await;

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        // No mismatches should be found
        let mismatched = get_schema_mismatch_tasks(&task_states, &dag);
        assert!(mismatched.is_empty());
    }

    /// Test 6.1: Schema Compatible - All Required Fields Present
    #[tokio::test]
    async fn test_schema_compatible_all_fields_present() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let mut dag = Dag::new("provision").with_version("1.0");
        let ctx = test_dag_context();

        let mut task = TaskDefinition::new(
            "create_db",
            ctx,
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        task.output_schema = Some(schema_with_required_fields(&["db_url", "db_name"]));
        dag.add_task(task);

        let execution_id = create_execution_with_states(
            &scheduler,
            &dag,
            vec![
                // Result has all required fields
                (
                    "create_db",
                    TaskStatus::Completed,
                    Some(json!({"db_url": "test", "db_name": "mydb", "extra": "data"})),
                ),
            ],
        )
        .await;

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        // No mismatches
        let mismatched = get_schema_mismatch_tasks(&task_states, &dag);
        assert!(mismatched.is_empty());
    }

    /// Test 6.2: Schema Incompatible - Missing Required Field
    #[tokio::test]
    async fn test_schema_incompatible_missing_field() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let mut dag = Dag::new("provision").with_version("1.5");
        let ctx = test_dag_context();

        let mut task = TaskDefinition::new(
            "create_db",
            ctx,
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        task.output_schema = Some(schema_with_required_fields(&["db_url", "db_name"]));
        dag.add_task(task);

        let execution_id = create_execution_with_states(
            &scheduler,
            &dag,
            vec![
                // Result missing db_name
                (
                    "create_db",
                    TaskStatus::Completed,
                    Some(json!({"db_url": "postgres://test"})),
                ),
            ],
        )
        .await;

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        let mismatched = get_schema_mismatch_tasks(&task_states, &dag);
        assert_eq!(mismatched.len(), 1);
        assert_eq!(mismatched[0], "create_db");
    }

    /// Test 6.6: Schema Validation - Empty Object Missing Required Field
    ///
    /// An empty object result should fail validation when required fields are missing.
    #[tokio::test]
    async fn test_schema_validation_empty_object_missing_fields() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let mut dag = Dag::new("provision").with_version("1.0");
        let ctx = test_dag_context();

        let mut task = TaskDefinition::new(
            "create_db",
            ctx,
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        task.output_schema = Some(schema_with_required_fields(&["db_url"]));
        dag.add_task(task);

        let execution_id = create_execution_with_states(
            &scheduler,
            &dag,
            vec![
                // Empty object missing required db_url field
                ("create_db", TaskStatus::Completed, Some(json!({}))),
            ],
        )
        .await;

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        let mismatched = get_schema_mismatch_tasks(&task_states, &dag);
        assert_eq!(mismatched.len(), 1);
        assert_eq!(mismatched[0], "create_db");
    }

    /// Test 6.3: Schema Incompatible - Wrong Type
    ///
    /// A field with the wrong type should be detected as a schema mismatch.
    #[tokio::test]
    async fn test_schema_incompatible_wrong_type() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let mut dag = Dag::new("provision").with_version("1.5");
        let ctx = test_dag_context();

        // Schema expects db_port as Number, db_url as String
        let mut task = TaskDefinition::new(
            "create_db",
            ctx,
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        task.output_schema = Some(schema_with_typed_fields(&[
            ("db_url", SchemaType::String),
            ("db_port", SchemaType::Number),
        ]));
        dag.add_task(task);

        let execution_id = create_execution_with_states(
            &scheduler,
            &dag,
            vec![
                // db_port is a string instead of number (type mismatch)
                (
                    "create_db",
                    TaskStatus::Completed,
                    Some(json!({"db_url": "postgres://test", "db_port": "5432"})),
                ),
            ],
        )
        .await;

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        let mismatched = get_schema_mismatch_tasks(&task_states, &dag);
        assert_eq!(mismatched.len(), 1);
        assert_eq!(mismatched[0], "create_db");
    }

    /// Test: Schema validation detects nested type mismatch
    #[tokio::test]
    async fn test_schema_incompatible_nested_wrong_type() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let mut dag = Dag::new("provision").with_version("1.5");
        let ctx = test_dag_context();

        // Schema expects tags as Array of strings
        let mut task = TaskDefinition::new(
            "create_db",
            ctx,
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        task.output_schema = Some(schema_with_typed_fields(&[
            ("db_url", SchemaType::String),
            ("tags", SchemaType::Array(Box::new(SchemaType::String))),
        ]));
        dag.add_task(task);

        let execution_id = create_execution_with_states(
            &scheduler,
            &dag,
            vec![
                // tags contains a number instead of all strings
                (
                    "create_db",
                    TaskStatus::Completed,
                    Some(json!({"db_url": "postgres://test", "tags": ["prod", 123, "us-east"]})),
                ),
            ],
        )
        .await;

        let task_states = scheduler.get_task_states(&execution_id).await.unwrap();

        let mismatched = get_schema_mismatch_tasks(&task_states, &dag);
        assert_eq!(mismatched.len(), 1);
        assert_eq!(mismatched[0], "create_db");
    }
}

// =============================================================================
// 7. Active Execution Protection Tests
// =============================================================================

mod active_execution_protection {
    use super::*;
    use crate::common::create_test_scheduler;

    /// Test 7.1: Can Remove - No Active Executions
    #[tokio::test]
    async fn test_can_remove_version_no_active_executions() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("provision", "1.0", &["task_a"]);
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Mark as completed
        set_execution_status(&scheduler, &execution_id, DagStatus::Completed).await;

        // Should be able to remove
        let can_remove = scheduler.can_remove_version("provision", 1).await.unwrap();
        assert!(can_remove);
    }

    /// Test 7.2: Cannot Remove - Active Executions Exist
    #[tokio::test]
    async fn test_cannot_remove_version_with_active_execution() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("provision", "1.3", &["task_a"]);
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set to Running
        set_execution_status(&scheduler, &execution_id, DagStatus::Running).await;

        // Should NOT be able to remove
        let can_remove = scheduler.can_remove_version("provision", 1).await.unwrap();
        assert!(!can_remove);
    }

    /// Test 7.3: Can Remove - Different Major Active
    #[tokio::test]
    async fn test_can_remove_version_different_major_active() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        // Create v1.3 execution (completed)
        let dag_v13 = mock_dag_with_tasks("provision", "1.3", &["task_a"]);
        let id1 = scheduler.schedule(&dag_v13).await.unwrap();
        set_execution_status(&scheduler, &id1, DagStatus::Completed).await;

        // Create v2.0 execution (running)
        let dag_v20 = mock_dag_with_tasks("provision", "2.0", &["task_a"]);
        let id2 = scheduler.schedule(&dag_v20).await.unwrap();
        set_execution_status(&scheduler, &id2, DagStatus::Running).await;

        // Can remove v1 (no active v1 executions)
        let can_remove_v1 = scheduler.can_remove_version("provision", 1).await.unwrap();
        assert!(can_remove_v1);

        // Cannot remove v2 (active execution exists)
        let can_remove_v2 = scheduler.can_remove_version("provision", 2).await.unwrap();
        assert!(!can_remove_v2);
    }

    /// Test 7.4: List Active - Multiple DAGs
    #[tokio::test]
    async fn test_list_active_multiple_dags() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        // Create executions for different DAGs
        let dag1 = mock_dag_with_tasks("provision", "1.3", &["task_a"]);
        let dag2 = mock_dag_with_tasks("provision", "2.0", &["task_a"]);
        let dag3 = mock_dag_with_tasks("deprovision", "1.0", &["cleanup"]);

        let id1 = scheduler.schedule(&dag1).await.unwrap();
        let id2 = scheduler.schedule(&dag2).await.unwrap();
        let id3 = scheduler.schedule(&dag3).await.unwrap();

        // Set all to Running
        set_execution_status(&scheduler, &id1, DagStatus::Running).await;
        set_execution_status(&scheduler, &id2, DagStatus::Running).await;
        set_execution_status(&scheduler, &id3, DagStatus::Running).await;

        // List active
        let active = scheduler.list_active().await.unwrap();
        assert_eq!(active.len(), 3);

        // Verify they include the expected DAGs
        let dag_names: Vec<_> = active.iter().map(|e| e.dag_name.as_str()).collect();
        assert!(dag_names.contains(&"provision"));
        assert!(dag_names.contains(&"deprovision"));
    }

    /// Test 7.5: Force Fail - Stuck Execution
    #[tokio::test]
    async fn test_force_fail_stuck_execution() {
        let backend = InMemoryBackend::new();
        let scheduler = create_test_scheduler(backend).await;

        let dag = mock_dag_with_tasks("provision", "1.0", &["task_a"]);
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set to Running (simulating stuck)
        set_execution_status(&scheduler, &execution_id, DagStatus::Running).await;

        // Verify it's active
        let active = scheduler.list_active().await.unwrap();
        assert_eq!(active.len(), 1);

        // Force fail
        let result = scheduler.force_fail(&execution_id).await.unwrap();
        assert_eq!(result.status, DagStatus::Failed);
        assert!(result.completed_at.is_some());

        // Verify no longer active
        let active = scheduler.list_active().await.unwrap();
        assert!(active.is_empty());

        // Can now remove version
        let can_remove = scheduler.can_remove_version("provision", 1).await.unwrap();
        assert!(can_remove);
    }
}
