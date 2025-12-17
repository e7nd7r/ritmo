//! Compatibility and schema validation for DAG resume/retry.
//!
//! This module contains validation logic to ensure DAG versions are compatible
//! when resuming or retrying executions.

use std::collections::HashSet;

use crate::dag::Dag;

use crate::scheduler::SchedulerError;
use crate::state::{TaskState, TaskStatus};

// ============================================================================
// Compatibility validation for resume/retry
// Ready for integration - see DES003-16 Trello card
// ============================================================================

/// Result of compatibility validation.
#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatibilityResult {
    /// Tasks that completed in the original execution but are missing in the new version.
    pub missing_tasks: Vec<String>,
    /// New tasks in the current version that weren't in the original execution.
    /// These are informational only (logged as warnings).
    pub new_tasks: Vec<String>,
}

#[allow(dead_code)]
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
#[allow(dead_code)]
pub fn validate_compatibility(
    task_states: &[TaskState],
    dag: &Dag,
    original_version: &str,
    current_version: &str,
) -> Result<CompatibilityResult, SchedulerError> {
    // Collect completed task names from the previous execution
    // Get completed forward tasks (tasks that aren't rollback tasks)
    // Rollback tasks are excluded from compatibility validation
    let completed_task_names: HashSet<&str> = task_states
        .iter()
        .filter(|t| t.status == TaskStatus::Completed && !t.is_rollback)
        .map(|t| t.task_name.as_str())
        .collect();

    // Collect all task names from the current DAG version
    let current_task_names: HashSet<&str> = dag.tasks.values().map(|t| t.name.as_str()).collect();

    // Find completed tasks that are missing in the new version
    let missing_tasks: Vec<String> = completed_task_names
        .difference(&current_task_names)
        .map(|s| s.to_string())
        .collect();

    // Find new tasks that weren't in the original (informational)
    let original_task_names: HashSet<&str> =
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
#[allow(dead_code)]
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::{Dag, TaskDefinition};
    use crate::schema::{OutputSchema, SchemaField, SchemaType};
    use crate::state::TaskStatus;
    use crate::test_utils::{
        create_test_task_states, dummy_factory, set_task_status, test_dag_context,
    };
    use crate::types::RetryConfig;
    use serde_json::json;
    use uuid::Uuid;

    // ========================================================================
    // Compatibility validation tests
    // ========================================================================

    /// Create a DAG with tasks A, B, C for compatibility testing
    fn create_abc_dag() -> Dag {
        let mut dag = Dag::new("test").with_version("1.0");

        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task_b = TaskDefinition::new(
            "B",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task_c = TaskDefinition::new(
            "C",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        dag.add_task(task_c);

        dag.add_dependency(id_b, id_a);

        dag
    }

    /// Create a DAG with tasks A, B (C removed) for compatibility testing
    fn create_ab_dag() -> Dag {
        let mut dag = Dag::new("test").with_version("1.5");

        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task_b = TaskDefinition::new(
            "B",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);

        dag.add_dependency(id_b, id_a);

        dag
    }

    /// Create a DAG with tasks A, B, C, D (D added) for compatibility testing
    fn create_abcd_dag() -> Dag {
        let mut dag = Dag::new("test").with_version("1.5");

        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task_b = TaskDefinition::new(
            "B",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task_c = TaskDefinition::new(
            "C",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task_d = TaskDefinition::new(
            "D",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        let id_c = dag.add_task(task_c);
        dag.add_task(task_d);

        dag.add_dependency(id_b, id_a);
        dag.add_dependency(id_c, id_b);

        dag
    }

    /// Create a DAG with rollback tasks for compatibility testing
    fn create_dag_with_rollbacks() -> Dag {
        let mut dag = Dag::new("with_rollbacks").with_version("1.0");

        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            Some("A_rollback"),
            dummy_factory,
        );
        let task_b = TaskDefinition::new(
            "B",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            Some("B_rollback"),
            dummy_factory,
        );
        let task_c = TaskDefinition::new(
            "C",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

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
        let rollback_b = TaskDefinition::new(
            "B_rollback",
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
        dag.add_task(task_c);
        dag.add_task(rollback_a);
        dag.add_task(rollback_b);

        dag.add_dependency(id_b, id_a);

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
        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task_b = TaskDefinition::new(
            "B",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task_c = TaskDefinition::new(
            "C",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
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
        let task_a = TaskDefinition::new(
            "A",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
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
    // Result schema validation tests
    // ========================================================================

    /// Helper to create a task with an output schema
    fn create_task_with_schema(name: &'static str, schema: Option<OutputSchema>) -> TaskDefinition {
        TaskDefinition::new(
            name,
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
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
        let rollback = TaskDefinition::new(
            "A_rollback",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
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
}
