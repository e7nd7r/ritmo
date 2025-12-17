//! Task input assembly and validation.
//!
//! This module handles constructing input JSON for task execution and
//! validating that inputs conform to declared schemas.

use std::collections::HashMap;

use uuid::Uuid;

use crate::dag::Dag;
use crate::types::TaskId;

use crate::scheduler::SchedulerError;
use crate::state::{DagExecution, TaskState, TaskStatus};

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
    task: &crate::dag::TaskDefinition,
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
    task: &crate::dag::TaskDefinition,
    task_states: &[TaskState],
    execution: &DagExecution,
) -> Result<serde_json::Value, InputAssemblyError> {
    let mut input = serde_json::Map::new();

    // Build a map of task_id -> task_state for quick lookup
    let state_by_id: HashMap<TaskId, &TaskState> =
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

// ============================================================================
// Input schema validation
// ============================================================================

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::{Dag, TaskDefinition};
    use crate::schema::{OutputSchema, SchemaField, SchemaType};
    use crate::state::{DagExecution, DagStatus, TaskStatus};
    use crate::test_utils::{
        create_chain_dag, create_diamond_dag, create_fanin_dag, create_simple_dag,
        create_test_task_states, dummy_factory, get_task_id, set_task_status, test_dag_context,
    };
    use crate::types::RetryConfig;
    use chrono::Utc;
    use serde_json::json;
    use uuid::Uuid;

    // ========================================================================
    // Input assembly tests
    // ========================================================================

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
    // Input Schema Validation Tests
    // ========================================================================

    /// Helper to create a task with an input schema
    fn create_task_with_input_schema(
        name: &'static str,
        schema: Option<OutputSchema>,
    ) -> TaskDefinition {
        TaskDefinition::new(
            name,
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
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
