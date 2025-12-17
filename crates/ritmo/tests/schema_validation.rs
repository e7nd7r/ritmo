#![cfg(feature = "integration")]
//! Integration tests for schema derivation and validation.
//!
//! Tests TaskOutput/TriggerOutput derive macros and schema validation
//! from an external crate perspective (vs unit tests in schema.rs).

mod common;

use common::create_test_scheduler;
use pergamini_orchestrator::scheduler::{DagStatus, TaskStatus};
use pergamini_orchestrator::schema::{OutputSchema, SchemaError, SchemaField, SchemaType};
use pergamini_orchestrator::storage::{InMemoryBackend, StorageBackend};
use pergamini_orchestrator::test_utils::{dummy_factory, test_dag_context};
use pergamini_orchestrator::types::RetryConfig;
use pergamini_orchestrator::{
    get_input_schema_mismatch_tasks, get_schema_mismatch_tasks, DAG_EXECUTIONS_COLLECTION,
    TASK_STATES_COLLECTION,
};
use pergamini_orchestrator::{TaskDefinition, TaskOutput, TriggerOutput};
use serde::Serialize;
use serde_json::json;

// ============================================================================
// TaskOutput Derive Tests
// ============================================================================

#[derive(Serialize, TaskOutput)]
struct SimpleTaskOutput {
    name: String,
    count: u32,
    enabled: bool,
}

#[test]
fn test_task_output_derive_simple() {
    let schema = SimpleTaskOutput::output_schema();

    // Valid data
    assert!(schema
        .validate(&json!({
            "name": "test",
            "count": 42,
            "enabled": true
        }))
        .is_ok());

    // Missing field
    let result = schema.validate(&json!({"name": "test", "count": 42}));
    assert!(matches!(result, Err(SchemaError::MissingField(_))));

    // Wrong type
    let result = schema.validate(&json!({"name": 123, "count": 42, "enabled": true}));
    assert!(matches!(result, Err(SchemaError::TypeMismatch { .. })));
}

#[derive(Serialize, TaskOutput)]
struct NumericTypesOutput {
    int8: i8,
    int16: i16,
    int32: i32,
    int64: i64,
    uint8: u8,
    uint16: u16,
    uint32: u32,
    uint64: u64,
    float32: f32,
    float64: f64,
}

#[test]
fn test_task_output_derive_all_numeric_types() {
    let schema = NumericTypesOutput::output_schema();

    assert!(schema
        .validate(&json!({
            "int8": -128,
            "int16": -32768,
            "int32": -2147483648i64,
            "int64": -9223372036854775808i64,
            "uint8": 255,
            "uint16": 65535,
            "uint32": 4294967295u64,
            "uint64": 18446744073709551615u64,
            "float32": 1.234,
            "float64": 5.6789
        }))
        .is_ok());
}

#[derive(Serialize, TaskOutput)]
struct ArrayTypesOutput {
    strings: Vec<String>,
    numbers: Vec<i32>,
    bools: Vec<bool>,
}

#[test]
fn test_task_output_derive_array_types() {
    let schema = ArrayTypesOutput::output_schema();

    // Valid arrays
    assert!(schema
        .validate(&json!({
            "strings": ["a", "b", "c"],
            "numbers": [1, 2, 3],
            "bools": [true, false]
        }))
        .is_ok());

    // Empty arrays valid
    assert!(schema
        .validate(&json!({
            "strings": [],
            "numbers": [],
            "bools": []
        }))
        .is_ok());

    // Wrong inner type
    let result = schema.validate(&json!({
        "strings": [1, 2, 3],  // Numbers instead of strings
        "numbers": [1, 2, 3],
        "bools": [true]
    }));
    assert!(matches!(result, Err(SchemaError::TypeMismatch { .. })));
}

#[derive(Serialize, TaskOutput)]
struct OptionalFieldsOutput {
    required: String,
    optional_string: Option<String>,
    optional_number: Option<u32>,
}

#[test]
fn test_task_output_derive_optional_fields() {
    let schema = OptionalFieldsOutput::output_schema();

    // All present
    assert!(schema
        .validate(&json!({
            "required": "value",
            "optional_string": "optional",
            "optional_number": 42
        }))
        .is_ok());

    // Optional missing
    assert!(schema.validate(&json!({"required": "value"})).is_ok());

    // Optional null
    assert!(schema
        .validate(&json!({
            "required": "value",
            "optional_string": null,
            "optional_number": null
        }))
        .is_ok());

    // Required missing
    let result = schema.validate(&json!({"optional_string": "x"}));
    assert!(matches!(result, Err(SchemaError::MissingField(_))));

    // Required null (should fail)
    let result = schema.validate(&json!({"required": null}));
    assert!(matches!(result, Err(SchemaError::UnexpectedNull(_))));
}

#[derive(Serialize, TaskOutput)]
struct NestedChild {
    id: String,
    value: u32,
}

#[derive(Serialize, TaskOutput)]
struct NestedParent {
    name: String,
    child: NestedChild,
}

#[test]
fn test_task_output_derive_nested_structs() {
    let schema = NestedParent::output_schema();

    // Valid nested
    assert!(schema
        .validate(&json!({
            "name": "parent",
            "child": {
                "id": "child-1",
                "value": 100
            }
        }))
        .is_ok());

    // Missing nested field
    let result = schema.validate(&json!({
        "name": "parent",
        "child": {"id": "child-1"}  // Missing "value"
    }));
    assert!(matches!(result, Err(SchemaError::MissingField(path)) if path.contains("value")));

    // Wrong nested type
    let result = schema.validate(&json!({
        "name": "parent",
        "child": "not an object"
    }));
    assert!(matches!(result, Err(SchemaError::TypeMismatch { .. })));
}

#[derive(Serialize, TaskOutput)]
struct DeepNestedLevel2 {
    deep_value: String,
}

#[derive(Serialize, TaskOutput)]
struct DeepNestedLevel1 {
    level2: DeepNestedLevel2,
}

#[derive(Serialize, TaskOutput)]
struct DeepNestedRoot {
    level1: DeepNestedLevel1,
}

#[test]
fn test_task_output_derive_deep_nesting() {
    let schema = DeepNestedRoot::output_schema();

    assert!(schema
        .validate(&json!({
            "level1": {
                "level2": {
                    "deep_value": "found it!"
                }
            }
        }))
        .is_ok());

    // Missing at deep level
    let result = schema.validate(&json!({
        "level1": {
            "level2": {}  // Missing deep_value
        }
    }));
    assert!(matches!(result, Err(SchemaError::MissingField(path)) if path.contains("deep_value")));
}

#[derive(Serialize, TaskOutput)]
struct WithJsonValue {
    data: serde_json::Value,
}

#[test]
fn test_task_output_derive_json_value() {
    let schema = WithJsonValue::output_schema();

    // Any object works
    assert!(schema.validate(&json!({"data": {"any": "shape"}})).is_ok());
    assert!(schema.validate(&json!({"data": {}})).is_ok());
    assert!(schema
        .validate(&json!({"data": {"nested": {"deep": 123}}}))
        .is_ok());
}

#[derive(Serialize, TaskOutput)]
struct ArrayOfNestedObjects {
    items: Vec<NestedChild>,
}

#[test]
fn test_task_output_derive_array_of_nested() {
    let schema = ArrayOfNestedObjects::output_schema();

    assert!(schema
        .validate(&json!({
            "items": [
                {"id": "1", "value": 10},
                {"id": "2", "value": 20}
            ]
        }))
        .is_ok());

    // Invalid item in array
    let result = schema.validate(&json!({
        "items": [
            {"id": "1", "value": 10},
            {"id": "2"}  // Missing value
        ]
    }));
    assert!(matches!(result, Err(SchemaError::MissingField(_))));
}

// ============================================================================
// TriggerOutput Derive Tests
// ============================================================================

#[derive(Serialize, TriggerOutput)]
struct CreateAccountTriggerOutput {
    account_id: String,
    name: String,
    region: String,
}

#[test]
fn test_trigger_output_derive_simple() {
    let schema = CreateAccountTriggerOutput::output_schema();

    assert!(schema
        .validate(&json!({
            "account_id": "acc_123",
            "name": "Test",
            "region": "us-east-1"
        }))
        .is_ok());

    // Missing field
    let result = schema.validate(&json!({"account_id": "acc_123", "name": "Test"}));
    assert!(matches!(result, Err(SchemaError::MissingField(_))));
}

#[derive(Serialize, TriggerOutput)]
struct TriggerWithOptional {
    id: String,
    metadata: Option<serde_json::Value>,
}

#[test]
fn test_trigger_output_derive_optional() {
    let schema = TriggerWithOptional::output_schema();

    // With optional
    assert!(schema
        .validate(&json!({"id": "x", "metadata": {"key": "value"}}))
        .is_ok());

    // Without optional
    assert!(schema.validate(&json!({"id": "x"})).is_ok());
}

#[derive(Serialize, TriggerOutput)]
struct TriggerChildOutput {
    child_id: String,
}

#[derive(Serialize, TriggerOutput)]
struct TriggerParentOutput {
    parent_name: String,
    child: TriggerChildOutput,
}

#[test]
fn test_trigger_output_derive_nested() {
    let schema = TriggerParentOutput::output_schema();

    assert!(schema
        .validate(&json!({
            "parent_name": "parent",
            "child": {"child_id": "c1"}
        }))
        .is_ok());
}

// ============================================================================
// Schema Validation Integration with Scheduler
// ============================================================================

fn create_dag_with_output_schema(
    name: &str,
    task_name: &str,
    schema: OutputSchema,
) -> pergamini_orchestrator::dag::Dag {
    let mut dag = pergamini_orchestrator::dag::Dag::new(name).with_version("1.0");

    let ctx = test_dag_context();
    let mut task = TaskDefinition::new(
        task_name,
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    task.output_schema = Some(schema);
    dag.add_task(task);

    dag
}

#[tokio::test]
async fn test_get_schema_mismatch_tasks_detects_mismatch() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let schema = OutputSchema::object([
        ("required_field", SchemaField::required(SchemaType::String)),
        ("count", SchemaField::required(SchemaType::Number)),
    ]);

    let dag = create_dag_with_output_schema("mismatch_test", "my_task", schema);
    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // Simulate completed task with mismatched result (missing count)
    let mut task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    task_states[0].status = TaskStatus::Completed;
    task_states[0].result = Some(json!({"required_field": "value"})); // Missing "count"
    scheduler
        .backend()
        .set(
            TASK_STATES_COLLECTION,
            &task_states[0].storage_key(),
            &task_states[0],
        )
        .await
        .unwrap();

    let task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    let mismatched = get_schema_mismatch_tasks(&task_states, &dag);

    assert_eq!(mismatched.len(), 1);
    assert_eq!(mismatched[0], "my_task");
}

#[tokio::test]
async fn test_get_schema_mismatch_tasks_no_mismatch() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let schema = OutputSchema::object([
        ("status", SchemaField::required(SchemaType::String)),
        ("count", SchemaField::required(SchemaType::Number)),
    ]);

    let dag = create_dag_with_output_schema("no_mismatch", "task", schema);
    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // Task completed with matching result
    let mut task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    task_states[0].status = TaskStatus::Completed;
    task_states[0].result = Some(json!({"status": "done", "count": 42}));
    scheduler
        .backend()
        .set(
            TASK_STATES_COLLECTION,
            &task_states[0].storage_key(),
            &task_states[0],
        )
        .await
        .unwrap();

    let task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    let mismatched = get_schema_mismatch_tasks(&task_states, &dag);

    assert!(mismatched.is_empty());
}

#[tokio::test]
async fn test_get_schema_mismatch_tasks_type_mismatch() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let schema = OutputSchema::object([("port", SchemaField::required(SchemaType::Number))]);

    let dag = create_dag_with_output_schema("type_mismatch", "task", schema);
    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // Task completed with wrong type (string instead of number)
    let mut task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    task_states[0].status = TaskStatus::Completed;
    task_states[0].result = Some(json!({"port": "5432"})); // String, not number
    scheduler
        .backend()
        .set(
            TASK_STATES_COLLECTION,
            &task_states[0].storage_key(),
            &task_states[0],
        )
        .await
        .unwrap();

    let task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    let mismatched = get_schema_mismatch_tasks(&task_states, &dag);

    assert_eq!(mismatched.len(), 1);
}

// ============================================================================
// rerun_on_schema_mismatch Mode Tests
// ============================================================================

#[tokio::test]
async fn test_rerun_on_schema_mismatch_resets_task() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let schema = OutputSchema::object([("new_field", SchemaField::required(SchemaType::String))]);

    let mut dag = pergamini_orchestrator::dag::Dag::new("rerun_test")
        .with_version("1.0")
        .with_rerun_on_schema_mismatch(true);

    let ctx = test_dag_context();
    let mut task = TaskDefinition::new(
        "task",
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    task.output_schema = Some(schema);
    dag.add_task(task);

    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // Mark task completed with old result (missing new_field)
    let mut task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    task_states[0].status = TaskStatus::Completed;
    task_states[0].result = Some(json!({"old_field": "value"}));
    scheduler
        .backend()
        .set(
            TASK_STATES_COLLECTION,
            &task_states[0].storage_key(),
            &task_states[0],
        )
        .await
        .unwrap();

    // Set execution to Running
    let mut execution = scheduler
        .get_execution(&execution_id)
        .await
        .unwrap()
        .unwrap();
    execution.status = DagStatus::Running;
    scheduler
        .backend()
        .set(
            DAG_EXECUTIONS_COLLECTION,
            &execution.id.to_string(),
            &execution,
        )
        .await
        .unwrap();

    // Resume with DAG - should reset mismatched task
    let _ = scheduler.resume_with_dag(&execution_id, &dag).await;

    let task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    assert_eq!(
        task_states[0].status,
        TaskStatus::Pending,
        "Task should be reset due to schema mismatch"
    );
}

#[tokio::test]
async fn test_rerun_on_schema_mismatch_keeps_matching_tasks() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let schema = OutputSchema::object([("status", SchemaField::required(SchemaType::String))]);

    let mut dag = pergamini_orchestrator::dag::Dag::new("keep_test")
        .with_version("1.0")
        .with_rerun_on_schema_mismatch(true);

    let ctx = test_dag_context();
    let mut task = TaskDefinition::new(
        "task",
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    task.output_schema = Some(schema);
    dag.add_task(task);

    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // Mark task completed with matching result
    let mut task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    task_states[0].status = TaskStatus::Completed;
    task_states[0].result = Some(json!({"status": "done"}));
    task_states[0].completed_at = Some(chrono::Utc::now());
    scheduler
        .backend()
        .set(
            TASK_STATES_COLLECTION,
            &task_states[0].storage_key(),
            &task_states[0],
        )
        .await
        .unwrap();

    // Set execution to Running
    let mut execution = scheduler
        .get_execution(&execution_id)
        .await
        .unwrap()
        .unwrap();
    execution.status = DagStatus::Running;
    scheduler
        .backend()
        .set(
            DAG_EXECUTIONS_COLLECTION,
            &execution.id.to_string(),
            &execution,
        )
        .await
        .unwrap();

    // Resume - task should stay Completed (schema matches)
    let _ = scheduler.resume_with_dag(&execution_id, &dag).await;

    let task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    assert_eq!(
        task_states[0].status,
        TaskStatus::Completed,
        "Task should remain completed when schema matches"
    );
}

// ============================================================================
// Input Schema Mismatch Detection
// ============================================================================

fn create_dag_with_input_schema(
    name: &str,
    task_name: &str,
    input_schema: OutputSchema,
) -> pergamini_orchestrator::dag::Dag {
    let mut dag = pergamini_orchestrator::dag::Dag::new(name).with_version("1.0");

    let ctx = test_dag_context();
    let mut task = TaskDefinition::new(
        task_name,
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    task.input_schema = Some(input_schema);
    dag.add_task(task);

    dag
}

#[tokio::test]
async fn test_get_input_schema_mismatch_detects_missing_trigger_field() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    // Task expects "required_field" but trigger output won't have it
    let input_schema = OutputSchema::object([
        (
            "_trigger_test",
            SchemaField::required(SchemaType::AnyObject),
        ),
        ("required_field", SchemaField::required(SchemaType::String)),
    ]);

    let dag = create_dag_with_input_schema("input_test", "task", input_schema);
    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // Modify execution payload to include trigger output without required_field
    // Trigger output is stored as "_trigger_{name}" in payload
    let mut execution = scheduler
        .get_execution(&execution_id)
        .await
        .unwrap()
        .unwrap();
    let mut payload = serde_json::Map::new();
    payload.insert(
        "_trigger_test".to_string(),
        json!({"other_field": "value"}), // Missing required_field
    );
    payload.insert("_dag".to_string(), json!({}));
    payload.insert("_ctx".to_string(), json!({}));
    execution.payload = serde_json::Value::Object(payload);

    scheduler
        .backend()
        .set(
            DAG_EXECUTIONS_COLLECTION,
            &execution.id.to_string(),
            &execution,
        )
        .await
        .unwrap();

    let task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    let mismatched = get_input_schema_mismatch_tasks(&task_states, &dag, &execution);

    assert_eq!(mismatched.len(), 1);
    assert_eq!(mismatched[0], "task");
}

// ============================================================================
// Edge Cases
// ============================================================================

#[test]
fn test_schema_with_extra_fields_in_value() {
    // Schema should allow extra fields not in schema
    let schema = OutputSchema::object([("required", SchemaField::required(SchemaType::String))]);

    let result = schema.validate(&json!({
        "required": "value",
        "extra1": 123,
        "extra2": {"nested": true}
    }));
    assert!(result.is_ok());
}

#[test]
fn test_schema_empty_object_matches_any_object() {
    let schema = OutputSchema::new(SchemaType::AnyObject);

    assert!(schema.validate(&json!({})).is_ok());
    assert!(schema
        .validate(&json!({"any": "fields", "work": 123}))
        .is_ok());
}

#[test]
fn test_schema_empty_array_matches_typed_array() {
    let schema = OutputSchema::new(SchemaType::Array(Box::new(SchemaType::String)));

    assert!(schema.validate(&json!([])).is_ok());
}

#[test]
fn test_schema_null_in_array() {
    // Null values in typed arrays should fail
    let schema = OutputSchema::new(SchemaType::Array(Box::new(SchemaType::String)));

    let result = schema.validate(&json!(["a", null, "b"]));
    assert!(matches!(result, Err(SchemaError::TypeMismatch { .. })));
}
