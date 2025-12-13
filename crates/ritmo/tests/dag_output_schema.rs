#![cfg(feature = "integration")]
//! Tests for output schema validation.
//!
//! Verifies that the #[derive(TaskOutput)] works correctly and that
//! schema validation functions properly.

use pergamini_orchestrator::{dag, task, TaskContext, TaskOutput, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Deserialize)]
#[dag(name = "schema_test", version = "1.0", auto_register = false)]
struct SchemaTestDag {
    #[allow(dead_code)]
    pub tenant_id: String,
}

// Output type with schema derived via TaskOutput
#[derive(Serialize, TaskOutput)]
struct DatabaseOutput {
    db_url: String,
    db_name: String,
    port: u32,
}

// Task with typed output
#[task(dag = SchemaTestDag, idempotent = true)]
async fn create_database(_ctx: TaskContext<SchemaTestDag>) -> TaskResult<DatabaseOutput> {
    Ok(DatabaseOutput {
        db_url: "postgres://localhost/test".to_string(),
        db_name: "test_db".to_string(),
        port: 5432,
    })
}

// Nested metadata struct
#[derive(Serialize, TaskOutput)]
struct MigrationMetadata {
    created_by: String,
    version: u32,
}

// Complex output type with arrays and nested objects
#[derive(Serialize, TaskOutput)]
struct MigrationOutput {
    success: bool,
    records_processed: u32,
    tags: Vec<String>,
    metadata: MigrationMetadata,
    notes: Option<String>,
}

// Task with complex output schema
#[task(dag = SchemaTestDag, idempotent = true, depends_on = [create_database])]
async fn run_migrations(_ctx: TaskContext<SchemaTestDag>) -> TaskResult<MigrationOutput> {
    Ok(MigrationOutput {
        success: true,
        records_processed: 42,
        tags: vec!["migration".to_string(), "v1".to_string()],
        metadata: MigrationMetadata {
            created_by: "system".to_string(),
            version: 1,
        },
        notes: None, // optional field
    })
}

// Task without output schema (uses serde_json::Value, default behavior)
#[task(dag = SchemaTestDag, depends_on = [run_migrations], idempotent = true)]
async fn cleanup(_ctx: TaskContext<SchemaTestDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({"cleaned": true}))
}

#[test]
fn test_database_output_schema() {
    let schema = DatabaseOutput::output_schema();

    // Validate a correct result
    let valid_result = json!({
        "db_url": "postgres://localhost/test",
        "db_name": "test_db",
        "port": 5432
    });
    assert!(schema.validate(&valid_result).is_ok());

    // Validate an incorrect result (missing field)
    let invalid_result = json!({
        "db_url": "postgres://localhost/test",
        "db_name": "test_db"
        // missing port
    });
    assert!(schema.validate(&invalid_result).is_err());

    // Validate an incorrect result (wrong type)
    let wrong_type = json!({
        "db_url": "postgres://localhost/test",
        "db_name": "test_db",
        "port": "5432"  // should be number, not string
    });
    assert!(schema.validate(&wrong_type).is_err());
}

#[test]
fn test_migration_output_schema() {
    let schema = MigrationOutput::output_schema();

    // Valid result with all required fields
    let valid = json!({
        "success": true,
        "records_processed": 100,
        "tags": ["a", "b", "c"],
        "metadata": {
            "created_by": "admin",
            "version": 2
        }
    });
    assert!(schema.validate(&valid).is_ok());

    // Valid result with optional field
    let with_optional = json!({
        "success": false,
        "records_processed": 0,
        "tags": [],
        "metadata": {
            "created_by": "test",
            "version": 1
        },
        "notes": "This is a note"
    });
    assert!(schema.validate(&with_optional).is_ok());

    // Invalid: wrong type in array
    let wrong_array = json!({
        "success": true,
        "records_processed": 10,
        "tags": [1, 2, 3],  // should be strings
        "metadata": {
            "created_by": "system",
            "version": 1
        }
    });
    assert!(schema.validate(&wrong_array).is_err());

    // Invalid: missing nested field
    let missing_nested = json!({
        "success": true,
        "records_processed": 10,
        "tags": ["ok"],
        "metadata": {
            "created_by": "system"
            // missing version
        }
    });
    assert!(schema.validate(&missing_nested).is_err());
}

#[test]
fn test_dag_builds_with_schema_tasks() {
    let dag_instance = SchemaTestDag {
        tenant_id: "test-123".to_string(),
    };

    let dag = dag_instance.into_dag();
    assert_eq!(dag.name, "schema_test");
    assert_eq!(dag.tasks.len(), 3);
}

#[test]
fn snapshot_dag_with_output_schemas() {
    let dag_instance = SchemaTestDag {
        tenant_id: "test-tenant".to_string(),
    };

    let dag = dag_instance.into_dag();
    let graph = dag.task_graph();

    // Note: output_schema is now derived from the return type via #[derive(TaskOutput)]
    // The task registration no longer stores the schema - it's available on the type itself.
    // This test verifies the DAG structure is correct.

    // Generate snapshot to verify DAG structure
    insta::assert_yaml_snapshot!("schema_test_dag_v1", graph);
}
