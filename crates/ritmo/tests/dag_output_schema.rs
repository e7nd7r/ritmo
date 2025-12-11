//! Tests for output schema validation.
//!
//! Verifies that the output_schema attribute works correctly in the #[task] macro
//! and that schema validation functions properly.

use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
#[dag(name = "schema_test", version = "1.0", auto_register = false)]
struct SchemaTestDag {
    #[allow(dead_code)]
    pub tenant_id: String,
}

// Task with simple output schema
#[task(
    dag = SchemaTestDag,
    idempotent = true,
    output_schema = {
        db_url: string,
        db_name: string,
        port: number,
    }
)]
async fn create_database(
    _ctx: &SchemaTestDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({
        "db_url": "postgres://localhost/test",
        "db_name": "test_db",
        "port": 5432
    }))
}

// Task with complex output schema including arrays and nested objects
#[task(
    dag = SchemaTestDag,
    idempotent = true,
    output_schema = {
        success: boolean,
        records_processed: number,
        tags: [string],
        metadata: {
            created_by: string,
            version: number,
        },
        notes?: string,
    },
    depends_on = [create_database]
)]
async fn run_migrations(
    _ctx: &SchemaTestDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({
        "success": true,
        "records_processed": 42,
        "tags": ["migration", "v1"],
        "metadata": {
            "created_by": "system",
            "version": 1
        }
        // notes is optional, so we don't include it
    }))
}

// Task without output schema (default behavior)
#[task(dag = SchemaTestDag, depends_on = [run_migrations], idempotent = true)]
async fn cleanup(_ctx: &SchemaTestDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({"cleaned": true}))
}

#[test]
fn test_task_registration_has_output_schema() {
    use pergamini_orchestrator::get_registrations_for;

    let registrations: Vec<_> = get_registrations_for::<SchemaTestDag>().collect();

    // Find the create_database task
    let create_db = registrations
        .iter()
        .find(|r| r.task_name == "create_database")
        .expect("create_database task not found");

    // Verify it has an output schema
    let schema = (create_db.output_schema)();
    assert!(
        schema.is_some(),
        "create_database should have output schema"
    );

    let schema = schema.unwrap();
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
fn test_task_registration_complex_schema() {
    use pergamini_orchestrator::get_registrations_for;

    let registrations: Vec<_> = get_registrations_for::<SchemaTestDag>().collect();

    let run_mig = registrations
        .iter()
        .find(|r| r.task_name == "run_migrations")
        .expect("run_migrations task not found");

    let schema = (run_mig.output_schema)();
    assert!(schema.is_some(), "run_migrations should have output schema");

    let schema = schema.unwrap();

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
fn test_task_registration_no_schema() {
    use pergamini_orchestrator::get_registrations_for;

    let registrations: Vec<_> = get_registrations_for::<SchemaTestDag>().collect();

    let cleanup = registrations
        .iter()
        .find(|r| r.task_name == "cleanup")
        .expect("cleanup task not found");

    // Cleanup has no output schema
    let schema = (cleanup.output_schema)();
    assert!(schema.is_none(), "cleanup should not have output schema");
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

    // Verify output_schema is captured in TaskNode
    let create_db = graph.get_task("create_database").unwrap();
    assert!(
        create_db.output_schema.is_some(),
        "create_database should have output_schema in snapshot"
    );

    let run_mig = graph.get_task("run_migrations").unwrap();
    assert!(
        run_mig.output_schema.is_some(),
        "run_migrations should have output_schema in snapshot"
    );

    let cleanup_task = graph.get_task("cleanup").unwrap();
    assert!(
        cleanup_task.output_schema.is_none(),
        "cleanup should not have output_schema in snapshot"
    );

    // Generate snapshot to verify output_schema serialization
    insta::assert_yaml_snapshot!("schema_test_dag_v1", graph);
}
