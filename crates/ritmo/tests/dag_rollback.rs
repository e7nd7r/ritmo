#![cfg(feature = "integration")]
//! Test 3.1-3.2: Rollback Pairing and Structure
//!
//! Validates that rollback tasks are correctly linked to their forward tasks.

use pergamini_orchestrator::{dag, rollback_task, task, EventSender, TaskResult};
use serde_json::json;

#[dag(name = "rollback_dag", version = "1.0", auto_register = false)]
pub struct RollbackDag {
    pub value: String,
}

// Rollback task - must be defined before forward task references it
#[rollback_task(dag = RollbackDag)]
pub async fn delete_database(
    _ctx: &RollbackDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"database": "deleted"}))
}

// Forward tasks
#[task(dag = RollbackDag, rollback = delete_database)]
pub async fn create_database(
    _ctx: &RollbackDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"database": "created"}))
}

#[task(dag = RollbackDag, depends_on = [create_database], idempotent = true)]
pub async fn run_migrations(
    _ctx: &RollbackDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"migrations": "done"}))
}

// Note: run_migrations has no rollback - it's idempotent

#[test]
fn test_rollback_dag_structure() {
    let dag = RollbackDag {
        value: "test".into(),
    }
    .into_dag();

    assert_eq!(dag.name, "rollback_dag");
    assert_eq!(dag.task_count(), 3);
}

#[test]
fn test_forward_task_has_rollback() {
    let dag = RollbackDag {
        value: "test".into(),
    }
    .into_dag();

    let create_db = dag
        .tasks
        .values()
        .find(|t| t.name == "create_database")
        .unwrap();

    assert_eq!(
        create_db.rollback_task,
        Some("delete_database".to_string()),
        "create_database should have rollback_task = delete_database"
    );
}

#[test]
fn test_rollback_task_is_marked() {
    let dag = RollbackDag {
        value: "test".into(),
    }
    .into_dag();

    let delete_db = dag
        .tasks
        .values()
        .find(|t| t.name == "delete_database")
        .unwrap();

    assert!(
        delete_db.is_rollback,
        "delete_database should be marked as a rollback task"
    );
    assert!(
        delete_db.is_idempotent,
        "Rollback tasks should be implicitly idempotent"
    );
    assert!(
        delete_db.rollback_task.is_none(),
        "Rollback tasks should not have their own rollback"
    );
}

#[test]
fn test_rollback_task_has_no_explicit_dependencies() {
    let dag = RollbackDag {
        value: "test".into(),
    }
    .into_dag();

    let delete_db = dag
        .tasks
        .values()
        .find(|t| t.name == "delete_database")
        .unwrap();

    assert!(
        delete_db.depends_on.is_empty(),
        "Rollback tasks should not have explicit dependencies"
    );
}

#[test]
fn test_idempotent_task_has_no_rollback() {
    let dag = RollbackDag {
        value: "test".into(),
    }
    .into_dag();

    let run_migrations = dag
        .tasks
        .values()
        .find(|t| t.name == "run_migrations")
        .unwrap();

    assert!(
        run_migrations.rollback_task.is_none(),
        "run_migrations should not have rollback_task"
    );
    assert!(
        run_migrations.is_idempotent,
        "run_migrations should be idempotent"
    );
}

#[test]
fn test_dag_has_rollback_tasks() {
    let dag = RollbackDag {
        value: "test".into(),
    }
    .into_dag();

    let has_rollback = dag.tasks.values().any(|t| t.is_rollback);
    assert!(has_rollback, "DAG should have at least one rollback task");

    let has_forward_with_rollback = dag.tasks.values().any(|t| t.rollback_task.is_some());
    assert!(
        has_forward_with_rollback,
        "DAG should have at least one forward task with rollback"
    );
}
