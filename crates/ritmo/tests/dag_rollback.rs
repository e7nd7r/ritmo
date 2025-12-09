//! Test 3.1-3.2: Rollback Pairing and Structure
//!
//! Validates that rollback tasks are correctly linked to their forward tasks.

use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
use serde_json::json;

#[dag(name = "rollback_dag", version = "1.0", auto_register = false)]
pub struct RollbackDag {
    pub value: String,
}

// Forward tasks
#[task(dag = RollbackDag)]
pub async fn create_database(_ctx: &RollbackDag, _events: EventSender) -> TaskResult {
    Ok(json!({"database": "created"}))
}

#[task(dag = RollbackDag, depends_on = [create_database])]
pub async fn run_migrations(_ctx: &RollbackDag, _events: EventSender) -> TaskResult {
    Ok(json!({"migrations": "done"}))
}

// Rollback tasks
#[task(dag = RollbackDag, rollback_for = create_database)]
pub async fn delete_database(_ctx: &RollbackDag, _events: EventSender) -> TaskResult {
    Ok(json!({"database": "deleted"}))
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
fn test_rollback_task_is_linked() {
    let dag = RollbackDag {
        value: "test".into(),
    }
    .into_dag();

    let delete_db = dag
        .tasks
        .values()
        .find(|t| t.name == "delete_database")
        .unwrap();

    assert_eq!(
        delete_db.rollback_for,
        Some("create_database".to_string()),
        "delete_database should be rollback_for create_database"
    );
}

#[test]
fn test_forward_task_has_no_rollback_for() {
    let dag = RollbackDag {
        value: "test".into(),
    }
    .into_dag();

    let create_db = dag
        .tasks
        .values()
        .find(|t| t.name == "create_database")
        .unwrap();

    assert!(
        create_db.rollback_for.is_none(),
        "Forward task should not have rollback_for set"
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
        run_migrations.rollback_for.is_none(),
        "run_migrations should not have rollback_for"
    );

    // Also verify there's no task with rollback_for = "run_migrations"
    let rollback_for_migrations = dag
        .tasks
        .values()
        .find(|t| t.rollback_for.as_deref() == Some("run_migrations"));

    assert!(
        rollback_for_migrations.is_none(),
        "No task should be rollback_for run_migrations"
    );
}

#[test]
fn test_dag_has_rollback_tasks() {
    let dag = RollbackDag {
        value: "test".into(),
    }
    .into_dag();

    let has_rollback = dag.tasks.values().any(|t| t.rollback_for.is_some());
    assert!(has_rollback, "DAG should have at least one rollback task");
}
