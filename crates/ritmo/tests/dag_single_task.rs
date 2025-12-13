#![cfg(feature = "integration")]
//! Test 1.1: Single Task DAG
//!
//! Validates that a DAG with a single task compiles and works correctly.

use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
use serde_json::json;
use std::collections::HashSet;

#[dag(name = "single_task_dag", version = "1.0", auto_register = false)]
pub struct SingleTaskDag {
    pub value: String,
}

#[task(dag = SingleTaskDag, idempotent = true)]
pub async fn only_task(
    _ctx: &SingleTaskDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"result": "done"}))
}

#[test]
fn test_single_task_dag_structure() {
    let dag = SingleTaskDag {
        value: "test".into(),
    }
    .into_dag();

    assert_eq!(dag.name, "single_task_dag");
    assert_eq!(dag.version, "1.0");
    assert_eq!(dag.task_count(), 1);
}

#[test]
fn test_single_task_has_no_dependencies() {
    let dag = SingleTaskDag {
        value: "test".into(),
    }
    .into_dag();

    let task = dag.tasks.values().next().unwrap();
    assert_eq!(task.name, "only_task");
    assert!(task.depends_on.is_empty());
}

#[test]
fn test_single_task_is_immediately_ready() {
    let dag = SingleTaskDag {
        value: "test".into(),
    }
    .into_dag();

    let completed = HashSet::new();
    let ready = dag.ready_tasks(&completed);

    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "only_task");
}
