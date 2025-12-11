//! Test 1.2: Linear Chain (A → B → C)
//!
//! Validates DAG with linear dependencies where each task depends on the previous.

use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
use serde_json::json;
use std::collections::HashSet;

#[dag(name = "linear_chain", version = "1.0", auto_register = false)]
pub struct ChainDag {
    pub value: String,
}

#[task(dag = ChainDag, idempotent = true)]
pub async fn task_a(_ctx: &ChainDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({"result": "a"}))
}

#[task(dag = ChainDag, depends_on = [task_a], idempotent = true)]
pub async fn task_b(_ctx: &ChainDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({"result": "b"}))
}

#[task(dag = ChainDag, depends_on = [task_b], idempotent = true)]
pub async fn task_c(_ctx: &ChainDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({"result": "c"}))
}

#[test]
fn test_linear_chain_structure() {
    let dag = ChainDag {
        value: "test".into(),
    }
    .into_dag();

    assert_eq!(dag.name, "linear_chain");
    assert_eq!(dag.task_count(), 3);
}

#[test]
fn test_only_task_a_initially_ready() {
    let dag = ChainDag {
        value: "test".into(),
    }
    .into_dag();

    let completed = HashSet::new();
    let ready = dag.ready_tasks(&completed);

    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "task_a");
}

#[test]
fn test_task_b_ready_after_a_completes() {
    let dag = ChainDag {
        value: "test".into(),
    }
    .into_dag();

    // Find task_a's ID
    let task_a_id = dag
        .tasks
        .values()
        .find(|t| t.name == "task_a")
        .map(|t| t.id)
        .unwrap();

    let mut completed = HashSet::new();
    completed.insert(task_a_id);

    let ready = dag.ready_tasks(&completed);

    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "task_b");
}

#[test]
fn test_task_c_ready_after_b_completes() {
    let dag = ChainDag {
        value: "test".into(),
    }
    .into_dag();

    // Find task IDs
    let task_a_id = dag
        .tasks
        .values()
        .find(|t| t.name == "task_a")
        .map(|t| t.id)
        .unwrap();
    let task_b_id = dag
        .tasks
        .values()
        .find(|t| t.name == "task_b")
        .map(|t| t.id)
        .unwrap();

    let mut completed = HashSet::new();
    completed.insert(task_a_id);
    completed.insert(task_b_id);

    let ready = dag.ready_tasks(&completed);

    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "task_c");
}

#[test]
fn test_dependency_order() {
    let dag = ChainDag {
        value: "test".into(),
    }
    .into_dag();

    // task_a has no dependencies
    let task_a = dag.tasks.values().find(|t| t.name == "task_a").unwrap();
    assert!(task_a.depends_on.is_empty());

    // task_b depends on task_a
    let task_b = dag.tasks.values().find(|t| t.name == "task_b").unwrap();
    assert_eq!(task_b.depends_on.len(), 1);

    // task_c depends on task_b
    let task_c = dag.tasks.values().find(|t| t.name == "task_c").unwrap();
    assert_eq!(task_c.depends_on.len(), 1);
}
