//! Test 1.5: Diamond Pattern
//!
//! Validates the diamond pattern:
//! ```text
//!        ┌──▶ B ──┐
//!    A ──┤        ├──▶ D
//!        └──▶ C ──┘
//! ```
//! This tests both fan-out (A to B,C) and fan-in (B,C to D).

use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
use serde_json::json;
use std::collections::HashSet;

#[dag(name = "diamond_dag", version = "1.0", auto_register = false)]
pub struct DiamondDag {
    pub value: String,
}

#[task(dag = DiamondDag, idempotent = true)]
pub async fn task_a(_ctx: &DiamondDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({"result": "a"}))
}

#[task(dag = DiamondDag, depends_on = [task_a], idempotent = true)]
pub async fn task_b(_ctx: &DiamondDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({"result": "b"}))
}

#[task(dag = DiamondDag, depends_on = [task_a], idempotent = true)]
pub async fn task_c(_ctx: &DiamondDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({"result": "c"}))
}

#[task(dag = DiamondDag, depends_on = [task_b, task_c], idempotent = true)]
pub async fn task_d(_ctx: &DiamondDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({"result": "d"}))
}

#[test]
fn test_diamond_dag_structure() {
    let dag = DiamondDag {
        value: "test".into(),
    }
    .into_dag();

    assert_eq!(dag.name, "diamond_dag");
    assert_eq!(dag.task_count(), 4);
}

#[test]
fn test_only_task_a_initially_ready() {
    let dag = DiamondDag {
        value: "test".into(),
    }
    .into_dag();

    let completed = HashSet::new();
    let ready = dag.ready_tasks(&completed);

    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "task_a");
}

#[test]
fn test_b_and_c_ready_after_a_completes() {
    let dag = DiamondDag {
        value: "test".into(),
    }
    .into_dag();

    let task_a_id = dag
        .tasks
        .values()
        .find(|t| t.name == "task_a")
        .map(|t| t.id)
        .unwrap();

    let mut completed = HashSet::new();
    completed.insert(task_a_id);

    let ready = dag.ready_tasks(&completed);

    // Both B and C should be ready (fan-out)
    assert_eq!(ready.len(), 2);
    let ready_names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
    assert!(ready_names.contains(&"task_b"));
    assert!(ready_names.contains(&"task_c"));
}

#[test]
fn test_d_not_ready_until_both_b_and_c_complete() {
    let dag = DiamondDag {
        value: "test".into(),
    }
    .into_dag();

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
    let task_c_id = dag
        .tasks
        .values()
        .find(|t| t.name == "task_c")
        .map(|t| t.id)
        .unwrap();

    // Only A and B complete - D should NOT be ready
    let mut completed = HashSet::new();
    completed.insert(task_a_id);
    completed.insert(task_b_id);

    let ready = dag.ready_tasks(&completed);
    let ready_names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
    assert!(
        !ready_names.contains(&"task_d"),
        "D should not be ready when only B is done"
    );
    assert!(ready_names.contains(&"task_c"), "C should still be ready");

    // Now complete C as well - D should be ready
    completed.insert(task_c_id);

    let ready = dag.ready_tasks(&completed);
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "task_d");
}

#[test]
fn test_diamond_dependency_structure() {
    let dag = DiamondDag {
        value: "test".into(),
    }
    .into_dag();

    // task_a has no dependencies
    let task_a = dag.tasks.values().find(|t| t.name == "task_a").unwrap();
    assert!(task_a.depends_on.is_empty());

    // task_b and task_c each depend on task_a (1 dependency)
    let task_b = dag.tasks.values().find(|t| t.name == "task_b").unwrap();
    assert_eq!(task_b.depends_on.len(), 1);

    let task_c = dag.tasks.values().find(|t| t.name == "task_c").unwrap();
    assert_eq!(task_c.depends_on.len(), 1);

    // task_d depends on both task_b and task_c (2 dependencies)
    let task_d = dag.tasks.values().find(|t| t.name == "task_d").unwrap();
    assert_eq!(task_d.depends_on.len(), 2);
}
