#![cfg(feature = "integration")]
//! Example snapshot tests for DAG task graphs.
//!
//! These tests demonstrate how to use insta for snapshot testing DAG structures.
//! When a test fails due to a changed task graph, run `cargo insta review`
//! to interactively accept or reject the changes.
//!
//! # Purpose
//!
//! Snapshot tests ensure that minor version updates don't accidentally change
//! the task graph structure. If a change is intentional (e.g., adding a new task),
//! the developer must explicitly acknowledge it.

use pergamini_orchestrator::test_utils::{dummy_factory, test_dag_context};
use pergamini_orchestrator::{Dag, RetryConfig, TaskDefinition};
use serde_json::json;
use std::sync::Arc;

/// Create a simple linear DAG: A -> B -> C
fn create_linear_dag() -> Dag {
    let mut dag = Dag::new("linear_example").with_version("1.0");
    let ctx = test_dag_context();

    let task_a = TaskDefinition::new(
        "create_resource",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    )
    .with_idempotent(true);
    let task_b = TaskDefinition::new(
        "configure_resource",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    )
    .with_idempotent(true);
    let task_c = TaskDefinition::new(
        "verify_resource",
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    )
    .with_idempotent(true);

    let id_a = dag.add_task(task_a);
    let id_b = dag.add_task(task_b);
    let id_c = dag.add_task(task_c);

    dag.add_dependency(id_b, id_a);
    dag.add_dependency(id_c, id_b);

    dag
}

/// Create a diamond DAG:
///       A
///      / \
///     B   C
///      \ /
///       D
fn create_diamond_dag() -> Dag {
    let mut dag = Dag::new("diamond_example").with_version("2.0");
    let ctx = test_dag_context();

    let task_a = TaskDefinition::new(
        "start",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    )
    .with_idempotent(true);
    let task_b = TaskDefinition::new(
        "path_one",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    )
    .with_idempotent(true);
    let task_c = TaskDefinition::new(
        "path_two",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    )
    .with_idempotent(true);
    let task_d = TaskDefinition::new(
        "finish",
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    )
    .with_idempotent(true);

    let id_a = dag.add_task(task_a);
    let id_b = dag.add_task(task_b);
    let id_c = dag.add_task(task_c);
    let id_d = dag.add_task(task_d);

    dag.add_dependency(id_b, id_a);
    dag.add_dependency(id_c, id_a);
    dag.add_dependency(id_d, id_b);
    dag.add_dependency(id_d, id_c);

    dag
}

/// Create a DAG with rollback tasks
fn create_rollback_dag() -> Dag {
    let mut dag = Dag::new("rollback_example")
        .with_version("1.5")
        .with_max_attempts(3);
    let ctx = test_dag_context();

    // Forward task with rollback_task pointing to delete_database
    let create = TaskDefinition::new(
        "create_database",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        Some("delete_database"),
        dummy_factory,
    );
    // Idempotent task with no rollback needed
    let migrate = TaskDefinition::new(
        "run_migrations",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    )
    .with_idempotent(true);
    // Rollback task marked as is_rollback
    let rollback_create = TaskDefinition::new(
        "delete_database",
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    )
    .with_rollback(true)
    .with_idempotent(true);

    let id_create = dag.add_task(create);
    dag.add_task(migrate);
    dag.add_task(rollback_create);

    dag.add_dependency(
        dag.tasks
            .keys()
            .find(|id| dag.tasks[id].name == "run_migrations")
            .copied()
            .unwrap(),
        id_create,
    );

    dag
}

// ============================================================================
// Snapshot Tests
// ============================================================================

#[test]
fn snapshot_linear_dag() {
    let dag = create_linear_dag();
    insta::assert_yaml_snapshot!("linear_dag_v1", dag.task_graph());
}

#[test]
fn snapshot_diamond_dag() {
    let dag = create_diamond_dag();
    insta::assert_yaml_snapshot!("diamond_dag_v2", dag.task_graph());
}

#[test]
fn snapshot_rollback_dag() {
    let dag = create_rollback_dag();
    insta::assert_yaml_snapshot!("rollback_dag_v1_5", dag.task_graph());
}

// ============================================================================
// Property Tests (non-snapshot)
// ============================================================================

#[test]
fn task_graph_is_deterministic() {
    // Create the same DAG multiple times and verify identical output
    let graph1 = create_linear_dag().task_graph();
    let graph2 = create_linear_dag().task_graph();
    let graph3 = create_linear_dag().task_graph();

    assert_eq!(graph1, graph2);
    assert_eq!(graph2, graph3);
}

#[test]
fn task_graph_preserves_structure() {
    let dag = create_diamond_dag();
    let graph = dag.task_graph();

    // Verify structure is preserved
    assert_eq!(graph.dag_name, "diamond_example");
    assert_eq!(graph.dag_version, "2.0");
    assert_eq!(graph.task_count(), 4);

    // Verify dependencies
    let finish = graph.get_task("finish").unwrap();
    assert!(finish.depends_on.contains(&"path_one".to_string()));
    assert!(finish.depends_on.contains(&"path_two".to_string()));
}
