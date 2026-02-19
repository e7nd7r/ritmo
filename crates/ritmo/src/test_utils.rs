//! Test utilities for the orchestrator crate.
//!
//! This module provides common test helpers including:
//! - Pre-built DAG topologies for testing dependency resolution
//! - Helper functions for task state manipulation
//! - Dummy factories for unit tests

use std::any::Any;
use std::sync::Arc;

use futures::future::BoxFuture;
use serde_json::json;

use crate::dag::{Dag, TaskDefinition};
use crate::executor::{ExecutorConfig, LocalExecutor};
use crate::registry::DagRegistry;
use crate::transport::{ChannelClientFactory, ChannelServerTransport};
use crate::types::{RetryConfig, TaskId};
use crate::ExecutionContext;

/// Dummy DAG context for test DAGs.
#[derive(Clone)]
pub struct TestDagContext;

/// A dummy factory that always succeeds with an empty JSON object.
pub fn dummy_factory(
    _ctx: ExecutionContext,
    _dag: Arc<dyn Any + Send + Sync>,
) -> BoxFuture<'static, crate::TaskResult<serde_json::Value>> {
    Box::pin(async { Ok(json!({})) })
}

/// Create a test DAG context.
pub fn test_dag_context() -> Arc<dyn Any + Send + Sync> {
    Arc::new(TestDagContext)
}

// ============================================================================
// Pre-built DAG topologies
// ============================================================================

/// Creates a simple DAG with 3 tasks:
///
/// ```text
///        ┌───┐
///        │ A │
///        └─┬─┘
///       ┌──┴──┐
///       ▼     ▼
///     ┌───┐ ┌───┐
///     │ B │ │ C │
///     └───┘ └───┘
/// ```
///
/// - A has no dependencies (root)
/// - B depends on A
/// - C depends on A
pub fn create_simple_dag() -> Dag {
    let mut dag = Dag::new("simple").with_version("1.0");
    let ctx = test_dag_context();

    let task_a = TaskDefinition::new(
        "A",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_b = TaskDefinition::new(
        "B",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_c = TaskDefinition::new(
        "C",
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );

    let id_a = dag.add_task(task_a);
    let id_b = dag.add_task(task_b);
    let id_c = dag.add_task(task_c);

    dag.add_dependency(id_b, id_a);
    dag.add_dependency(id_c, id_a);

    dag
}

/// Creates a diamond-shaped DAG:
///
/// ```text
///        ┌───┐
///        │ A │
///        └─┬─┘
///       ┌──┴──┐
///       ▼     ▼
///     ┌───┐ ┌───┐
///     │ B │ │ C │
///     └─┬─┘ └─┬─┘
///       └──┬──┘
///          ▼
///        ┌───┐
///        │ D │
///        └───┘
/// ```
///
/// - A is the root
/// - B and C depend on A (can run in parallel)
/// - D depends on both B and C (waits for both)
pub fn create_diamond_dag() -> Dag {
    let mut dag = Dag::new("diamond").with_version("1.0");
    let ctx = test_dag_context();

    let task_a = TaskDefinition::new(
        "A",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_b = TaskDefinition::new(
        "B",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_c = TaskDefinition::new(
        "C",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_d = TaskDefinition::new(
        "D",
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );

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

/// Creates a fan-out DAG (one task spawns many):
///
/// ```text
///                 ┌───┐
///                 │ A │
///                 └─┬─┘
///        ┌────┬────┼────┬────┐
///        ▼    ▼    ▼    ▼    ▼
///      ┌───┐┌───┐┌───┐┌───┐┌───┐
///      │ B ││ C ││ D ││ E ││ F │
///      └───┘└───┘└───┘└───┘└───┘
/// ```
///
/// - A is the root
/// - B, C, D, E, F all depend on A (can run in parallel after A completes)
pub fn create_fanout_dag() -> Dag {
    let mut dag = Dag::new("fanout").with_version("1.0");
    let ctx = test_dag_context();

    let task_a = TaskDefinition::new(
        "A",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let id_a = dag.add_task(task_a);

    for name in ["B", "C", "D", "E", "F"] {
        let task = TaskDefinition::new(
            name,
            Arc::clone(&ctx),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let id = dag.add_task(task);
        dag.add_dependency(id, id_a);
    }

    dag
}

/// Creates a fan-in DAG (many tasks converge to one):
///
/// ```text
///      ┌───┐┌───┐┌───┐┌───┐┌───┐
///      │ A ││ B ││ C ││ D ││ E │
///      └─┬─┘└─┬─┘└─┬─┘└─┬─┘└─┬─┘
///        └────┴────┼────┴────┘
///                  ▼
///                ┌───┐
///                │ F │
///                └───┘
/// ```
///
/// - A, B, C, D, E are independent roots (can all run in parallel)
/// - F depends on all of them (waits for all to complete)
pub fn create_fanin_dag() -> Dag {
    let mut dag = Dag::new("fanin").with_version("1.0");
    let ctx = test_dag_context();

    let task_f = TaskDefinition::new(
        "F",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let id_f = dag.add_task(task_f);

    for name in ["A", "B", "C", "D", "E"] {
        let task = TaskDefinition::new(
            name,
            Arc::clone(&ctx),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let id = dag.add_task(task);
        dag.add_dependency(id_f, id);
    }

    dag
}

/// Creates a long chain DAG:
///
/// ```text
///      ┌───┐   ┌───┐   ┌───┐   ┌───┐   ┌───┐
///      │ A │──▶│ B │──▶│ C │──▶│ D │──▶│ E │
///      └───┘   └───┘   └───┘   └───┘   └───┘
/// ```
///
/// - Strictly sequential execution: A → B → C → D → E
pub fn create_chain_dag() -> Dag {
    let mut dag = Dag::new("chain").with_version("1.0");
    let ctx = test_dag_context();

    let task_a = TaskDefinition::new(
        "A",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let mut prev_id = dag.add_task(task_a);

    for name in ["B", "C", "D", "E"] {
        let task = TaskDefinition::new(
            name,
            Arc::clone(&ctx),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let id = dag.add_task(task);
        dag.add_dependency(id, prev_id);
        prev_id = id;
    }

    dag
}

/// Creates a DAG with two parallel branches:
///
/// ```text
///      ┌───┐         ┌───┐
///      │ A │         │ D │
///      └─┬─┘         └─┬─┘
///        ▼             ▼
///      ┌───┐         ┌───┐
///      │ B │         │ E │
///      └─┬─┘         └─┬─┘
///        ▼             ▼
///      ┌───┐         ┌───┐
///      │ C │         │ F │
///      └───┘         └───┘
/// ```
///
/// - Two completely independent chains that can run in parallel
/// - Branch 1: A → B → C
/// - Branch 2: D → E → F
pub fn create_parallel_branches_dag() -> Dag {
    let mut dag = Dag::new("parallel_branches").with_version("1.0");
    let ctx = test_dag_context();

    // Branch 1: A -> B -> C
    let task_a = TaskDefinition::new(
        "A",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_b = TaskDefinition::new(
        "B",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_c = TaskDefinition::new(
        "C",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );

    let id_a = dag.add_task(task_a);
    let id_b = dag.add_task(task_b);
    let id_c = dag.add_task(task_c);

    dag.add_dependency(id_b, id_a);
    dag.add_dependency(id_c, id_b);

    // Branch 2: D -> E -> F
    let task_d = TaskDefinition::new(
        "D",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_e = TaskDefinition::new(
        "E",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_f = TaskDefinition::new(
        "F",
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );

    let id_d = dag.add_task(task_d);
    let id_e = dag.add_task(task_e);
    let id_f = dag.add_task(task_f);

    dag.add_dependency(id_e, id_d);
    dag.add_dependency(id_f, id_e);

    dag
}

/// Creates a complex DAG with mixed patterns:
///
/// ```text
///      ┌───┐       ┌───┐
///      │ A │       │ B │
///      └─┬─┘       └─┬─┘
///        │    ┌──────┘
///        ▼    ▼
///      ┌───────┐
///      │   C   │
///      └───┬───┘
///       ┌──┴──┐
///       ▼     ▼
///     ┌───┐ ┌───┐
///     │ D │ │ E │
///     └─┬─┘ └─┬─┘
///       └──┬──┘
///          ▼
///        ┌───┐
///        │ F │
///        └───┘
/// ```
///
/// - A and B are independent roots
/// - C depends on both A and B (fan-in)
/// - D and E depend on C (fan-out)
/// - F depends on both D and E (diamond bottom)
pub fn create_complex_dag() -> Dag {
    let mut dag = Dag::new("complex").with_version("1.0");
    let ctx = test_dag_context();

    let task_a = TaskDefinition::new(
        "A",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_b = TaskDefinition::new(
        "B",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_c = TaskDefinition::new(
        "C",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_d = TaskDefinition::new(
        "D",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_e = TaskDefinition::new(
        "E",
        Arc::clone(&ctx),
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );
    let task_f = TaskDefinition::new(
        "F",
        ctx,
        json!({}),
        RetryConfig::default(),
        None,
        dummy_factory,
    );

    let id_a = dag.add_task(task_a);
    let id_b = dag.add_task(task_b);
    let id_c = dag.add_task(task_c);
    let id_d = dag.add_task(task_d);
    let id_e = dag.add_task(task_e);
    let id_f = dag.add_task(task_f);

    dag.add_dependency(id_c, id_a);
    dag.add_dependency(id_c, id_b);
    dag.add_dependency(id_d, id_c);
    dag.add_dependency(id_e, id_c);
    dag.add_dependency(id_f, id_d);
    dag.add_dependency(id_f, id_e);

    dag
}

// ============================================================================
// Task State Helpers
// ============================================================================

use chrono::Utc;
use uuid::Uuid;

use crate::state::{TaskState, TaskStatus};

/// Create TaskState records for all tasks in a DAG.
///
/// All task states are initialized to `Pending` status.
///
/// # Arguments
///
/// * `dag` - The DAG containing task definitions
/// * `execution_id` - The execution ID to associate with task states
///
/// # Example
///
/// ```ignore
/// let dag = create_simple_dag();
/// let execution_id = Uuid::now_v7();
/// let task_states = create_test_task_states(&dag, execution_id);
/// ```
pub fn create_test_task_states(dag: &Dag, execution_id: Uuid) -> Vec<TaskState> {
    dag.tasks
        .values()
        .map(|task| TaskState {
            id: Uuid::now_v7(),
            dag_execution_id: execution_id,
            task_id: task.id,
            task_name: task.name.clone(),
            status: TaskStatus::Pending,
            rollback_task: task.rollback_task.clone(),
            is_idempotent: task.is_idempotent,
            is_rollback: task.is_rollback,
            always_rerun: task.always_rerun,
            payload: task.payload.clone(),
            result: None,
            error: None,
            current_attempt: 0,
            current_attempt_id: None,
            max_attempts: task.retry_config.max_attempts,
            created_at: Utc::now(),
            started_at: None,
            completed_at: None,
        })
        .collect()
}

/// Set a task's status by name.
///
/// # Panics
///
/// Panics if the task is not found in the task states.
///
/// # Example
///
/// ```ignore
/// let dag = create_simple_dag();
/// let mut task_states = create_test_task_states(&dag, execution_id);
/// set_task_status(&mut task_states, &dag, "A", TaskStatus::Completed);
/// ```
pub fn set_task_status(task_states: &mut [TaskState], dag: &Dag, name: &str, status: TaskStatus) {
    let id = get_task_id(dag, name);
    for state in task_states.iter_mut() {
        if state.task_id == id {
            state.status = status;
            return;
        }
    }
    panic!("Task state for {} not found", name);
}

// ============================================================================
// Helper functions
// ============================================================================

/// Get task ID by name from a DAG.
///
/// # Panics
///
/// Panics if the task is not found in the DAG.
pub fn get_task_id(dag: &Dag, name: &str) -> TaskId {
    dag.tasks
        .values()
        .find(|t| t.name == name)
        .unwrap_or_else(|| panic!("Task '{}' not found in DAG '{}'", name, dag.name))
        .id
}

/// Check if a task (by name) is in a list of ready task IDs.
pub fn is_task_ready(ready: &[TaskId], dag: &Dag, name: &str) -> bool {
    let id = get_task_id(dag, name);
    ready.contains(&id)
}

// ============================================================================
// Test Executor Setup
// ============================================================================

/// Create a LocalExecutor configured for testing with channel transport.
///
/// Returns a LocalExecutor that manages its own internal event channel.
/// Use `executor.events()` to access the event receiver.
///
/// # Example
///
/// ```ignore
/// let executor = create_test_executor().await;
/// let scheduler = Scheduler::new(InMemoryBackend::new(), executor, SchedulerConfig::default());
/// ```
pub async fn create_test_executor(
) -> LocalExecutor<ChannelServerTransport, ChannelClientFactory, ()> {
    let (transport, connector) = ChannelServerTransport::new();
    let registry = Arc::new(DagRegistry::new());

    LocalExecutor::new(
        ExecutorConfig::default(),
        transport,
        connector,
        registry,
        None,
    )
    .await
    .expect("failed to create test executor")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_dag_structure() {
        let dag = create_simple_dag();
        assert_eq!(dag.tasks.len(), 3);
        assert_eq!(dag.name, "simple");
    }

    #[test]
    fn test_diamond_dag_structure() {
        let dag = create_diamond_dag();
        assert_eq!(dag.tasks.len(), 4);

        let id_d = get_task_id(&dag, "D");
        let task_d = dag.tasks.get(&id_d).unwrap();
        assert_eq!(task_d.depends_on.len(), 2);
    }

    #[test]
    fn test_fanout_dag_structure() {
        let dag = create_fanout_dag();
        assert_eq!(dag.tasks.len(), 6);
    }

    #[test]
    fn test_fanin_dag_structure() {
        let dag = create_fanin_dag();
        assert_eq!(dag.tasks.len(), 6);

        let id_f = get_task_id(&dag, "F");
        let task_f = dag.tasks.get(&id_f).unwrap();
        assert_eq!(task_f.depends_on.len(), 5);
    }

    #[test]
    fn test_chain_dag_structure() {
        let dag = create_chain_dag();
        assert_eq!(dag.tasks.len(), 5);
    }

    #[test]
    fn test_parallel_branches_dag_structure() {
        let dag = create_parallel_branches_dag();
        assert_eq!(dag.tasks.len(), 6);
    }

    #[test]
    fn test_complex_dag_structure() {
        let dag = create_complex_dag();
        assert_eq!(dag.tasks.len(), 6);
    }

    #[test]
    fn test_get_task_id() {
        let dag = create_simple_dag();
        let id = get_task_id(&dag, "A");
        assert_eq!(dag.tasks.get(&id).unwrap().name, "A");
    }

    #[test]
    #[should_panic(expected = "Task 'Z' not found")]
    fn test_get_task_id_not_found() {
        let dag = create_simple_dag();
        get_task_id(&dag, "Z");
    }
}
