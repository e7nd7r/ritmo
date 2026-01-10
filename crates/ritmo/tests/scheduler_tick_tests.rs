#![cfg(feature = "integration")]
//! Integration tests for Scheduler tick() behavior.
//!
//! Tests the scheduler's tick loop: task dispatching, dependency resolution,
//! failure handling, DAG completion, retries, and cancellation.

mod common;

use std::sync::Arc;

use pergamini_orchestrator::events::Event;
use pergamini_orchestrator::scheduler::{DagStatus, Scheduler, SchedulerConfig, TaskStatus};
use pergamini_orchestrator::storage::InMemoryBackend;
use pergamini_orchestrator::transport::{
    ChannelClientFactory, ChannelServerTransport, ClientTransport, WorkerId,
};
use pergamini_orchestrator::{
    dag, task, ExecutionId, TaskContext, TaskResult, Trigger, TriggerContext, TriggerError,
    TriggerEvent,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::oneshot;

// ============================================================================
// Test Triggers and DAGs
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TickTestInput {
    test_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TickTestOutput {
    test_id: String,
    execution_id: uuid::Uuid,
}

struct TickTestTrigger;

#[async_trait::async_trait]
impl Trigger for TickTestTrigger {
    type Input = TickTestInput;
    type Output = TickTestOutput;

    async fn execute(
        input: Self::Input,
        ctx: TriggerContext,
    ) -> Result<Self::Output, TriggerError> {
        Ok(TickTestOutput {
            test_id: input.test_id,
            execution_id: ctx.execution_id,
        })
    }
}

/// Simple linear DAG: task_a → task_b → task_c
#[dag(name = "tick_linear", version = "1.0", triggers = [TickTestTrigger])]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct TickLinearDag {
    pub test_id: String,
    pub execution_id: uuid::Uuid,
}

#[task(dag = TickLinearDag, idempotent = true)]
async fn tick_task_a(_ctx: TaskContext<TickLinearDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({"task": "a", "status": "done"}))
}

#[task(dag = TickLinearDag, depends_on = [tick_task_a], idempotent = true)]
async fn tick_task_b(_ctx: TaskContext<TickLinearDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({"task": "b", "status": "done"}))
}

#[task(dag = TickLinearDag, depends_on = [tick_task_b], idempotent = true)]
async fn tick_task_c(_ctx: TaskContext<TickLinearDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({"task": "c", "status": "done"}))
}

/// Diamond DAG: root → [left, right] → join
#[dag(name = "tick_diamond", version = "1.0", triggers = [TickTestTrigger])]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct TickDiamondDag {
    pub test_id: String,
    pub execution_id: uuid::Uuid,
}

#[task(dag = TickDiamondDag, idempotent = true)]
async fn diamond_root(_ctx: TaskContext<TickDiamondDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({"task": "root"}))
}

#[task(dag = TickDiamondDag, depends_on = [diamond_root], idempotent = true)]
async fn diamond_left(_ctx: TaskContext<TickDiamondDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({"task": "left"}))
}

#[task(dag = TickDiamondDag, depends_on = [diamond_root], idempotent = true)]
async fn diamond_right(_ctx: TaskContext<TickDiamondDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({"task": "right"}))
}

#[task(dag = TickDiamondDag, depends_on = [diamond_left, diamond_right], idempotent = true)]
async fn diamond_join(_ctx: TaskContext<TickDiamondDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({"task": "join"}))
}

// ============================================================================
// Test Helpers
// ============================================================================

/// Create a scheduler with channel transport for event injection.
async fn create_scheduler_with_events() -> (
    Scheduler<
        InMemoryBackend,
        pergamini_orchestrator::executor::LocalExecutor<
            ChannelServerTransport,
            ChannelClientFactory,
        >,
    >,
    ChannelClientFactory,
) {
    use pergamini_orchestrator::executor::{ExecutorConfig, LocalExecutor};
    use pergamini_orchestrator::registry::DagRegistry;

    let (transport, factory) = ChannelServerTransport::new();
    let factory_clone = factory.clone();
    let registry = Arc::new(DagRegistry::new());

    let executor = LocalExecutor::new(ExecutorConfig::default(), transport, factory, registry)
        .await
        .expect("Failed to create executor");

    let scheduler = Scheduler::new(InMemoryBackend::new(), executor, SchedulerConfig::default());
    (scheduler, factory_clone)
}

/// Trigger a DAG and return the execution ID.
async fn trigger_dag<S, E>(
    scheduler: &Scheduler<S, E>,
    dag_name: &str,
    test_id: &str,
) -> ExecutionId
where
    S: pergamini_orchestrator::storage::StorageBackend,
    E: pergamini_orchestrator::executor::Executor,
{
    let execution_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id,
        dag_name: dag_name.to_string(),
        trigger_name: "TickTestTrigger".to_string(),
        input: json!({"test_id": test_id}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;
    response_rx.await.unwrap().expect("trigger should succeed");
    execution_id
}

/// Inject a TaskCompleted event.
///
/// Looks up the task's current_attempt_id from the scheduler, which was set when tick() dispatched the task.
async fn complete_task<S, E>(
    scheduler: &Scheduler<S, E>,
    factory: &ChannelClientFactory,
    execution_id: uuid::Uuid,
    dag_name: &str,
    task_name: &str,
    result: serde_json::Value,
) where
    S: pergamini_orchestrator::storage::StorageBackend,
    E: pergamini_orchestrator::executor::Executor,
{
    // Get the attempt_id that was created by tick()
    let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
    let task = tasks
        .iter()
        .find(|t| t.task_name == task_name)
        .unwrap_or_else(|| panic!("Task '{}' not found", task_name));
    let attempt_id = task.current_attempt_id.unwrap_or_else(|| {
        panic!(
            "Task '{}' has no attempt_id - was it dispatched by tick()?",
            task_name
        )
    });

    let client = factory.create_client(WorkerId::new());
    let event = Event::TaskCompleted {
        execution_id,
        dag_name: dag_name.to_string(),
        task_id: uuid::Uuid::now_v7(),
        task_name: task_name.to_string(),
        attempt: task.current_attempt,
        attempt_id,
        request_id: uuid::Uuid::now_v7(),
        result,
        payload: json!({}),
        timestamp: chrono::Utc::now(),
    };
    client.send(event).await.unwrap();
    // Give background task time to forward the event
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
}

/// Inject a TaskFailed event.
///
/// Looks up the task's current_attempt_id from the scheduler.
/// The Scheduler decides on retries based on current_attempt vs max_attempts.
async fn fail_task<S, E>(
    scheduler: &Scheduler<S, E>,
    factory: &ChannelClientFactory,
    execution_id: uuid::Uuid,
    dag_name: &str,
    task_name: &str,
    error: &str,
) where
    S: pergamini_orchestrator::storage::StorageBackend,
    E: pergamini_orchestrator::executor::Executor,
{
    // Get the attempt_id that was created by tick()
    let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
    let task = tasks
        .iter()
        .find(|t| t.task_name == task_name)
        .unwrap_or_else(|| panic!("Task '{}' not found", task_name));
    let attempt_id = task.current_attempt_id.unwrap_or_else(|| {
        panic!(
            "Task '{}' has no attempt_id - was it dispatched by tick()?",
            task_name
        )
    });

    let attempt = task.current_attempt;
    let max_attempts = task.max_attempts;

    let client = factory.create_client(WorkerId::new());
    let event = Event::TaskFailed {
        execution_id,
        dag_name: dag_name.to_string(),
        task_id: uuid::Uuid::now_v7(),
        task_name: task_name.to_string(),
        error: error.to_string(),
        attempt,
        attempt_id,
        request_id: uuid::Uuid::now_v7(),
        max_attempts,
        payload: json!({}),
        timestamp: chrono::Utc::now(),
    };
    client.send(event).await.unwrap();
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
}

// ============================================================================
// Tests
// ============================================================================

/// Test that tick() dispatches ready tasks (tasks with no pending dependencies).
#[tokio::test]
async fn test_scheduler_tick_executes_ready_tasks() {
    let (scheduler, _factory) = create_scheduler_with_events().await;

    // Trigger the linear DAG
    let execution_id = trigger_dag(&scheduler, "tick_linear", "ready_tasks_test").await;
    let exec_uuid = execution_id.as_uuid();

    // Verify initial state: all tasks Pending
    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    assert_eq!(tasks.len(), 3);
    assert!(tasks.iter().all(|t| t.status == TaskStatus::Pending));

    // First tick should dispatch task_a (no dependencies)
    let work_done = scheduler.tick(&exec_uuid).await.unwrap();
    assert!(work_done, "tick should have dispatched work");

    // Verify task_a is now Scheduled (transitions to Running on TaskStarted)
    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let task_a = tasks.iter().find(|t| t.task_name == "tick_task_a").unwrap();
    assert_eq!(task_a.status, TaskStatus::Scheduled);

    // task_b and task_c should still be Pending
    let task_b = tasks.iter().find(|t| t.task_name == "tick_task_b").unwrap();
    let task_c = tasks.iter().find(|t| t.task_name == "tick_task_c").unwrap();
    assert_eq!(task_b.status, TaskStatus::Pending);
    assert_eq!(task_c.status, TaskStatus::Pending);

    // Execution should be Running now
    let execution = scheduler.get_execution(&exec_uuid).await.unwrap().unwrap();
    assert_eq!(execution.status, DagStatus::Running);
}

/// Test that tick() respects task dependencies.
#[tokio::test]
async fn test_scheduler_tick_respects_dependencies() {
    let (scheduler, factory) = create_scheduler_with_events().await;

    // Trigger the diamond DAG
    let execution_id = trigger_dag(&scheduler, "tick_diamond", "deps_test").await;
    let exec_uuid = execution_id.as_uuid();

    // First tick dispatches root
    scheduler.tick(&exec_uuid).await.unwrap();

    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let root = tasks
        .iter()
        .find(|t| t.task_name == "diamond_root")
        .unwrap();
    assert_eq!(root.status, TaskStatus::Scheduled);

    // left and right should still be Pending (waiting for root)
    let left = tasks
        .iter()
        .find(|t| t.task_name == "diamond_left")
        .unwrap();
    let right = tasks
        .iter()
        .find(|t| t.task_name == "diamond_right")
        .unwrap();
    assert_eq!(left.status, TaskStatus::Pending);
    assert_eq!(right.status, TaskStatus::Pending);

    // Complete root task
    complete_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_diamond",
        "diamond_root",
        json!({"done": true}),
    )
    .await;
    scheduler.process_events().await.unwrap();

    // Second tick should dispatch both left and right
    scheduler.tick(&exec_uuid).await.unwrap();

    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let left = tasks
        .iter()
        .find(|t| t.task_name == "diamond_left")
        .unwrap();
    let right = tasks
        .iter()
        .find(|t| t.task_name == "diamond_right")
        .unwrap();
    let join = tasks
        .iter()
        .find(|t| t.task_name == "diamond_join")
        .unwrap();

    // Both left and right should be Scheduled
    assert_eq!(left.status, TaskStatus::Scheduled);
    assert_eq!(right.status, TaskStatus::Scheduled);
    // join should still be Pending (waiting for both left and right)
    assert_eq!(join.status, TaskStatus::Pending);

    // Complete only left
    complete_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_diamond",
        "diamond_left",
        json!({}),
    )
    .await;
    scheduler.process_events().await.unwrap();

    // Tick again - join should NOT be dispatched (right still running)
    scheduler.tick(&exec_uuid).await.unwrap();

    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let join = tasks
        .iter()
        .find(|t| t.task_name == "diamond_join")
        .unwrap();
    assert_eq!(join.status, TaskStatus::Pending);

    // Complete right
    complete_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_diamond",
        "diamond_right",
        json!({}),
    )
    .await;
    scheduler.process_events().await.unwrap();

    // Now tick should dispatch join
    scheduler.tick(&exec_uuid).await.unwrap();

    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let join = tasks
        .iter()
        .find(|t| t.task_name == "diamond_join")
        .unwrap();
    assert_eq!(join.status, TaskStatus::Scheduled);
}

/// Test that tick() handles task failure correctly with retry exhaustion.
///
/// Scheduler owns retry logic:
/// - First failure: task goes to Pending (retries available)
/// - After exhausting retries: task goes to Failed
/// - DAG fails when critical task fails
#[tokio::test]
async fn test_scheduler_tick_handles_task_failure() {
    let (scheduler, factory) = create_scheduler_with_events().await;

    // Trigger the linear DAG
    let execution_id = trigger_dag(&scheduler, "tick_linear", "failure_test").await;
    let exec_uuid = execution_id.as_uuid();

    // First tick dispatches task_a (attempt 1)
    scheduler.tick(&exec_uuid).await.unwrap();

    // Get max_attempts from task state
    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let task_a = tasks.iter().find(|t| t.task_name == "tick_task_a").unwrap();
    let max_attempts = task_a.max_attempts;

    // Fail task_a - should go to RetryPending (retry available)
    fail_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_linear",
        "tick_task_a",
        "attempt 1 failed",
    )
    .await;
    scheduler.process_events().await.unwrap();

    // After first failure, task should be RetryPending (ready for retry)
    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let task_a = tasks.iter().find(|t| t.task_name == "tick_task_a").unwrap();
    assert_eq!(
        task_a.status,
        TaskStatus::RetryPending,
        "Task should be RetryPending for retry after first failure"
    );

    // Exhaust remaining retries
    for attempt in 2..=max_attempts {
        // Tick dispatches retry
        scheduler.tick(&exec_uuid).await.unwrap();

        // Fail again
        fail_task(
            &scheduler,
            &factory,
            exec_uuid,
            "tick_linear",
            "tick_task_a",
            &format!("attempt {} failed", attempt),
        )
        .await;
        scheduler.process_events().await.unwrap();
    }

    // After exhausting retries, task should be Failed
    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let task_a = tasks.iter().find(|t| t.task_name == "tick_task_a").unwrap();
    assert_eq!(task_a.status, TaskStatus::Failed);
    assert!(task_a.error.is_some());

    // Tick again - should detect DAG failure
    scheduler.tick(&exec_uuid).await.unwrap();

    // DAG should be Failed (task_b and task_c cannot proceed)
    let execution = scheduler.get_execution(&exec_uuid).await.unwrap().unwrap();
    assert_eq!(execution.status, DagStatus::Failed);
}

/// Test that tick() completes the DAG when all tasks finish successfully.
#[tokio::test]
async fn test_scheduler_tick_completes_dag() {
    let (scheduler, factory) = create_scheduler_with_events().await;

    // Trigger the linear DAG
    let execution_id = trigger_dag(&scheduler, "tick_linear", "complete_test").await;
    let exec_uuid = execution_id.as_uuid();

    // Run through all tasks
    // Tick 1: dispatch task_a
    scheduler.tick(&exec_uuid).await.unwrap();
    complete_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_linear",
        "tick_task_a",
        json!({}),
    )
    .await;
    scheduler.process_events().await.unwrap();

    // Tick 2: dispatch task_b
    scheduler.tick(&exec_uuid).await.unwrap();
    complete_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_linear",
        "tick_task_b",
        json!({}),
    )
    .await;
    scheduler.process_events().await.unwrap();

    // Tick 3: dispatch task_c
    scheduler.tick(&exec_uuid).await.unwrap();
    complete_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_linear",
        "tick_task_c",
        json!({}),
    )
    .await;
    scheduler.process_events().await.unwrap();

    // Final tick to update status
    scheduler.tick(&exec_uuid).await.unwrap();

    // Verify all tasks completed
    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    assert!(
        tasks.iter().all(|t| t.status == TaskStatus::Completed),
        "All tasks should be completed"
    );

    // Verify DAG is Completed
    let execution = scheduler.get_execution(&exec_uuid).await.unwrap().unwrap();
    assert_eq!(execution.status, DagStatus::Completed);
}

/// Test Scheduler owns retry logic: DAG stays Running while retries available.
///
/// With the new retry model:
/// - Worker NEVER retries - it just reports failures
/// - Scheduler handles all failures and decides on retries
/// - When task fails with retries available, it goes to RetryPending
/// - DAG stays Running (not Failed) while retries are available
#[tokio::test]
async fn test_scheduler_dag_retry_keeps_running() {
    let (scheduler, factory) = create_scheduler_with_events().await;

    // Trigger the linear DAG
    let execution_id = trigger_dag(&scheduler, "tick_linear", "dag_retry_test").await;
    let exec_uuid = execution_id.as_uuid();

    // First tick dispatches task_a
    scheduler.tick(&exec_uuid).await.unwrap();

    // Complete task_a successfully
    complete_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_linear",
        "tick_task_a",
        json!({}),
    )
    .await;
    scheduler.process_events().await.unwrap();

    // Second tick dispatches task_b
    scheduler.tick(&exec_uuid).await.unwrap();

    // Fail task_b - Scheduler handles failure and decides on retries
    fail_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_linear",
        "tick_task_b",
        "temporary failure",
    )
    .await;
    scheduler.process_events().await.unwrap();

    // task_b goes to RetryPending (Scheduler will redispatch on next tick)
    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let task_b = tasks.iter().find(|t| t.task_name == "tick_task_b").unwrap();
    assert_eq!(
        task_b.status,
        TaskStatus::RetryPending,
        "task should be RetryPending - Scheduler will retry on next tick"
    );

    // DAG should still be Running (not failed - task has retries available)
    let execution = scheduler.get_execution(&exec_uuid).await.unwrap().unwrap();
    assert_eq!(execution.status, DagStatus::Running);
}

// NOTE: test_scheduler_cancellation_propagates is blocked by DES005-S04
// (Scheduler.cancel() and DagStatus::Cancelled not yet implemented)

/// Test tick returns false when no work can be done.
#[tokio::test]
async fn test_scheduler_tick_returns_false_when_blocked() {
    let (scheduler, _factory) = create_scheduler_with_events().await;

    // Trigger the linear DAG
    let execution_id = trigger_dag(&scheduler, "tick_linear", "blocked_test").await;
    let exec_uuid = execution_id.as_uuid();

    // First tick dispatches task_a
    let work_done = scheduler.tick(&exec_uuid).await.unwrap();
    assert!(work_done);

    // Second tick should return false (task_a still running, no other tasks ready)
    let work_done = scheduler.tick(&exec_uuid).await.unwrap();
    assert!(!work_done, "tick should return false when blocked");
}

/// Test that tick handles already-completed DAGs gracefully.
#[tokio::test]
async fn test_scheduler_tick_on_completed_dag() {
    let (scheduler, factory) = create_scheduler_with_events().await;

    // Trigger and complete a simple DAG
    let execution_id = trigger_dag(&scheduler, "tick_linear", "already_done").await;
    let exec_uuid = execution_id.as_uuid();

    // Complete all tasks quickly
    scheduler.tick(&exec_uuid).await.unwrap();
    complete_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_linear",
        "tick_task_a",
        json!({}),
    )
    .await;
    scheduler.process_events().await.unwrap();

    scheduler.tick(&exec_uuid).await.unwrap();
    complete_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_linear",
        "tick_task_b",
        json!({}),
    )
    .await;
    scheduler.process_events().await.unwrap();

    scheduler.tick(&exec_uuid).await.unwrap();
    complete_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_linear",
        "tick_task_c",
        json!({}),
    )
    .await;
    scheduler.process_events().await.unwrap();

    scheduler.tick(&exec_uuid).await.unwrap();

    // Verify completed
    let execution = scheduler.get_execution(&exec_uuid).await.unwrap().unwrap();
    assert_eq!(execution.status, DagStatus::Completed);

    // Tick on completed DAG should return false
    let work_done = scheduler.tick(&exec_uuid).await.unwrap();
    assert!(!work_done, "tick should return false for completed DAG");
}

// ============================================================================
// DES009: TaskAttempt Lifecycle Tests
// ============================================================================

/// Collection name for task attempts (matches internal constant).
const TASK_ATTEMPTS_COLLECTION: &str = "task_attempts";

/// Test that tick() creates a TaskAttempt when dispatching a task.
///
/// DES009-P5: Verify TaskAttempt creation on dispatch.
#[tokio::test]
async fn test_dispatch_creates_attempt() {
    use pergamini_orchestrator::state::{AttemptStatus, TaskAttempt};
    use pergamini_orchestrator::storage::StorageBackend;

    let (scheduler, _factory) = create_scheduler_with_events().await;

    // Trigger the linear DAG
    let execution_id = trigger_dag(&scheduler, "tick_linear", "attempt_test").await;
    let exec_uuid = execution_id.as_uuid();

    // Before tick: no TaskAttempt should exist for task_a
    let tasks_before = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let task_a_before = tasks_before
        .iter()
        .find(|t| t.task_name == "tick_task_a")
        .unwrap();
    assert!(
        task_a_before.current_attempt_id.is_none(),
        "Task should have no attempt before dispatch"
    );

    // First tick dispatches task_a
    scheduler.tick(&exec_uuid).await.unwrap();

    // After tick: TaskAttempt should exist
    let tasks_after = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let task_a = tasks_after
        .iter()
        .find(|t| t.task_name == "tick_task_a")
        .unwrap();

    // Verify task has attempt reference
    assert!(
        task_a.current_attempt_id.is_some(),
        "Task should have attempt_id after dispatch"
    );
    assert_eq!(task_a.current_attempt, 1, "Should be first attempt");

    // Verify TaskAttempt exists in storage with correct state
    let attempt_id = task_a.current_attempt_id.unwrap();
    let attempt: Option<TaskAttempt> = scheduler
        .backend()
        .get(TASK_ATTEMPTS_COLLECTION, &attempt_id.to_string())
        .await
        .unwrap();

    let attempt = attempt.expect("TaskAttempt should exist in storage");
    assert_eq!(
        attempt.task_state_id, task_a.id,
        "Attempt should reference task"
    );
    assert_eq!(attempt.attempt, 1, "Should be attempt 1");
    assert_eq!(
        attempt.status,
        AttemptStatus::Dispatched,
        "Attempt should be in Dispatched status"
    );
    assert!(
        attempt.started_at.is_none(),
        "started_at should not be set yet"
    );
    assert!(
        attempt.completed_at.is_none(),
        "completed_at should not be set"
    );
}

/// Test that retry creates a new TaskAttempt while preserving the old one.
///
/// DES009-P5: Verify attempt preservation on retry.
#[tokio::test]
async fn test_retry_creates_new_attempt() {
    use pergamini_orchestrator::state::{AttemptStatus, TaskAttempt};
    use pergamini_orchestrator::storage::StorageBackend;

    let (scheduler, factory) = create_scheduler_with_events().await;

    // Trigger the linear DAG
    let execution_id = trigger_dag(&scheduler, "tick_linear", "retry_attempt_test").await;
    let exec_uuid = execution_id.as_uuid();

    // First tick dispatches task_a (attempt 1)
    scheduler.tick(&exec_uuid).await.unwrap();

    // Get attempt 1 info
    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let task_a = tasks.iter().find(|t| t.task_name == "tick_task_a").unwrap();
    let attempt_1_id = task_a.current_attempt_id.unwrap();

    // Fail attempt 1
    fail_task(
        &scheduler,
        &factory,
        exec_uuid,
        "tick_linear",
        "tick_task_a",
        "first attempt failed",
    )
    .await;
    scheduler.process_events().await.unwrap();

    // Verify task is in RetryPending (ready for retry)
    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let task_a = tasks.iter().find(|t| t.task_name == "tick_task_a").unwrap();
    assert_eq!(
        task_a.status,
        TaskStatus::RetryPending,
        "Task should be RetryPending after failure"
    );

    // Second tick should dispatch retry (attempt 2)
    scheduler.tick(&exec_uuid).await.unwrap();

    // Verify new attempt was created
    let tasks = scheduler.get_task_states(&exec_uuid).await.unwrap();
    let task_a = tasks.iter().find(|t| t.task_name == "tick_task_a").unwrap();
    let attempt_2_id = task_a.current_attempt_id.unwrap();

    assert_ne!(
        attempt_1_id, attempt_2_id,
        "New attempt should have different ID"
    );
    assert_eq!(task_a.current_attempt, 2, "Should be attempt 2");

    // Verify old attempt (1) is preserved with Failed status
    let attempt_1: TaskAttempt = scheduler
        .backend()
        .get(TASK_ATTEMPTS_COLLECTION, &attempt_1_id.to_string())
        .await
        .unwrap()
        .expect("Old attempt should still exist");

    assert_eq!(attempt_1.attempt, 1);
    assert_eq!(
        attempt_1.status,
        AttemptStatus::Failed,
        "Old attempt should be marked Failed"
    );
    assert!(
        attempt_1.error.is_some(),
        "Old attempt should have error message"
    );

    // Verify new attempt (2) exists with Dispatched status
    let attempt_2: TaskAttempt = scheduler
        .backend()
        .get(TASK_ATTEMPTS_COLLECTION, &attempt_2_id.to_string())
        .await
        .unwrap()
        .expect("New attempt should exist");

    assert_eq!(attempt_2.attempt, 2);
    assert_eq!(
        attempt_2.status,
        AttemptStatus::Dispatched,
        "New attempt should be Dispatched"
    );
}
