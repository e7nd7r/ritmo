#![cfg(feature = "integration")]
//! Integration tests for full DAG flow from trigger to completion.
//!
//! Tests the complete flow: trigger dispatch → scheduling → task states → dependency resolution.
//! Uses real macros (#[dag], #[task]) for triggered DAGs, and test_utils for dependency tests.

mod common;

use std::collections::HashSet;
use std::sync::Arc;

use common::create_test_scheduler;
use pergamini_orchestrator::dag::Dag;
use pergamini_orchestrator::scheduler::{DagStatus, Scheduler, TaskStatus};
use pergamini_orchestrator::schema::{OutputSchema, SchemaField, SchemaType};
use pergamini_orchestrator::storage::{InMemoryBackend, StorageBackend};
use pergamini_orchestrator::{
    dag, task, ChannelDispatch, Dispatcher, EventSender, ExecutionId, TaskResult, Trigger,
    TriggerContext, TriggerError, TriggerEvent, TriggerReceiver,
};
use pergamini_orchestrator::{
    get_schema_mismatch_tasks, DAG_EXECUTIONS_COLLECTION, TASK_STATES_COLLECTION,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::oneshot;

// ============================================================================
// Minimal Trigger Definitions (for triggered DAG tests)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProvisionInput {
    tenant_id: String,
    plan: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProvisionOutput {
    tenant_id: String,
    plan: String,
    execution_id: uuid::Uuid,
}

struct ProvisionTrigger;

#[async_trait::async_trait]
impl Trigger for ProvisionTrigger {
    type Input = ProvisionInput;
    type Output = ProvisionOutput;

    async fn execute(
        input: Self::Input,
        ctx: TriggerContext,
    ) -> Result<Self::Output, TriggerError> {
        Ok(ProvisionOutput {
            tenant_id: input.tenant_id,
            plan: input.plan,
            execution_id: ctx.execution_id,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UpgradeInput {
    tenant_id: String,
    new_plan: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UpgradeOutput {
    tenant_id: String,
    plan: String,
    execution_id: uuid::Uuid,
}

struct UpgradeTrigger;

#[async_trait::async_trait]
impl Trigger for UpgradeTrigger {
    type Input = UpgradeInput;
    type Output = UpgradeOutput;

    async fn execute(
        input: Self::Input,
        ctx: TriggerContext,
    ) -> Result<Self::Output, TriggerError> {
        Ok(UpgradeOutput {
            tenant_id: input.tenant_id,
            plan: input.new_plan,
            execution_id: ctx.execution_id,
        })
    }
}

// ============================================================================
// Triggered DAGs (using macros)
// ============================================================================

/// Simple linear DAG: root → leaf
#[dag(name = "triggered_linear", version = "1.0", triggers = [ProvisionTrigger])]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TriggeredLinearDag {
    pub tenant_id: String,
    pub plan: String,
    pub execution_id: uuid::Uuid,
}

#[task(dag = TriggeredLinearDag, idempotent = true)]
async fn root_task(
    _ctx: &TriggeredLinearDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"step": "root_complete"}))
}

#[task(dag = TriggeredLinearDag, depends_on = [root_task], idempotent = true)]
async fn leaf_task(
    _ctx: &TriggeredLinearDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"step": "leaf_complete"}))
}

/// Multi-dependency DAG: C depends on A and B
#[dag(name = "triggered_multi_dep", version = "1.0", triggers = [ProvisionTrigger])]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TriggeredMultiDepDag {
    pub tenant_id: String,
    pub plan: String,
    pub execution_id: uuid::Uuid,
}

#[task(dag = TriggeredMultiDepDag, idempotent = true)]
async fn dep_task_a(
    _ctx: &TriggeredMultiDepDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"from": "A"}))
}

#[task(dag = TriggeredMultiDepDag, idempotent = true)]
async fn dep_task_b(
    _ctx: &TriggeredMultiDepDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"from": "B"}))
}

#[task(dag = TriggeredMultiDepDag, depends_on = [dep_task_a, dep_task_b], idempotent = true)]
async fn dep_task_c(
    _ctx: &TriggeredMultiDepDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"from": "C"}))
}

/// DAG with multiple triggers
#[dag(name = "multi_trigger", version = "1.0", triggers = [ProvisionTrigger, UpgradeTrigger])]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct MultiTriggerDag {
    pub tenant_id: String,
    pub plan: String,
    pub execution_id: uuid::Uuid,
}

#[task(dag = MultiTriggerDag, idempotent = true)]
async fn multi_trigger_task(
    _ctx: &MultiTriggerDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"done": true}))
}

// ============================================================================
// Tests: Simple DAG Flow (trigger → root → leaf)
// ============================================================================

#[tokio::test]
async fn test_simple_dag_trigger_to_scheduling() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let execution_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id,
        dag_name: "triggered_linear".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({"tenant_id": "t-001", "plan": "enterprise"}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.expect("should receive response");
    assert!(response.is_ok(), "trigger should succeed: {:?}", response);

    let execution = scheduler
        .get_execution(&execution_id.as_uuid())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(execution.dag_name, "triggered_linear");
    assert_eq!(execution.status, DagStatus::Pending);
    assert_eq!(execution.task_count, 2);
}

#[tokio::test]
async fn test_simple_dag_task_states_initialized() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let execution_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id,
        dag_name: "triggered_linear".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({"tenant_id": "t-002", "plan": "starter"}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;
    response_rx.await.unwrap().unwrap();

    let task_states = scheduler
        .get_task_states(&execution_id.as_uuid())
        .await
        .unwrap();

    assert_eq!(task_states.len(), 2);
    assert!(task_states.iter().all(|t| t.status == TaskStatus::Pending));

    let names: Vec<&str> = task_states.iter().map(|t| t.task_name.as_str()).collect();
    assert!(names.contains(&"root_task"));
    assert!(names.contains(&"leaf_task"));
}

#[tokio::test]
async fn test_simple_dag_dependency_resolution() {
    let dag = TriggeredLinearDag {
        tenant_id: "test".into(),
        plan: "test".into(),
        execution_id: uuid::Uuid::nil(),
    }
    .into_dag();

    // Initially only root_task should be ready
    let ready = dag.ready_tasks(&HashSet::new());
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "root_task");

    // After root completes, leaf should be ready
    let root_id = dag
        .tasks
        .values()
        .find(|t| t.name == "root_task")
        .unwrap()
        .id;
    let mut completed = HashSet::new();
    completed.insert(root_id);

    let ready = dag.ready_tasks(&completed);
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "leaf_task");
}

// ============================================================================
// Tests: Multi-Dependency (C depends on A and B)
// ============================================================================

#[tokio::test]
async fn test_multi_dep_dag_scheduling() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let execution_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id,
        dag_name: "triggered_multi_dep".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({"tenant_id": "multi", "plan": "pro"}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;
    response_rx.await.unwrap().unwrap();

    let execution = scheduler
        .get_execution(&execution_id.as_uuid())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(execution.task_count, 3);
}

#[tokio::test]
async fn test_multi_dep_resolution() {
    let dag = TriggeredMultiDepDag {
        tenant_id: "test".into(),
        plan: "test".into(),
        execution_id: uuid::Uuid::nil(),
    }
    .into_dag();

    // A and B should be ready initially (no deps)
    let ready = dag.ready_tasks(&HashSet::new());
    let ready_names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(ready.len(), 2);
    assert!(ready_names.contains(&"dep_task_a"));
    assert!(ready_names.contains(&"dep_task_b"));

    // After only A completes, C should NOT be ready
    let id_a = dag
        .tasks
        .values()
        .find(|t| t.name == "dep_task_a")
        .unwrap()
        .id;
    let mut completed = HashSet::new();
    completed.insert(id_a);

    let ready = dag.ready_tasks(&completed);
    let ready_names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
    assert!(ready_names.contains(&"dep_task_b"));
    assert!(!ready_names.contains(&"dep_task_c"));

    // After both A and B complete, C should be ready
    let id_b = dag
        .tasks
        .values()
        .find(|t| t.name == "dep_task_b")
        .unwrap()
        .id;
    completed.insert(id_b);

    let ready = dag.ready_tasks(&completed);
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "dep_task_c");
}

// ============================================================================
// Tests: Multiple Triggers (same DAG, different triggers)
// ============================================================================

#[tokio::test]
async fn test_multiple_triggers_provision() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let execution_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id,
        dag_name: "multi_trigger".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({"tenant_id": "new", "plan": "enterprise"}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;
    response_rx.await.unwrap().unwrap();

    let execution = scheduler
        .get_execution(&execution_id.as_uuid())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(execution.dag_name, "multi_trigger");
}

#[tokio::test]
async fn test_multiple_triggers_upgrade() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let execution_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id,
        dag_name: "multi_trigger".to_string(),
        trigger_name: "UpgradeTrigger".to_string(),
        input: json!({"tenant_id": "existing", "new_plan": "enterprise"}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;
    response_rx.await.unwrap().unwrap();

    let execution = scheduler
        .get_execution(&execution_id.as_uuid())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(execution.dag_name, "multi_trigger");
}

#[tokio::test]
async fn test_wrong_trigger_for_dag() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let (response_tx, response_rx) = oneshot::channel();

    // UpgradeTrigger is not registered for triggered_linear
    let event = TriggerEvent {
        execution_id: ExecutionId::new(),
        dag_name: "triggered_linear".to_string(),
        trigger_name: "UpgradeTrigger".to_string(),
        input: json!({"tenant_id": "x", "new_plan": "y"}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.unwrap();
    assert!(response.is_err());
    assert!(response.unwrap_err().contains("not registered"));
}

#[tokio::test]
async fn test_concurrent_different_triggers() {
    let (transport, mut rx) = ChannelDispatch::channel(100);
    let dispatcher = Dispatcher::new(transport);
    let backend = InMemoryBackend::new();
    let scheduler = Arc::new(create_test_scheduler(backend).await);

    let (id1, rx1) = dispatcher
        .dispatch_async::<ProvisionTrigger>(
            "multi_trigger",
            ProvisionInput {
                tenant_id: "t1".into(),
                plan: "starter".into(),
            },
        )
        .await
        .unwrap();

    let (id2, rx2) = dispatcher
        .dispatch_async::<UpgradeTrigger>(
            "multi_trigger",
            UpgradeInput {
                tenant_id: "t2".into(),
                new_plan: "pro".into(),
            },
        )
        .await
        .unwrap();

    // Process both events
    for _ in 0..2 {
        if let Some(event) = rx.recv().await {
            scheduler.handle_trigger_event(event).await;
        }
    }

    rx1.await.unwrap().unwrap();
    rx2.await.unwrap().unwrap();

    assert!(scheduler
        .get_execution(&id1.as_uuid())
        .await
        .unwrap()
        .is_some());
    assert!(scheduler
        .get_execution(&id2.as_uuid())
        .await
        .unwrap()
        .is_some());
}

// ============================================================================
// Tests: Input Validation
// ============================================================================

#[tokio::test]
async fn test_trigger_input_missing_field() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let (response_tx, response_rx) = oneshot::channel();

    // Missing "plan" field
    let event = TriggerEvent {
        execution_id: ExecutionId::new(),
        dag_name: "triggered_linear".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({"tenant_id": "test"}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.unwrap();
    assert!(response.is_err());
    assert!(response.unwrap_err().contains("trigger execution failed"));
}

#[tokio::test]
async fn test_trigger_input_wrong_type() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let (response_tx, response_rx) = oneshot::channel();

    // "plan" should be string, not number
    let event = TriggerEvent {
        execution_id: ExecutionId::new(),
        dag_name: "triggered_linear".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({"tenant_id": "test", "plan": 123}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.unwrap();
    assert!(response.is_err());
}

// ============================================================================
// Tests: Recovery (using test_utils DAGs for schema tests)
// ============================================================================

#[tokio::test]
async fn test_find_incomplete_after_trigger() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let execution_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id,
        dag_name: "triggered_linear".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({"tenant_id": "resume", "plan": "pro"}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;
    response_rx.await.unwrap().unwrap();

    // Set to Running
    let mut execution = scheduler
        .get_execution(&execution_id.as_uuid())
        .await
        .unwrap()
        .unwrap();
    execution.status = DagStatus::Running;
    scheduler
        .backend()
        .set(
            DAG_EXECUTIONS_COLLECTION,
            &execution.id.to_string(),
            &execution,
        )
        .await
        .unwrap();

    let incomplete = scheduler.find_incomplete().await.unwrap();
    assert_eq!(incomplete.len(), 1);
    assert_eq!(incomplete[0].id, execution_id.as_uuid());
}

#[tokio::test]
async fn test_schema_mismatch_detection() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    // Create DAG with output schema
    let mut dag = pergamini_orchestrator::dag::Dag::new("schema_test").with_version("1.0");

    let mut task = pergamini_orchestrator::dag::Task::new(
        "my_task",
        json!({}),
        pergamini_orchestrator::types::RetryConfig::default(),
        None,
        |_events: EventSender| Box::pin(async { Ok(json!({})) }),
    );

    let field_map = [(
        "required_field".to_string(),
        SchemaField::required(SchemaType::String),
    )]
    .into_iter()
    .collect();
    task.output_schema = Some(OutputSchema::new(SchemaType::Object(field_map)));
    dag.add_task(task);

    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // Mark task completed with old result (missing required_field)
    let mut task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    task_states[0].status = TaskStatus::Completed;
    task_states[0].result = Some(json!({"old_field": "value"}));
    scheduler
        .backend()
        .set(
            TASK_STATES_COLLECTION,
            &task_states[0].storage_key(),
            &task_states[0],
        )
        .await
        .unwrap();

    let task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    let mismatched = get_schema_mismatch_tasks(&task_states, &dag);

    assert_eq!(mismatched.len(), 1);
    assert_eq!(mismatched[0], "my_task");
}

#[tokio::test]
async fn test_resume_resets_schema_mismatches() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let mut dag = pergamini_orchestrator::dag::Dag::new("rerun_test")
        .with_version("1.0")
        .with_rerun_on_schema_mismatch(true);

    let mut task = pergamini_orchestrator::dag::Task::new(
        "rerun_task",
        json!({}),
        pergamini_orchestrator::types::RetryConfig::default(),
        None,
        |_events: EventSender| Box::pin(async { Ok(json!({})) }),
    );

    let field_map = [(
        "new_field".to_string(),
        SchemaField::required(SchemaType::String),
    )]
    .into_iter()
    .collect();
    task.output_schema = Some(OutputSchema::new(SchemaType::Object(field_map)));
    dag.add_task(task);

    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // Mark completed with mismatched result
    let mut task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    task_states[0].status = TaskStatus::Completed;
    task_states[0].result = Some(json!({"wrong_field": "x"}));
    scheduler
        .backend()
        .set(
            TASK_STATES_COLLECTION,
            &task_states[0].storage_key(),
            &task_states[0],
        )
        .await
        .unwrap();

    // Set execution to Running
    let mut execution = scheduler
        .get_execution(&execution_id)
        .await
        .unwrap()
        .unwrap();
    execution.status = DagStatus::Running;
    scheduler
        .backend()
        .set(
            DAG_EXECUTIONS_COLLECTION,
            &execution.id.to_string(),
            &execution,
        )
        .await
        .unwrap();

    // Resume with dag
    let _ = scheduler.resume_with_dag(&execution_id, &dag).await;

    // Task should be reset to Pending
    let task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    assert_eq!(task_states[0].status, TaskStatus::Pending);
}

// ============================================================================
// Registered Test DAGs (using macros for automatic registration)
// ============================================================================

/// Simple DAG with 3 tasks: A → B, C (fan-out)
/// Used by event loop tests that require tick() to resolve DAG from registry.
#[dag(name = "simple", version = "1.0")]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SimpleDag {}

#[task(dag = SimpleDag, idempotent = true)]
async fn simple_task_a(_ctx: &SimpleDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

#[task(dag = SimpleDag, depends_on = [simple_task_a], idempotent = true)]
async fn simple_task_b(_ctx: &SimpleDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

#[task(dag = SimpleDag, depends_on = [simple_task_a], idempotent = true)]
async fn simple_task_c(_ctx: &SimpleDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

/// Diamond DAG: A → B, C → D
/// Used by event loop tests that require tick() to resolve DAG from registry.
#[dag(name = "diamond", version = "1.0")]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DiamondDag {}

#[task(dag = DiamondDag, idempotent = true)]
async fn diamond_task_a(_ctx: &DiamondDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

#[task(dag = DiamondDag, depends_on = [diamond_task_a], idempotent = true)]
async fn diamond_task_b(_ctx: &DiamondDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

#[task(dag = DiamondDag, depends_on = [diamond_task_a], idempotent = true)]
async fn diamond_task_c(_ctx: &DiamondDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

#[task(dag = DiamondDag, depends_on = [diamond_task_b, diamond_task_c], idempotent = true)]
async fn diamond_task_d(_ctx: &DiamondDag, _events: EventSender) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

// ============================================================================
// Helper Functions
// ============================================================================

fn get_task_id(dag: &Dag, name: &str) -> pergamini_orchestrator::types::TaskId {
    dag.tasks
        .values()
        .find(|t| t.name == name)
        .unwrap_or_else(|| panic!("Task '{}' not found", name))
        .id
}

// ============================================================================
// Tests: Full Event Processing Loop (Integration)
// ============================================================================

/// Helper to create a scheduler with channel transport, returning the factory for event injection.
async fn create_scheduler_with_event_injection() -> (
    Scheduler<
        InMemoryBackend,
        pergamini_orchestrator::executor::LocalExecutor<
            pergamini_orchestrator::transport::ChannelServerTransport,
            pergamini_orchestrator::transport::ChannelClientFactory,
        >,
    >,
    pergamini_orchestrator::transport::ChannelClientFactory,
) {
    use pergamini_orchestrator::executor::{ExecutorConfig, LocalExecutor};
    use pergamini_orchestrator::registry::DagRegistry;
    use pergamini_orchestrator::scheduler::SchedulerConfig;
    use pergamini_orchestrator::transport::ChannelServerTransport;

    let (transport, factory) = ChannelServerTransport::new();
    let factory_clone = factory.clone();
    let registry = Arc::new(DagRegistry::new());

    let executor = LocalExecutor::new(ExecutorConfig::default(), transport, factory, registry)
        .await
        .expect("Failed to create executor");

    let scheduler = Scheduler::new(InMemoryBackend::new(), executor, SchedulerConfig::default());
    (scheduler, factory_clone)
}

/// Integration test: TaskCompleted event updates task state via process_events()
#[tokio::test]
async fn test_event_loop_task_completed_updates_state() {
    use pergamini_orchestrator::events::Event;
    use pergamini_orchestrator::transport::{ClientTransport, WorkerId};

    let (scheduler, factory) = create_scheduler_with_event_injection().await;
    let dag = SimpleDag {}.into_dag();

    // Schedule the DAG
    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // Run tick() to dispatch simple_task_a (creates TaskAttempt)
    scheduler.tick(&execution_id).await.unwrap();

    // Get simple_task_a's attempt_id that was created by tick()
    let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
    let task_a = tasks
        .iter()
        .find(|t| t.task_name == "simple_task_a")
        .unwrap();
    let attempt_id = task_a
        .current_attempt_id
        .expect("tick() should set attempt_id");

    // Inject a TaskCompleted event via the transport
    let client = factory.create_client(WorkerId::new());
    let completed_event = Event::TaskCompleted {
        execution_id,
        dag_name: "simple".to_string(),
        task_id: uuid::Uuid::now_v7(),
        task_name: "simple_task_a".to_string(),
        attempt: 1,
        attempt_id,
        request_id: uuid::Uuid::now_v7(),
        result: json!({"output": "done"}),
        payload: json!({}),
        timestamp: chrono::Utc::now(),
    };
    client.send(completed_event).await.unwrap();

    // Give the background task time to forward the event
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // Process events - this should update the task state
    let events_processed = scheduler.process_events().await.unwrap();
    assert_eq!(events_processed, 1, "Should have processed 1 event");

    // Verify simple_task_a is now Completed
    let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
    let task_a_after = tasks_after
        .iter()
        .find(|t| t.task_name == "simple_task_a")
        .unwrap();
    assert_eq!(task_a_after.status, TaskStatus::Completed);
    assert_eq!(task_a_after.result, Some(json!({"output": "done"})));
}

/// Integration test: TaskFailed event updates task state via process_events()
///
/// This test exhausts all retries to verify terminal failure handling.
/// The Scheduler decides on retries based on current_attempt vs max_attempts.
#[tokio::test]
async fn test_event_loop_task_failed_updates_state() {
    use pergamini_orchestrator::events::Event;
    use pergamini_orchestrator::transport::{ClientTransport, WorkerId};

    let (scheduler, factory) = create_scheduler_with_event_injection().await;
    let dag = SimpleDag {}.into_dag();

    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // Get max_attempts from task definition
    let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
    let task_a = tasks
        .iter()
        .find(|t| t.task_name == "simple_task_a")
        .unwrap();
    let max_attempts = task_a.max_attempts;

    // Exhaust all retries by failing each attempt
    for attempt_num in 1..=max_attempts {
        // Run tick() to dispatch the task (creates new TaskAttempt)
        scheduler.tick(&execution_id).await.unwrap();

        // Get the current attempt_id
        let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks
            .iter()
            .find(|t| t.task_name == "simple_task_a")
            .unwrap();
        let attempt_id = task_a
            .current_attempt_id
            .expect("tick() should set attempt_id");

        // Inject a TaskFailed event
        let client = factory.create_client(WorkerId::new());
        let failed_event = Event::TaskFailed {
            execution_id,
            dag_name: "simple".to_string(),
            task_id: uuid::Uuid::now_v7(),
            task_name: "simple_task_a".to_string(),
            error: format!("attempt {} failed", attempt_num),
            attempt: attempt_num,
            attempt_id,
            request_id: uuid::Uuid::now_v7(),
            max_attempts,
            payload: json!({}),
            timestamp: chrono::Utc::now(),
        };
        client.send(failed_event).await.unwrap();

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        scheduler.process_events().await.unwrap();

        // Check intermediate status
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a_after = tasks_after
            .iter()
            .find(|t| t.task_name == "simple_task_a")
            .unwrap();

        if attempt_num < max_attempts {
            // Still has retries - should be RetryPending
            assert_eq!(
                task_a_after.status,
                TaskStatus::RetryPending,
                "attempt {} of {} should be RetryPending",
                attempt_num,
                max_attempts
            );
        } else {
            // Final attempt - should be Failed
            assert_eq!(
                task_a_after.status,
                TaskStatus::Failed,
                "final attempt should be Failed"
            );
            assert!(task_a_after.error.is_some());
        }
    }
}

/// Integration test: Multiple events processed in sequence
#[tokio::test]
async fn test_event_loop_multiple_tasks_complete() {
    use pergamini_orchestrator::events::Event;
    use pergamini_orchestrator::transport::{ClientTransport, WorkerId};

    let (scheduler, factory) = create_scheduler_with_event_injection().await;
    let dag = DiamondDag {}.into_dag(); // A → B, C → D

    let execution_id = scheduler.schedule(&dag).await.unwrap();

    // tick() dispatches diamond_task_a (creates TaskAttempt)
    scheduler.tick(&execution_id).await.unwrap();

    // Get diamond_task_a's attempt_id
    let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
    let task_a = tasks
        .iter()
        .find(|t| t.task_name == "diamond_task_a")
        .unwrap();
    let attempt_id_a = task_a
        .current_attempt_id
        .expect("tick() should set attempt_id");

    // Complete diamond_task_a
    let client = factory.create_client(WorkerId::new());
    let event_a = Event::TaskCompleted {
        execution_id,
        dag_name: "diamond".to_string(),
        task_id: uuid::Uuid::now_v7(),
        task_name: "diamond_task_a".to_string(),
        attempt: 1,
        attempt_id: attempt_id_a,
        request_id: uuid::Uuid::now_v7(),
        result: json!({"a": "done"}),
        payload: json!({}),
        timestamp: chrono::Utc::now(),
    };
    client.send(event_a).await.unwrap();

    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    scheduler.process_events().await.unwrap();

    // tick() again to dispatch B and C (now ready after A completed)
    scheduler.tick(&execution_id).await.unwrap();

    // Get diamond_task_b's attempt_id
    let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
    let task_b = tasks
        .iter()
        .find(|t| t.task_name == "diamond_task_b")
        .unwrap();
    let attempt_id_b = task_b
        .current_attempt_id
        .expect("tick() should set attempt_id for B");

    let event_b = Event::TaskCompleted {
        execution_id,
        dag_name: "diamond".to_string(),
        task_id: uuid::Uuid::now_v7(),
        task_name: "diamond_task_b".to_string(),
        attempt: 1,
        attempt_id: attempt_id_b,
        request_id: uuid::Uuid::now_v7(),
        result: json!({"b": "done"}),
        payload: json!({}),
        timestamp: chrono::Utc::now(),
    };
    client.send(event_b).await.unwrap();

    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    scheduler.process_events().await.unwrap();

    // Verify A and B are Completed, C is Scheduled (was dispatched by tick)
    let tasks_final = scheduler.get_task_states(&execution_id).await.unwrap();
    let a_final = tasks_final
        .iter()
        .find(|t| t.task_name == "diamond_task_a")
        .unwrap();
    let b_final = tasks_final
        .iter()
        .find(|t| t.task_name == "diamond_task_b")
        .unwrap();
    let c_final = tasks_final
        .iter()
        .find(|t| t.task_name == "diamond_task_c")
        .unwrap();

    assert_eq!(a_final.status, TaskStatus::Completed);
    assert_eq!(b_final.status, TaskStatus::Completed);
    assert_eq!(c_final.status, TaskStatus::Scheduled); // C was dispatched by tick()
}

// ============================================================================
// Tests: Dependency Resolution with macro DAGs
// ============================================================================

#[tokio::test]
async fn test_diamond_dag_resolution() {
    let dag = DiamondDag {}.into_dag();

    // Initially only diamond_task_a should be ready
    let ready = dag.ready_tasks(&HashSet::new());
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "diamond_task_a");

    // After A, both B and C ready
    let id_a = get_task_id(&dag, "diamond_task_a");
    let mut completed = HashSet::new();
    completed.insert(id_a);

    let ready = dag.ready_tasks(&completed);
    assert_eq!(ready.len(), 2);
    let names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
    assert!(names.contains(&"diamond_task_b"));
    assert!(names.contains(&"diamond_task_c"));

    // After A and B, only C ready (D needs both B and C)
    let id_b = get_task_id(&dag, "diamond_task_b");
    completed.insert(id_b);

    let ready = dag.ready_tasks(&completed);
    let names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
    assert!(names.contains(&"diamond_task_c"));
    assert!(!names.contains(&"diamond_task_d"));

    // After A, B, C → D ready
    let id_c = get_task_id(&dag, "diamond_task_c");
    completed.insert(id_c);

    let ready = dag.ready_tasks(&completed);
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "diamond_task_d");
}

#[tokio::test]
async fn test_simple_dag_scheduling() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let dag = SimpleDag {}.into_dag();
    let execution_id = scheduler.schedule(&dag).await.unwrap();

    let execution = scheduler
        .get_execution(&execution_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(execution.dag_name, "simple");
    assert_eq!(execution.task_count, 3);

    let task_states = scheduler.get_task_states(&execution_id).await.unwrap();
    assert_eq!(task_states.len(), 3);
    assert!(task_states.iter().all(|t| t.status == TaskStatus::Pending));
}
