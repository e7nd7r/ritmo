#![cfg(feature = "integration")]
//! Integration tests for trigger dispatch flow.
//!
//! Tests the end-to-end flow from dispatcher → scheduler → trigger execution → DAG scheduling.
//! This covers the `handle_trigger_event` method on the Scheduler.

mod common;

use std::sync::Arc;

use common::create_test_scheduler;
use pergamini_orchestrator::scheduler::DagStatus;
use pergamini_orchestrator::storage::InMemoryBackend;
use pergamini_orchestrator::{
    dag, task, ChannelDispatch, Dispatcher, EventSender, ExecutionId, TaskResult, Trigger,
    TriggerContext, TriggerError, TriggerEvent, TriggerReceiver,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::oneshot;

// ============================================================================
// Test Trigger Implementations
// ============================================================================

/// Input for the test provisioning trigger.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProvisionInput {
    tenant_id: String,
    plan: String,
}

/// Output for the test provisioning trigger.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProvisionOutput {
    tenant_id: String,
    plan: String,
    execution_id: uuid::Uuid,
}

/// Test trigger that transforms provision requests.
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

/// Trigger that always fails.
struct FailingTrigger;

#[derive(Debug, Clone, Deserialize)]
struct FailingInput {
    error_message: String,
}

#[derive(Debug, Clone, Serialize)]
struct FailingOutput;

#[async_trait::async_trait]
impl Trigger for FailingTrigger {
    type Input = FailingInput;
    type Output = FailingOutput;

    async fn execute(
        input: Self::Input,
        _ctx: TriggerContext,
    ) -> Result<Self::Output, TriggerError> {
        Err(TriggerError::external(input.error_message, false))
    }
}

// ============================================================================
// Test DAG Definitions
// ============================================================================

/// DAG for testing successful trigger dispatch.
#[dag(name = "trigger_dispatch_test", version = "1.0", triggers = [ProvisionTrigger])]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TriggerDispatchTestDag {
    pub tenant_id: String,
    pub plan: String,
    pub execution_id: uuid::Uuid,
}

#[task(dag = TriggerDispatchTestDag, idempotent = true)]
async fn setup_tenant(
    _ctx: &TriggerDispatchTestDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"status": "tenant_setup_complete"}))
}

#[task(dag = TriggerDispatchTestDag, depends_on = [setup_tenant], idempotent = true)]
async fn configure_resources(
    _ctx: &TriggerDispatchTestDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"status": "resources_configured"}))
}

/// DAG for testing failing trigger.
#[dag(name = "failing_trigger_dag", version = "1.0", triggers = [FailingTrigger])]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct FailingTriggerDag {
    pub data: String,
}

#[task(dag = FailingTriggerDag, idempotent = true)]
async fn failing_dag_task(
    _ctx: &FailingTriggerDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

// ============================================================================
// Tests: Successful Trigger Dispatch Flow
// ============================================================================

#[tokio::test]
async fn test_handle_trigger_event_success() {
    // Create scheduler
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    // Create trigger event
    let execution_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id,
        dag_name: "trigger_dispatch_test".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({
            "tenant_id": "tenant-123",
            "plan": "enterprise"
        }),
        response_tx,
    };

    // Handle the trigger event
    scheduler.handle_trigger_event(event).await;

    // Should receive success response
    let response = response_rx.await.expect("should receive response");
    assert!(response.is_ok(), "should succeed: {:?}", response);
}

#[tokio::test]
async fn test_handle_trigger_event_creates_execution() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let execution_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id,
        dag_name: "trigger_dispatch_test".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({
            "tenant_id": "tenant-456",
            "plan": "starter"
        }),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    // Wait for response
    let response = response_rx.await.expect("should receive response");
    assert!(response.is_ok());

    // Verify execution was created with the execution_id from the event
    let execution = scheduler
        .get_execution(&execution_id.as_uuid())
        .await
        .expect("should query execution");

    assert!(execution.is_some(), "execution should exist");
    let exec = execution.unwrap();
    assert_eq!(exec.dag_name, "trigger_dispatch_test");
    assert_eq!(exec.status, DagStatus::Pending);
    assert_eq!(exec.task_count, 2); // setup_tenant + configure_resources
}

#[tokio::test]
async fn test_handle_trigger_event_with_correct_trigger_input() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let execution_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    // The trigger transforms input → output, and output becomes DAG context
    let event = TriggerEvent {
        execution_id,
        dag_name: "trigger_dispatch_test".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({
            "tenant_id": "my-tenant",
            "plan": "pro"
        }),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.expect("should receive response");
    assert!(response.is_ok());

    // The execution should be created successfully
    let execution = scheduler
        .get_execution(&execution_id.as_uuid())
        .await
        .expect("should query")
        .expect("should exist");

    assert_eq!(execution.dag_name, "trigger_dispatch_test");
}

// ============================================================================
// Tests: Full Dispatcher → Scheduler Flow
// ============================================================================

#[tokio::test]
async fn test_dispatcher_to_scheduler_flow() {
    // Create dispatcher and scheduler
    let (transport, mut rx) = ChannelDispatch::channel(100);
    let dispatcher = Dispatcher::new(transport);

    let backend = InMemoryBackend::new();
    let scheduler = Arc::new(create_test_scheduler(backend).await);

    // Spawn scheduler event loop to process trigger events
    let scheduler_clone = Arc::clone(&scheduler);
    let event_loop = tokio::spawn(async move {
        if let Some(event) = rx.recv().await {
            scheduler_clone.handle_trigger_event(event).await;
        }
    });

    // Dispatch trigger via dispatcher
    let input = ProvisionInput {
        tenant_id: "dispatch-test".to_string(),
        plan: "business".to_string(),
    };

    let result = dispatcher
        .dispatch::<ProvisionTrigger>("trigger_dispatch_test", input)
        .await;

    // Should succeed
    assert!(result.is_ok(), "dispatch should succeed: {:?}", result);

    // Wait for event loop to complete
    event_loop.await.expect("event loop should complete");
}

#[tokio::test]
async fn test_dispatcher_async_with_scheduler() {
    let (transport, mut rx) = ChannelDispatch::channel(100);
    let dispatcher = Dispatcher::new(transport);

    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    // Use async dispatch to get execution ID before scheduler processes
    let input = ProvisionInput {
        tenant_id: "async-dispatch".to_string(),
        plan: "team".to_string(),
    };

    let (execution_id, response_rx) = dispatcher
        .dispatch_async::<ProvisionTrigger>("trigger_dispatch_test", input)
        .await
        .expect("dispatch should succeed");

    // Process the event
    let event = rx.recv().await.expect("should receive event");
    assert_eq!(event.execution_id, execution_id);
    scheduler.handle_trigger_event(event).await;

    // Wait for response
    let response = response_rx.await.expect("should receive response");
    assert!(response.is_ok());

    // Verify execution was created with the expected ID
    let execution = scheduler
        .get_execution(&execution_id.as_uuid())
        .await
        .expect("should query")
        .expect("should exist");

    assert_eq!(execution.dag_name, "trigger_dispatch_test");
}

// ============================================================================
// Tests: Error Handling
// ============================================================================

#[tokio::test]
async fn test_handle_trigger_event_trigger_not_found() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id: ExecutionId::new(),
        dag_name: "trigger_dispatch_test".to_string(),
        trigger_name: "NonExistentTrigger".to_string(), // Wrong trigger name
        input: json!({}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.expect("should receive response");
    assert!(response.is_err());
    let error = response.unwrap_err();
    assert!(
        error.contains("not registered"),
        "error should mention not registered: {}",
        error
    );
}

#[tokio::test]
async fn test_handle_trigger_event_dag_not_found() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let (response_tx, response_rx) = oneshot::channel();

    // Use a trigger name that doesn't map to this DAG
    let event = TriggerEvent {
        execution_id: ExecutionId::new(),
        dag_name: "nonexistent_dag".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.expect("should receive response");
    assert!(response.is_err());
    let error = response.unwrap_err();
    // Either "not registered" (trigger not found for this dag) or "not found" (dag not in registry)
    assert!(
        error.contains("not registered") || error.contains("not found"),
        "error should indicate problem: {}",
        error
    );
}

#[tokio::test]
async fn test_handle_trigger_event_trigger_execution_failure() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id: ExecutionId::new(),
        dag_name: "failing_trigger_dag".to_string(),
        trigger_name: "FailingTrigger".to_string(),
        input: json!({
            "error_message": "Simulated trigger failure"
        }),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.expect("should receive response");
    assert!(response.is_err());
    let error = response.unwrap_err();
    assert!(
        error.contains("trigger execution failed"),
        "error should mention trigger execution failed: {}",
        error
    );
}

#[tokio::test]
async fn test_handle_trigger_event_invalid_input() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    let (response_tx, response_rx) = oneshot::channel();

    // Send invalid input (missing required fields)
    let event = TriggerEvent {
        execution_id: ExecutionId::new(),
        dag_name: "trigger_dispatch_test".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({
            "wrong_field": "value"
        }),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.expect("should receive response");
    assert!(response.is_err());
    let error = response.unwrap_err();
    // Should fail during trigger execution (deserialization error)
    assert!(
        error.contains("trigger execution failed"),
        "error should mention trigger execution failed: {}",
        error
    );
}

// ============================================================================
// Tests: Concurrent Trigger Handling
// ============================================================================

#[tokio::test]
async fn test_handle_multiple_trigger_events_concurrently() {
    let backend = InMemoryBackend::new();
    let scheduler = Arc::new(create_test_scheduler(backend).await);

    let mut handles = Vec::new();

    // Spawn multiple concurrent trigger events
    for i in 0..5 {
        let scheduler = Arc::clone(&scheduler);
        let handle = tokio::spawn(async move {
            let (response_tx, response_rx) = oneshot::channel();

            let event = TriggerEvent {
                execution_id: ExecutionId::new(),
                dag_name: "trigger_dispatch_test".to_string(),
                trigger_name: "ProvisionTrigger".to_string(),
                input: json!({
                    "tenant_id": format!("concurrent-tenant-{}", i),
                    "plan": "starter"
                }),
                response_tx,
            };

            scheduler.handle_trigger_event(event).await;

            response_rx.await.expect("should receive response")
        });
        handles.push(handle);
    }

    // All should succeed
    for handle in handles {
        let response = handle.await.expect("task should complete");
        assert!(
            response.is_ok(),
            "all triggers should succeed: {:?}",
            response
        );
    }
}

// ============================================================================
// Tests: TriggerEvent Structure
// ============================================================================

#[tokio::test]
async fn test_trigger_event_execution_id_propagates() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    // Use a specific execution ID
    let specific_id = ExecutionId::new();
    let (response_tx, response_rx) = oneshot::channel();

    let event = TriggerEvent {
        execution_id: specific_id,
        dag_name: "trigger_dispatch_test".to_string(),
        trigger_name: "ProvisionTrigger".to_string(),
        input: json!({
            "tenant_id": "id-test",
            "plan": "free"
        }),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.expect("should receive response");
    assert!(response.is_ok());

    // The execution should use the provided execution_id
    let execution = scheduler
        .get_execution(&specific_id.as_uuid())
        .await
        .expect("should query")
        .expect("should exist with specific ID");

    assert_eq!(execution.dag_name, "trigger_dispatch_test");
}

#[tokio::test]
async fn test_trigger_event_dag_name_and_trigger_name_matching() {
    let backend = InMemoryBackend::new();
    let scheduler = create_test_scheduler(backend).await;

    // Test that dag_name and trigger_name must match a valid registration
    let (response_tx, response_rx) = oneshot::channel();

    // ProvisionTrigger is only registered for trigger_dispatch_test, not failing_trigger_dag
    let event = TriggerEvent {
        execution_id: ExecutionId::new(),
        dag_name: "failing_trigger_dag".to_string(),
        trigger_name: "ProvisionTrigger".to_string(), // Wrong trigger for this DAG
        input: json!({}),
        response_tx,
    };

    scheduler.handle_trigger_event(event).await;

    let response = response_rx.await.expect("should receive response");
    assert!(response.is_err());
    assert!(response.unwrap_err().contains("not registered"));
}

// ============================================================================
// Tests: Integrated TriggerReceiver Path
// ============================================================================

#[tokio::test]
async fn test_scheduler_with_trigger_receiver_builder() {
    // Test that Scheduler can be configured with a trigger receiver
    let (transport, trigger_rx) = ChannelDispatch::channel(100);
    let backend = InMemoryBackend::new();

    // Build scheduler with trigger receiver
    let mut scheduler = create_test_scheduler(backend)
        .await
        .with_trigger_receiver(trigger_rx);

    // Dispatcher sends event
    let dispatcher = Dispatcher::new(transport);
    let input = ProvisionInput {
        tenant_id: "builder-test".to_string(),
        plan: "enterprise".to_string(),
    };

    let (execution_id, response_rx) = dispatcher
        .dispatch_async::<ProvisionTrigger>("trigger_dispatch_test", input)
        .await
        .expect("dispatch should succeed");

    // Use trigger_receiver_mut() to get the event
    let event = scheduler
        .trigger_receiver_mut()
        .recv()
        .await
        .expect("should receive event");

    assert_eq!(event.execution_id, execution_id);
    assert_eq!(event.dag_name, "trigger_dispatch_test");
    assert_eq!(event.trigger_name, "ProvisionTrigger");

    // Process the event
    scheduler.handle_trigger_event(event).await;

    // Wait for response
    let response = response_rx.await.expect("should receive response");
    assert!(response.is_ok(), "should succeed: {:?}", response);

    // Verify execution was created
    let execution = scheduler
        .get_execution(&execution_id.as_uuid())
        .await
        .expect("should query")
        .expect("should exist");
    assert_eq!(execution.dag_name, "trigger_dispatch_test");
}

#[tokio::test]
async fn test_scheduler_trigger_receiver_event_loop_pattern() {
    // Test the typical event loop pattern with TriggerReceiver
    let (transport, trigger_rx) = ChannelDispatch::channel(100);
    let backend = InMemoryBackend::new();

    let mut scheduler = create_test_scheduler(backend)
        .await
        .with_trigger_receiver(trigger_rx);

    let dispatcher = Dispatcher::new(transport);

    // Send multiple events
    let mut response_rxs = Vec::new();
    let mut execution_ids = Vec::new();

    for i in 0..3 {
        let input = ProvisionInput {
            tenant_id: format!("event-loop-test-{}", i),
            plan: "starter".to_string(),
        };

        let (execution_id, response_rx) = dispatcher
            .dispatch_async::<ProvisionTrigger>("trigger_dispatch_test", input)
            .await
            .expect("dispatch should succeed");

        execution_ids.push(execution_id);
        response_rxs.push(response_rx);
    }

    // Process all events via trigger_receiver_mut() (simulating event loop)
    for _ in 0..3 {
        if let Some(event) = scheduler.trigger_receiver_mut().recv().await {
            scheduler.handle_trigger_event(event).await;
        }
    }

    // All responses should be successful
    for response_rx in response_rxs {
        let response = response_rx.await.expect("should receive response");
        assert!(
            response.is_ok(),
            "all dispatches should succeed: {:?}",
            response
        );
    }

    // All executions should exist
    for execution_id in execution_ids {
        let execution = scheduler
            .get_execution(&execution_id.as_uuid())
            .await
            .expect("should query")
            .expect("should exist");
        assert_eq!(execution.dag_name, "trigger_dispatch_test");
    }
}

#[tokio::test]
async fn test_scheduler_trigger_receiver_concurrent_dispatch_and_process() {
    // Test concurrent dispatch and processing
    let (transport, trigger_rx) = ChannelDispatch::channel(100);
    let backend = InMemoryBackend::new();

    let scheduler = Arc::new(tokio::sync::Mutex::new(
        create_test_scheduler(backend)
            .await
            .with_trigger_receiver(trigger_rx),
    ));

    let dispatcher = Arc::new(Dispatcher::new(transport));

    // Spawn a processor task
    let scheduler_clone = Arc::clone(&scheduler);
    let processor = tokio::spawn(async move {
        let mut processed = 0;
        // Process up to 5 events
        while processed < 5 {
            let event = {
                let mut scheduler = scheduler_clone.lock().await;
                scheduler.trigger_receiver_mut().recv().await
            };

            if let Some(event) = event {
                let scheduler = scheduler_clone.lock().await;
                scheduler.handle_trigger_event(event).await;
                processed += 1;
            }
        }
        processed
    });

    // Dispatch 5 events concurrently
    let mut handles = Vec::new();
    for i in 0..5 {
        let dispatcher = Arc::clone(&dispatcher);
        let handle = tokio::spawn(async move {
            let input = ProvisionInput {
                tenant_id: format!("concurrent-{}", i),
                plan: "pro".to_string(),
            };

            dispatcher
                .dispatch::<ProvisionTrigger>("trigger_dispatch_test", input)
                .await
        });
        handles.push(handle);
    }

    // Wait for all dispatches
    for handle in handles {
        let result = handle.await.expect("task should complete");
        assert!(result.is_ok(), "dispatch should succeed: {:?}", result);
    }

    // Wait for processor
    let processed = processor.await.expect("processor should complete");
    assert_eq!(processed, 5);
}
