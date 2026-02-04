#![cfg(feature = "integration")]
//! Integration tests for DAG trigger registration.
//!
//! Tests that the `triggers = [...]` attribute on DAGs properly registers
//! trigger → DAG mappings at link time via inventory.

use pergamini_orchestrator::{
    dag, task, LocalExecutorConfig, OrchestratorBuilder, TaskContext, TaskResult, Trigger,
    TriggerContext, TriggerError,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

// Define trigger types for testing

// Input/Output types for triggers
#[derive(Debug, Clone, Deserialize)]
struct CreateAccountInput {
    account_name: String,
}

#[derive(Debug, Clone, Serialize)]
struct CreateAccountOutput {
    account_name: String,
}

#[derive(Debug, Clone, Deserialize)]
struct DeleteAccountInput {
    account_id: String,
}

#[derive(Debug, Clone, Serialize)]
struct DeleteAccountOutput {
    account_id: String,
}

#[derive(Debug, Clone, Deserialize)]
struct SharedInput {
    data: String,
}

#[derive(Debug, Clone, Serialize)]
struct SharedOutput {
    data: String,
}

// Trigger implementations
struct CreateAccountTrigger;

#[async_trait::async_trait]
impl Trigger for CreateAccountTrigger {
    type Input = CreateAccountInput;
    type Output = CreateAccountOutput;

    async fn execute(
        input: Self::Input,
        _ctx: TriggerContext,
    ) -> Result<Self::Output, TriggerError> {
        Ok(CreateAccountOutput {
            account_name: input.account_name,
        })
    }
}

struct DeleteAccountTrigger;

#[async_trait::async_trait]
impl Trigger for DeleteAccountTrigger {
    type Input = DeleteAccountInput;
    type Output = DeleteAccountOutput;

    async fn execute(
        input: Self::Input,
        _ctx: TriggerContext,
    ) -> Result<Self::Output, TriggerError> {
        Ok(DeleteAccountOutput {
            account_id: input.account_id,
        })
    }
}

struct SharedTrigger;

#[async_trait::async_trait]
impl Trigger for SharedTrigger {
    type Input = SharedInput;
    type Output = SharedOutput;

    async fn execute(
        input: Self::Input,
        _ctx: TriggerContext,
    ) -> Result<Self::Output, TriggerError> {
        Ok(SharedOutput { data: input.data })
    }
}

// DAG with a single trigger
#[dag(name = "provision_single", version = "1.0", triggers = [CreateAccountTrigger])]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SingleTriggerDag {
    pub account_name: String,
}

#[task(dag = SingleTriggerDag, idempotent = true)]
async fn create_account(_ctx: TaskContext<SingleTriggerDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

// DAG with multiple triggers
#[dag(name = "provision_multi", version = "1.0", triggers = [CreateAccountTrigger, DeleteAccountTrigger])]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct MultiTriggerDag {
    pub account_name: String,
}

#[task(dag = MultiTriggerDag, idempotent = true)]
async fn process_account(_ctx: TaskContext<MultiTriggerDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

// DAG with no triggers (default case)
#[dag(name = "no_triggers", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct NoTriggersDag {
    pub data: String,
}

#[task(dag = NoTriggersDag, idempotent = true)]
async fn no_trigger_task(_ctx: TaskContext<NoTriggersDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

// DAG that shares a trigger with another DAG (for testing ambiguous resolution)
#[dag(name = "shared_trigger_dag_a", version = "1.0", triggers = [SharedTrigger])]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SharedTriggerDagA {
    pub data: String,
}

#[task(dag = SharedTriggerDagA, idempotent = true)]
async fn shared_dag_a_task(_ctx: TaskContext<SharedTriggerDagA>) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

#[dag(name = "shared_trigger_dag_b", version = "1.0", triggers = [SharedTrigger])]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SharedTriggerDagB {
    pub data: String,
}

#[task(dag = SharedTriggerDagB, idempotent = true)]
async fn shared_dag_b_task(_ctx: TaskContext<SharedTriggerDagB>) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

// ============================================================================
// Tests using Orchestrator public API
// ============================================================================

/// Helper to create an orchestrator for testing.
async fn create_test_orchestrator() -> pergamini_orchestrator::Orchestrator<
    pergamini_orchestrator::InMemoryBackend,
    pergamini_orchestrator::LocalExecutor<
        pergamini_orchestrator::ChannelServerTransport,
        pergamini_orchestrator::ChannelClientFactory,
    >,
> {
    OrchestratorBuilder::new()
        .with_memory()
        .with_local_executor(LocalExecutorConfig::default())
        .await
        .unwrap()
        .build()
}

#[tokio::test]
async fn test_has_trigger_found() {
    let orchestrator = create_test_orchestrator().await;

    // DeleteAccountTrigger is registered for provision_multi
    assert!(
        orchestrator.has_trigger("provision_multi", "DeleteAccountTrigger"),
        "Should find DeleteAccountTrigger for provision_multi"
    );
}

#[tokio::test]
async fn test_has_trigger_wrong_dag() {
    let orchestrator = create_test_orchestrator().await;

    // DeleteAccountTrigger is NOT registered for provision_single
    assert!(
        !orchestrator.has_trigger("provision_single", "DeleteAccountTrigger"),
        "DeleteAccountTrigger should not be found for provision_single"
    );
}

#[tokio::test]
async fn test_has_trigger_unknown_trigger() {
    let orchestrator = create_test_orchestrator().await;

    assert!(
        !orchestrator.has_trigger("provision_multi", "NonExistentTrigger"),
        "Unknown trigger should return false"
    );
}

#[tokio::test]
async fn test_has_trigger_unknown_dag() {
    let orchestrator = create_test_orchestrator().await;

    assert!(
        !orchestrator.has_trigger("nonexistent_dag", "DeleteAccountTrigger"),
        "Unknown DAG should return false"
    );
}

#[tokio::test]
async fn test_has_trigger_shared_trigger() {
    let orchestrator = create_test_orchestrator().await;

    // SharedTrigger is registered for both shared_trigger_dag_a and shared_trigger_dag_b
    assert!(
        orchestrator.has_trigger("shared_trigger_dag_a", "SharedTrigger"),
        "SharedTrigger should be found for shared_trigger_dag_a"
    );
    assert!(
        orchestrator.has_trigger("shared_trigger_dag_b", "SharedTrigger"),
        "SharedTrigger should be found for shared_trigger_dag_b"
    );
}

#[tokio::test]
async fn test_has_trigger_multiple_triggers() {
    let orchestrator = create_test_orchestrator().await;

    // provision_multi has both CreateAccountTrigger and DeleteAccountTrigger
    assert!(
        orchestrator.has_trigger("provision_multi", "CreateAccountTrigger"),
        "CreateAccountTrigger should be found for provision_multi"
    );
    assert!(
        orchestrator.has_trigger("provision_multi", "DeleteAccountTrigger"),
        "DeleteAccountTrigger should be found for provision_multi"
    );
}

#[tokio::test]
async fn test_dag_without_triggers() {
    let orchestrator = create_test_orchestrator().await;

    // no_triggers DAG should not have any triggers
    assert!(
        !orchestrator.has_trigger("no_triggers", "CreateAccountTrigger"),
        "no_triggers should not have CreateAccountTrigger"
    );
    assert!(
        !orchestrator.has_trigger("no_triggers", "DeleteAccountTrigger"),
        "no_triggers should not have DeleteAccountTrigger"
    );
}
