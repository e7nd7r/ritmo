#![cfg(feature = "integration")]
//! Integration tests for DAG trigger registration.
//!
//! Tests that the `triggers = [...]` attribute on DAGs properly registers
//! trigger → DAG mappings at link time via inventory.

use pergamini_orchestrator::{
    dag, find_trigger_registration_for_dag, task, EventSender, TaskResult, Trigger, TriggerContext,
    TriggerError,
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
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SingleTriggerDag {
    pub account_name: String,
}

#[task(dag = SingleTriggerDag, idempotent = true)]
async fn create_account(
    _ctx: &SingleTriggerDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

// DAG with multiple triggers
#[dag(name = "provision_multi", version = "1.0", triggers = [CreateAccountTrigger, DeleteAccountTrigger])]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct MultiTriggerDag {
    pub account_name: String,
}

#[task(dag = MultiTriggerDag, idempotent = true)]
async fn process_account(
    _ctx: &MultiTriggerDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

// DAG with no triggers (default case)
#[dag(name = "no_triggers", version = "1.0")]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct NoTriggersDag {
    pub data: String,
}

#[task(dag = NoTriggersDag, idempotent = true)]
async fn no_trigger_task(
    _ctx: &NoTriggersDag,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

// DAG that shares a trigger with another DAG (for testing ambiguous resolution)
#[dag(name = "shared_trigger_dag_a", version = "1.0", triggers = [SharedTrigger])]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SharedTriggerDagA {
    pub data: String,
}

#[task(dag = SharedTriggerDagA, idempotent = true)]
async fn shared_dag_a_task(
    _ctx: &SharedTriggerDagA,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

#[dag(name = "shared_trigger_dag_b", version = "1.0", triggers = [SharedTrigger])]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SharedTriggerDagB {
    pub data: String,
}

#[task(dag = SharedTriggerDagB, idempotent = true)]
async fn shared_dag_b_task(
    _ctx: &SharedTriggerDagB,
    _events: EventSender,
) -> TaskResult<serde_json::Value> {
    Ok(json!({}))
}

// ============================================================================
// Tests for find_trigger_registration_for_dag
// ============================================================================

#[test]
fn test_find_trigger_registration_for_dag_found() {
    // DeleteAccountTrigger is registered for provision_multi
    let registration = find_trigger_registration_for_dag("provision_multi", "DeleteAccountTrigger");
    assert!(
        registration.is_some(),
        "Should find DeleteAccountTrigger for provision_multi"
    );

    let reg = registration.unwrap();
    assert_eq!(reg.trigger_name, "DeleteAccountTrigger");
    assert_eq!(reg.dag_name, "provision_multi");
}

#[test]
fn test_find_trigger_registration_for_dag_wrong_dag() {
    // DeleteAccountTrigger is NOT registered for provision_single
    let registration =
        find_trigger_registration_for_dag("provision_single", "DeleteAccountTrigger");
    assert!(
        registration.is_none(),
        "DeleteAccountTrigger should not be found for provision_single"
    );
}

#[test]
fn test_find_trigger_registration_for_dag_unknown_trigger() {
    let registration = find_trigger_registration_for_dag("provision_multi", "NonExistentTrigger");
    assert!(registration.is_none(), "Unknown trigger should return None");
}

#[test]
fn test_find_trigger_registration_for_dag_unknown_dag() {
    let registration = find_trigger_registration_for_dag("nonexistent_dag", "DeleteAccountTrigger");
    assert!(registration.is_none(), "Unknown DAG should return None");
}

#[test]
fn test_find_trigger_registration_for_dag_shared_trigger() {
    // SharedTrigger is registered for both shared_trigger_dag_a and shared_trigger_dag_b
    let reg_a = find_trigger_registration_for_dag("shared_trigger_dag_a", "SharedTrigger");
    let reg_b = find_trigger_registration_for_dag("shared_trigger_dag_b", "SharedTrigger");

    assert!(
        reg_a.is_some(),
        "SharedTrigger should be found for shared_trigger_dag_a"
    );
    assert!(
        reg_b.is_some(),
        "SharedTrigger should be found for shared_trigger_dag_b"
    );

    // They should be different registrations (different dag_name)
    assert_eq!(reg_a.unwrap().dag_name, "shared_trigger_dag_a");
    assert_eq!(reg_b.unwrap().dag_name, "shared_trigger_dag_b");
}

#[test]
fn test_find_trigger_registration_for_dag_multiple_triggers() {
    // provision_multi has both CreateAccountTrigger and DeleteAccountTrigger
    let create_reg = find_trigger_registration_for_dag("provision_multi", "CreateAccountTrigger");
    let delete_reg = find_trigger_registration_for_dag("provision_multi", "DeleteAccountTrigger");

    assert!(
        create_reg.is_some(),
        "CreateAccountTrigger should be found for provision_multi"
    );
    assert!(
        delete_reg.is_some(),
        "DeleteAccountTrigger should be found for provision_multi"
    );
}

#[tokio::test]
async fn test_trigger_registration_execute() {
    // Test that the execute function works correctly
    let registration = find_trigger_registration_for_dag("provision_multi", "DeleteAccountTrigger")
        .expect("Should find DeleteAccountTrigger for provision_multi");

    let input = serde_json::json!({
        "account_id": "test-account-123"
    });

    let ctx = TriggerContext::new(uuid::Uuid::nil(), "provision_multi", "1.0");

    // Execute the trigger via the registration
    let result = (registration.execute)(input, ctx).await;
    assert!(result.is_ok(), "Trigger execution should succeed");

    let output = result.unwrap();
    assert_eq!(
        output["account_id"], "test-account-123",
        "Output should contain account_id"
    );
}
