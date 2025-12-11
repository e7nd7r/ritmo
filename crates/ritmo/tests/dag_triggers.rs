//! Integration tests for DAG trigger registration.
//!
//! Tests that the `triggers = [...]` attribute on DAGs properly registers
//! trigger → DAG mappings at link time via inventory.

use pergamini_orchestrator::{
    dag, find_dag_for_trigger, get_trigger_registrations, task, EventSender, TaskResult, Trigger,
    TriggerContext, TriggerError, TriggerRegistration,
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

#[test]
fn test_single_trigger_registration() {
    // CreateAccountTrigger should map to both SingleTriggerDag and MultiTriggerDag
    let registrations: Vec<&TriggerRegistration> =
        get_trigger_registrations::<CreateAccountTrigger>().collect();

    // Should have registrations (at least 2 from our test DAGs)
    assert!(
        registrations.len() >= 2,
        "Expected at least 2 registrations for CreateAccountTrigger, got {}",
        registrations.len()
    );

    // Verify the trigger name
    for reg in &registrations {
        assert_eq!(reg.trigger_name, "CreateAccountTrigger");
    }
}

#[test]
fn test_multi_trigger_dag() {
    // DeleteAccountTrigger should map to MultiTriggerDag
    let registrations: Vec<&TriggerRegistration> =
        get_trigger_registrations::<DeleteAccountTrigger>().collect();

    // Should have exactly 1 registration
    assert!(
        !registrations.is_empty(),
        "Expected at least 1 registration for DeleteAccountTrigger"
    );

    // Find the one for MultiTriggerDag
    let reg = registrations
        .iter()
        .find(|r| r.dag_name == "provision_multi")
        .expect("Should find provision_multi for DeleteAccountTrigger");

    assert_eq!(reg.trigger_name, "DeleteAccountTrigger");
    assert_eq!(reg.dag_name, "provision_multi");
}

#[test]
fn test_no_triggers() {
    // Type that is not registered as a trigger
    struct UnknownTrigger;

    let registrations: Vec<&TriggerRegistration> =
        get_trigger_registrations::<UnknownTrigger>().collect();

    assert!(
        registrations.is_empty(),
        "UnknownTrigger should have no registrations"
    );
}

#[test]
fn test_find_dag_for_unique_trigger() {
    // DeleteAccountTrigger maps to exactly one DAG
    let dag_name = find_dag_for_trigger::<DeleteAccountTrigger>();
    assert_eq!(
        dag_name,
        Some("provision_multi"),
        "DeleteAccountTrigger should map to provision_multi"
    );
}

#[test]
fn test_find_dag_for_ambiguous_trigger() {
    // SharedTrigger maps to multiple DAGs, so find_dag_for_trigger returns None
    let dag_name = find_dag_for_trigger::<SharedTrigger>();
    assert!(
        dag_name.is_none(),
        "SharedTrigger is ambiguous and should return None"
    );
}

#[test]
fn test_find_dag_for_unknown_trigger() {
    struct NoSuchTrigger;

    let dag_name = find_dag_for_trigger::<NoSuchTrigger>();
    assert!(dag_name.is_none(), "Unknown trigger should return None");
}

#[test]
fn test_trigger_registration_type_ids() {
    // Verify that TypeIds are properly set
    let registrations: Vec<&TriggerRegistration> =
        get_trigger_registrations::<CreateAccountTrigger>().collect();

    for reg in &registrations {
        assert_eq!(
            reg.trigger_type_id,
            std::any::TypeId::of::<CreateAccountTrigger>()
        );
    }
}

#[test]
fn test_shared_trigger_multiple_dags() {
    // SharedTrigger maps to both SharedTriggerDagA and SharedTriggerDagB
    let registrations: Vec<&TriggerRegistration> =
        get_trigger_registrations::<SharedTrigger>().collect();

    assert_eq!(
        registrations.len(),
        2,
        "SharedTrigger should map to exactly 2 DAGs"
    );

    let dag_names: Vec<&str> = registrations.iter().map(|r| r.dag_name).collect();
    assert!(
        dag_names.contains(&"shared_trigger_dag_a"),
        "Should contain shared_trigger_dag_a"
    );
    assert!(
        dag_names.contains(&"shared_trigger_dag_b"),
        "Should contain shared_trigger_dag_b"
    );
}
