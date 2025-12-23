#![cfg(feature = "integration")]
//! Integration tests for Dep<T> extraction.
//!
//! These tests validate the complete flow of infrastructure dependency
//! injection via `Dep<T>` extractors, including:
//! - Worker state registration
//! - State type downcasting
//! - AsRef<T> trait usage
//! - Integration with #[task] and #[rollback_task] macros

use pergamini_orchestrator::{
    dag, rollback_task, task, Dep, FromDeps, HasWorkerState, Input, TaskContext, TaskResult,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

// ============================================================================
// Test Infrastructure Types
// ============================================================================

/// Mock database pool for testing
#[derive(Clone)]
pub struct MockDbPool {
    connection_string: String,
    call_count: Arc<AtomicU32>,
}

impl MockDbPool {
    fn new(conn_str: &str) -> Self {
        Self {
            connection_string: conn_str.to_string(),
            call_count: Arc::new(AtomicU32::new(0)),
        }
    }

    fn use_pool(&self) -> String {
        self.call_count.fetch_add(1, Ordering::SeqCst);
        self.connection_string.clone()
    }
}

/// Mock cloud provider for testing
#[derive(Clone)]
pub struct MockCloudProvider {
    region: String,
    call_count: Arc<AtomicU32>,
}

impl MockCloudProvider {
    fn new(region: &str) -> Self {
        Self {
            region: region.to_string(),
            call_count: Arc::new(AtomicU32::new(0)),
        }
    }

    fn use_provider(&self) -> String {
        self.call_count.fetch_add(1, Ordering::SeqCst);
        self.region.clone()
    }
}

/// Mock HTTP client for testing
#[derive(Clone)]
pub struct MockHttpClient {
    base_url: String,
}

impl MockHttpClient {
    fn new(base_url: &str) -> Self {
        Self {
            base_url: base_url.to_string(),
        }
    }
}

// ============================================================================
// Worker State Implementations
// ============================================================================

/// Worker state for single dependency tests
#[derive(Clone, FromDeps)]
pub struct SingleDepWorkerState {
    db: MockDbPool,
}

/// Worker state for multiple dependencies
#[derive(Clone, FromDeps)]
pub struct MultiDepWorkerState {
    db: MockDbPool,
    cloud: MockCloudProvider,
}

/// Worker state for mixed tests (has all dependencies)
#[derive(Clone, FromDeps)]
pub struct FullWorkerState {
    db: MockDbPool,
    cloud: MockCloudProvider,
    http: MockHttpClient,
}

// ============================================================================
// Test 1: Single Dep<T> extraction
// ============================================================================

#[dag(name = "single_dep_dag", version = "1.0", state = SingleDepWorkerState, auto_register = false)]
pub struct SingleDepDag {
    pub tenant_id: String,
}

#[task(dag = SingleDepDag, idempotent = true)]
pub async fn task_with_single_dep(
    _ctx: TaskContext<SingleDepDag>,
    Dep(db): Dep<MockDbPool>,
) -> TaskResult<serde_json::Value> {
    let conn = db.use_pool();
    Ok(json!({
        "connection": conn,
        "status": "ok"
    }))
}

/// Test that a task can extract a single Dep<T> from worker state.
#[test]
fn test_single_dep_extraction_compiles() {
    // This test verifies that the macro expansion compiles correctly
    // when a task uses Dep<T> and the DAG has a state attribute
    let dag = SingleDepDag {
        tenant_id: "test-tenant".into(),
    }
    .into_dag();

    assert_eq!(dag.name, "single_dep_dag");
    assert_eq!(dag.version, "1.0");
    assert_eq!(dag.task_count(), 1);

    let task = dag.tasks.values().next().unwrap();
    assert_eq!(task.name, "task_with_single_dep");
}

/// Test that HasWorkerState is implemented for DAGs with state attribute.
#[test]
fn test_has_worker_state_trait() {
    // This test verifies the trait is implemented
    fn assert_has_worker_state<D: HasWorkerState>() {}

    assert_has_worker_state::<SingleDepDag>();
    assert_has_worker_state::<MultiDepDag>();
}

// ============================================================================
// Test 2: Multiple Dep<T> params in same task
// ============================================================================

#[dag(name = "multi_dep_dag", version = "1.0", state = MultiDepWorkerState, auto_register = false)]
pub struct MultiDepDag {
    pub resource_id: String,
}

#[task(dag = MultiDepDag, idempotent = true)]
pub async fn task_with_multiple_deps(
    _ctx: TaskContext<MultiDepDag>,
    Dep(db): Dep<MockDbPool>,
    Dep(cloud): Dep<MockCloudProvider>,
) -> TaskResult<serde_json::Value> {
    let conn = db.use_pool();
    let region = cloud.use_provider();

    Ok(json!({
        "connection": conn,
        "region": region,
        "status": "ok"
    }))
}

/// Test that a task can have multiple Dep<T> parameters.
#[test]
fn test_multiple_deps_same_task_compiles() {
    let dag = MultiDepDag {
        resource_id: "res-123".into(),
    }
    .into_dag();

    assert_eq!(dag.name, "multi_dep_dag");
    assert_eq!(dag.task_count(), 1);

    let task = dag.tasks.values().next().unwrap();
    assert_eq!(task.name, "task_with_multiple_deps");
}

// ============================================================================
// Test 3: Mixed Input<T> and Dep<T>
// ============================================================================

#[derive(Debug, Serialize, Deserialize)]
pub struct PreviousTaskOutput {
    pub db_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MixedInput {
    pub previous_task: PreviousTaskOutput,
}

#[dag(name = "mixed_dag", version = "1.0", state = MultiDepWorkerState, auto_register = false)]
pub struct MixedDag {
    pub project_id: String,
}

#[task(dag = MixedDag, idempotent = true)]
pub async fn root_task(_ctx: TaskContext<MixedDag>) -> TaskResult<PreviousTaskOutput> {
    Ok(PreviousTaskOutput {
        db_id: "db-456".into(),
    })
}

#[task(dag = MixedDag, depends_on = [root_task], idempotent = true)]
pub async fn task_with_mixed_extractors(
    _ctx: TaskContext<MixedDag>,
    Dep(db): Dep<MockDbPool>,
    Dep(cloud): Dep<MockCloudProvider>,
    Input(input): Input<MixedInput>,
) -> TaskResult<serde_json::Value> {
    let conn = db.use_pool();
    let region = cloud.use_provider();

    Ok(json!({
        "connection": conn,
        "region": region,
        "input_db_id": input.previous_task.db_id,
        "status": "ok"
    }))
}

/// Test that a task can use both Input<T> and Dep<T> extractors.
#[test]
fn test_mixed_input_and_deps_compiles() {
    let dag = MixedDag {
        project_id: "proj-789".into(),
    }
    .into_dag();

    assert_eq!(dag.name, "mixed_dag");
    assert_eq!(dag.task_count(), 2);

    // Verify both tasks exist
    assert!(dag.task_by_name("root_task").is_some());
    assert!(dag.task_by_name("task_with_mixed_extractors").is_some());

    // Verify dependency
    let mixed_task = dag.task_by_name("task_with_mixed_extractors").unwrap();
    let root_task = dag.task_by_name("root_task").unwrap();

    assert!(mixed_task.depends_on.contains(&root_task.id));
}

// ============================================================================
// Test 4: Rollback task with Dep<T>
// ============================================================================

#[dag(name = "rollback_dep_dag", version = "1.0", state = SingleDepWorkerState, auto_register = false)]
pub struct RollbackDepDag {
    pub resource_id: String,
}

#[rollback_task(dag = RollbackDepDag)]
pub async fn rollback_with_dep(
    _ctx: TaskContext<RollbackDepDag>,
    Dep(db): Dep<MockDbPool>,
) -> TaskResult<serde_json::Value> {
    let conn = db.use_pool();
    Ok(json!({
        "rollback_connection": conn,
        "status": "rolled_back"
    }))
}

#[task(dag = RollbackDepDag, rollback = rollback_with_dep)]
pub async fn forward_task_with_rollback(
    _ctx: TaskContext<RollbackDepDag>,
) -> TaskResult<serde_json::Value> {
    Ok(json!({"status": "created"}))
}

/// Test that rollback tasks can use Dep<T> extractors.
#[test]
fn test_rollback_task_with_deps_compiles() {
    let dag = RollbackDepDag {
        resource_id: "res-rollback".into(),
    }
    .into_dag();

    assert_eq!(dag.name, "rollback_dep_dag");
    assert_eq!(dag.task_count(), 2);

    // Verify both tasks exist
    let forward = dag.task_by_name("forward_task_with_rollback").unwrap();
    let rollback = dag.task_by_name("rollback_with_dep").unwrap();

    // Forward task should reference rollback task by name
    assert_eq!(forward.rollback_task, Some("rollback_with_dep".to_string()));

    // Rollback task should be marked as rollback
    assert!(rollback.is_rollback);
}

// ============================================================================
// Test 5: FromDeps derive macro
// ============================================================================

/// Test that #[derive(FromDeps)] correctly generates AsRef implementations.
#[test]
fn test_from_deps_derive_generates_as_ref() {
    let state = FullWorkerState {
        db: MockDbPool::new("postgres://test"),
        cloud: MockCloudProvider::new("us-east-1"),
        http: MockHttpClient::new("https://api.example.com"),
    };

    // These calls would fail to compile if AsRef wasn't implemented
    let db_ref: &MockDbPool = state.as_ref();
    let cloud_ref: &MockCloudProvider = state.as_ref();
    let http_ref: &MockHttpClient = state.as_ref();

    assert_eq!(db_ref.connection_string, "postgres://test");
    assert_eq!(cloud_ref.region, "us-east-1");
    assert_eq!(http_ref.base_url, "https://api.example.com");
}

/// Test that FromDeps allows Dep<T> extraction at runtime.
#[tokio::test]
async fn test_dep_extraction_via_from_deps() {
    use pergamini_orchestrator::FromDeps;

    let state = FullWorkerState {
        db: MockDbPool::new("postgres://runtime"),
        cloud: MockCloudProvider::new("eu-west-1"),
        http: MockHttpClient::new("https://runtime.api.com"),
    };

    // Extract dependencies using the FromDeps trait
    let db_dep: Dep<MockDbPool> = Dep::<MockDbPool>::from_deps(&state).await.unwrap();
    let cloud_dep: Dep<MockCloudProvider> =
        Dep::<MockCloudProvider>::from_deps(&state).await.unwrap();

    assert_eq!(db_dep.0.connection_string, "postgres://runtime");
    assert_eq!(cloud_dep.0.region, "eu-west-1");
}

// ============================================================================
// Test 6: Verify task structure with dependencies
// ============================================================================

/// Test that DAG structure correctly captures task with dependencies.
#[test]
fn test_dag_structure_with_deps() {
    let dag = MixedDag {
        project_id: "struct-test".into(),
    }
    .into_dag();

    // Check DAG constants
    assert_eq!(MixedDag::DAG_NAME, "mixed_dag");
    assert_eq!(MixedDag::DAG_VERSION, "1.0");

    // Check task count includes both root and dependent tasks
    assert_eq!(dag.task_count(), 2);

    // Verify dependency graph is correct
    use std::collections::HashSet;

    // Root task should be immediately ready (no dependencies)
    let ready = dag.ready_tasks(&HashSet::new());
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].name, "root_task");

    // After root completes, mixed task should be ready
    let mut completed = HashSet::new();
    completed.insert(dag.task_id("root_task").unwrap());

    let ready_after_root = dag.ready_tasks(&completed);
    assert_eq!(ready_after_root.len(), 1);
    assert_eq!(ready_after_root[0].name, "task_with_mixed_extractors");
}

// ============================================================================
// Test 7: DAG without state attribute
// ============================================================================

#[dag(name = "no_state_dag", version = "1.0", auto_register = false)]
pub struct NoStateDag {
    pub value: String,
}

#[task(dag = NoStateDag, idempotent = true)]
pub async fn task_without_deps(_ctx: TaskContext<NoStateDag>) -> TaskResult<serde_json::Value> {
    Ok(json!({"status": "ok"}))
}

/// Test that DAGs without state attribute work correctly.
#[test]
fn test_dag_without_state_compiles() {
    let dag = NoStateDag {
        value: "no-state".into(),
    }
    .into_dag();

    assert_eq!(dag.name, "no_state_dag");
    assert_eq!(dag.task_count(), 1);
}

// ============================================================================
// Test 8: Complex dependency chain with Dep<T>
// ============================================================================

#[derive(Debug, Serialize, Deserialize)]
pub struct Step1Output {
    pub step1_result: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Step2Output {
    pub step2_result: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Step2Input {
    pub step1: Step1Output,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Step3Input {
    pub step1: Step1Output,
    pub step2: Step2Output,
}

#[dag(name = "chain_dag", version = "1.0", state = FullWorkerState, auto_register = false)]
pub struct ChainDag {
    pub chain_id: String,
}

#[task(dag = ChainDag, idempotent = true)]
pub async fn step1(
    _ctx: TaskContext<ChainDag>,
    Dep(db): Dep<MockDbPool>,
) -> TaskResult<Step1Output> {
    let _ = db.use_pool();
    Ok(Step1Output {
        step1_result: "step1_done".into(),
    })
}

#[task(dag = ChainDag, depends_on = [step1], idempotent = true)]
pub async fn step2(
    _ctx: TaskContext<ChainDag>,
    Dep(cloud): Dep<MockCloudProvider>,
    Input(input): Input<Step2Input>,
) -> TaskResult<Step2Output> {
    let _ = cloud.use_provider();
    Ok(Step2Output {
        step2_result: format!("step2_from_{}", input.step1.step1_result),
    })
}

#[task(dag = ChainDag, depends_on = [step1, step2], idempotent = true)]
pub async fn step3(
    _ctx: TaskContext<ChainDag>,
    Dep(db): Dep<MockDbPool>,
    Dep(cloud): Dep<MockCloudProvider>,
    Input(input): Input<Step3Input>,
) -> TaskResult<serde_json::Value> {
    let conn = db.use_pool();
    let region = cloud.use_provider();

    Ok(json!({
        "connection": conn,
        "region": region,
        "step1": input.step1.step1_result,
        "step2": input.step2.step2_result
    }))
}

/// Test complex dependency chain with multiple Dep<T> and Input<T> extractors.
#[test]
fn test_complex_dependency_chain() {
    let dag = ChainDag {
        chain_id: "chain-test".into(),
    }
    .into_dag();

    assert_eq!(dag.name, "chain_dag");
    assert_eq!(dag.task_count(), 3);

    // Get task IDs
    let step1_id = dag.task_id("step1").unwrap();
    let step2_id = dag.task_id("step2").unwrap();

    // Verify step2 depends on step1
    let step2_task = dag.task_by_name("step2").unwrap();
    assert!(step2_task.depends_on.contains(&step1_id));

    // Verify step3 depends on both step1 and step2
    let step3_task = dag.task_by_name("step3").unwrap();
    assert!(step3_task.depends_on.contains(&step1_id));
    assert!(step3_task.depends_on.contains(&step2_id));
}
