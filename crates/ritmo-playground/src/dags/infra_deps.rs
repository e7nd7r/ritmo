//! Infrastructure Dependencies DAG
//!
//! Simulates tasks that depend on infrastructure services (database, HTTP).
//! Each task simulates accessing an external service and passing results
//! downstream.
//!
//! ```text
//! query_database → call_external_api → store_results
//! ```
//!
//! NOTE: This DAG simulates infrastructure access within the tasks themselves.
//! In production, real `Dep<T>` infrastructure injection requires configuring
//! the orchestrator with `#[dag(state = WorkerState)]` and an `AsRef<T>` impl.
//! See `libs/orchestrator/src/extractors.rs` for the full `Dep<T>` pattern.

use pergamini_orchestrator::{dag, task, Input, TaskContext, TaskOutput, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

#[dag(name = "infra_deps", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct InfraDepsDag {}

// ============================================================================
// Typed output structs
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct QueryResult {
    pub rows: Vec<Value>,
    pub count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, TaskOutput)]
pub struct ApiResponse {
    pub status: u16,
    pub synced_count: usize,
    pub request_id: String,
}

// ============================================================================
// query_database — simulates a database query
// ============================================================================

#[task(dag = InfraDepsDag, idempotent = true)]
async fn query_database(_ctx: TaskContext<InfraDepsDag>) -> TaskResult<Value> {
    eprintln!("[query_database] Querying users table (simulated)");
    sleep(Duration::from_millis(300)).await;

    // Simulate query results
    let rows = vec![
        json!({"id": 1, "name": "Alice", "email": "alice@example.com"}),
        json!({"id": 2, "name": "Bob", "email": "bob@example.com"}),
        json!({"id": 3, "name": "Carol", "email": "carol@example.com"}),
    ];

    let result = QueryResult {
        count: rows.len(),
        rows,
    };
    eprintln!("[query_database] Done — fetched {} rows", result.count);

    Ok(serde_json::to_value(result).expect("QueryResult is serializable"))
}

// ============================================================================
// call_external_api — simulates an HTTP call to sync data
// ============================================================================

#[derive(Debug, Deserialize)]
struct ApiInput {
    query_database: QueryResult,
}

#[task(dag = InfraDepsDag, depends_on = [query_database], idempotent = true)]
async fn call_external_api(
    _ctx: TaskContext<InfraDepsDag>,
    Input(input): Input<ApiInput>,
) -> TaskResult<Value> {
    let count = input.query_database.count;
    eprintln!("[call_external_api] Syncing {count} records to external API (simulated)");
    sleep(Duration::from_millis(400)).await;

    let response = ApiResponse {
        status: 200,
        synced_count: count,
        request_id: "req-abc-123".into(),
    };
    eprintln!(
        "[call_external_api] Done — status={}, synced={}",
        response.status, response.synced_count,
    );

    Ok(serde_json::to_value(response).expect("ApiResponse is serializable"))
}

// ============================================================================
// store_results — simulates storing the sync result back in the database
// ============================================================================

#[derive(Debug, Deserialize)]
struct StoreInput {
    call_external_api: ApiResponse,
}

#[task(dag = InfraDepsDag, depends_on = [call_external_api], idempotent = true)]
async fn store_results(
    _ctx: TaskContext<InfraDepsDag>,
    Input(input): Input<StoreInput>,
) -> TaskResult<Value> {
    let api = &input.call_external_api;
    eprintln!(
        "[store_results] Recording sync result: request={}, synced={}",
        api.request_id, api.synced_count,
    );
    sleep(Duration::from_millis(200)).await;

    eprintln!("[store_results] Done — audit record saved");
    Ok(json!({
        "audit_saved": true,
        "request_id": api.request_id,
        "synced_count": api.synced_count,
        "api_status": api.status,
    }))
}
