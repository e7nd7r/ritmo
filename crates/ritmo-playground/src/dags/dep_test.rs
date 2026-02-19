//! Test DAG for verifying `Dep<T>` extraction through LocalExecutor.
//!
//! This DAG declares `state = PlaygroundWorkerState` and a task that uses `Dep<T>`
//! to extract a dependency. If worker state is not plumbed through the
//! LocalExecutor → Worker chain, this task will fail at runtime.

use pergamini_orchestrator::{dag, task, Dep, TaskContext, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::state::{FakeDatabase, PlaygroundWorkerState};

// ---------------------------------------------------------------------------
// DAG
// ---------------------------------------------------------------------------

#[dag(name = "dep_test", version = "1.0", state = PlaygroundWorkerState)]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct DepTestDag {}

// ---------------------------------------------------------------------------
// Task using Dep<T>
// ---------------------------------------------------------------------------

#[task(dag = DepTestDag, idempotent = true)]
async fn use_database(
    _ctx: TaskContext<DepTestDag>,
    Dep(db): Dep<FakeDatabase>,
) -> TaskResult<Value> {
    eprintln!("[use_database] Got database URL: {}", db.url);
    Ok(json!({
        "db_url": db.url,
        "status": "connected",
    }))
}
