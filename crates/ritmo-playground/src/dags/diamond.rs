//! Diamond DAG
//!
//! A diamond-shaped topology that exercises parallel execution and join:
//!
//! ```text
//!     start
//!    /     \
//!  left   right    (parallel branches)
//!    \     /
//!      join        (fan-in)
//! ```

use pergamini_orchestrator::{dag, task, Input, TaskContext, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

#[dag(name = "diamond", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct DiamondDag {}

// ============================================================================
// start — root task
// ============================================================================

#[task(dag = DiamondDag, idempotent = true)]
async fn start(_ctx: TaskContext<DiamondDag>) -> TaskResult<Value> {
    eprintln!("[start] Producing seed data");
    sleep(Duration::from_millis(200)).await;

    Ok(json!({
        "seed": 42,
        "label": "origin"
    }))
}

// ============================================================================
// left_branch — parallel branch A
// ============================================================================

#[derive(Debug, Deserialize)]
struct LeftInput {
    start: StartOutput,
}

#[derive(Debug, Deserialize)]
struct StartOutput {
    seed: i64,
}

#[task(dag = DiamondDag, depends_on = [start], idempotent = true)]
async fn left_branch(
    _ctx: TaskContext<DiamondDag>,
    Input(input): Input<LeftInput>,
) -> TaskResult<Value> {
    eprintln!("[left_branch] Processing seed={}", input.start.seed);
    sleep(Duration::from_millis(300)).await;

    let result = input.start.seed * 2;
    eprintln!("[left_branch] Done — result={result}");

    Ok(json!({
        "branch": "left",
        "value": result
    }))
}

// ============================================================================
// right_branch — parallel branch B
// ============================================================================

#[derive(Debug, Deserialize)]
struct RightInput {
    start: RightStartOutput,
}

#[derive(Debug, Deserialize)]
struct RightStartOutput {
    seed: i64,
}

#[task(dag = DiamondDag, depends_on = [start], idempotent = true)]
async fn right_branch(
    _ctx: TaskContext<DiamondDag>,
    Input(input): Input<RightInput>,
) -> TaskResult<Value> {
    eprintln!("[right_branch] Processing seed={}", input.start.seed);
    sleep(Duration::from_millis(400)).await;

    let result = input.start.seed + 100;
    eprintln!("[right_branch] Done — result={result}");

    Ok(json!({
        "branch": "right",
        "value": result
    }))
}

// ============================================================================
// join — fan-in: merges both branches
// ============================================================================

#[derive(Debug, Deserialize)]
struct JoinInput {
    left_branch: BranchOutput,
    right_branch: BranchOutput,
}

#[derive(Debug, Deserialize)]
struct BranchOutput {
    branch: String,
    value: i64,
}

#[task(dag = DiamondDag, depends_on = [left_branch, right_branch], idempotent = true)]
async fn join(_ctx: TaskContext<DiamondDag>, Input(input): Input<JoinInput>) -> TaskResult<Value> {
    eprintln!(
        "[join] Merging left={} right={}",
        input.left_branch.value, input.right_branch.value
    );
    sleep(Duration::from_millis(150)).await;

    let total = input.left_branch.value + input.right_branch.value;
    eprintln!("[join] Done — total={total}");

    Ok(json!({
        "left": input.left_branch.value,
        "right": input.right_branch.value,
        "total": total,
        "branches_merged": [input.left_branch.branch, input.right_branch.branch]
    }))
}
