//! Slow Pipeline DAG
//!
//! A linear pipeline with long-running tasks to test timeout behaviour:
//!
//! ```text
//! slow_a (3s) → slow_b (3s) → slow_c (3s)
//! ```
//!
//! Total execution time ~9 seconds. Useful for:
//! - Testing timeout enforcement
//! - Testing cancellation mid-execution
//! - Verifying progress display updates

use pergamini_orchestrator::{dag, task, Input, TaskContext, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

#[dag(name = "slow_pipeline", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct SlowPipelineDag {}

// ============================================================================
// slow_a — first long-running task
// ============================================================================

#[task(dag = SlowPipelineDag, idempotent = true)]
async fn slow_a(ctx: TaskContext<SlowPipelineDag>) -> TaskResult<Value> {
    eprintln!("[slow_a] Starting — will take 3 seconds");
    for i in 1..=3 {
        sleep(Duration::from_secs(1)).await;
        eprintln!("[slow_a] Progress: {i}/3 seconds");
        if ctx.is_cancelled() {
            eprintln!("[slow_a] Cancelled!");
            return Ok(json!({"step": "a", "cancelled": true}));
        }
    }
    eprintln!("[slow_a] Done");

    Ok(json!({"step": "a", "duration_secs": 3}))
}

// ============================================================================
// slow_b — second long-running task
// ============================================================================

#[derive(Debug, Deserialize)]
struct SlowBInput {
    slow_a: SlowAOutput,
}

#[derive(Debug, Deserialize)]
struct SlowAOutput {
    step: String,
}

#[task(dag = SlowPipelineDag, depends_on = [slow_a], idempotent = true)]
async fn slow_b(
    ctx: TaskContext<SlowPipelineDag>,
    Input(input): Input<SlowBInput>,
) -> TaskResult<Value> {
    eprintln!(
        "[slow_b] Starting after {} — will take 3 seconds",
        input.slow_a.step
    );
    for i in 1..=3 {
        sleep(Duration::from_secs(1)).await;
        eprintln!("[slow_b] Progress: {i}/3 seconds");
        if ctx.is_cancelled() {
            eprintln!("[slow_b] Cancelled!");
            return Ok(json!({"step": "b", "cancelled": true}));
        }
    }
    eprintln!("[slow_b] Done");

    Ok(json!({"step": "b", "duration_secs": 3}))
}

// ============================================================================
// slow_c — third long-running task
// ============================================================================

#[derive(Debug, Deserialize)]
struct SlowCInput {
    slow_b: SlowBOutput,
}

#[derive(Debug, Deserialize)]
struct SlowBOutput {
    step: String,
}

#[task(dag = SlowPipelineDag, depends_on = [slow_b], idempotent = true)]
async fn slow_c(
    ctx: TaskContext<SlowPipelineDag>,
    Input(input): Input<SlowCInput>,
) -> TaskResult<Value> {
    eprintln!(
        "[slow_c] Starting after {} — will take 3 seconds",
        input.slow_b.step
    );
    for i in 1..=3 {
        sleep(Duration::from_secs(1)).await;
        eprintln!("[slow_c] Progress: {i}/3 seconds");
        if ctx.is_cancelled() {
            eprintln!("[slow_c] Cancelled!");
            return Ok(json!({"step": "c", "cancelled": true}));
        }
    }
    eprintln!("[slow_c] Done — pipeline complete");

    Ok(json!({"step": "c", "duration_secs": 3, "total_secs": 9}))
}
