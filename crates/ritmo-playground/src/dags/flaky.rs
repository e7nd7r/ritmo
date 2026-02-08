//! Flaky Task DAG
//!
//! A pipeline where the middle task fails randomly to test retry logic:
//!
//! ```text
//! setup → flaky → cleanup
//! ```
//!
//! The `flaky` task fails on the first attempt and succeeds on retry,
//! exercising the orchestrator's retry strategy and exponential backoff.

use pergamini_orchestrator::{dag, task, Input, TaskContext, TaskError, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

#[dag(name = "flaky_task", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct FlakyTaskDag {}

// ============================================================================
// setup — root task, always succeeds
// ============================================================================

#[task(dag = FlakyTaskDag, idempotent = true)]
async fn setup(_ctx: TaskContext<FlakyTaskDag>) -> TaskResult<Value> {
    eprintln!("[setup] Preparing environment");
    sleep(Duration::from_millis(200)).await;
    eprintln!("[setup] Done");

    Ok(json!({"ready": true, "attempt_seed": 0}))
}

// ============================================================================
// flaky — fails randomly with a retryable error
// ============================================================================

#[derive(Debug, Deserialize)]
struct FlakyInput {
    setup: SetupOutput,
}

#[derive(Debug, Deserialize)]
struct SetupOutput {
    ready: bool,
}

#[task(dag = FlakyTaskDag, depends_on = [setup], idempotent = true)]
async fn flaky(
    ctx: TaskContext<FlakyTaskDag>,
    Input(input): Input<FlakyInput>,
) -> TaskResult<Value> {
    eprintln!(
        "[flaky] Starting (attempt {}/{}, ready={})",
        ctx.attempt(),
        ctx.max_attempts(),
        input.setup.ready,
    );
    sleep(Duration::from_millis(300)).await;

    // Fail on the first attempt, succeed on retry.
    // This deterministically exercises the retry mechanism.
    if ctx.attempt() == 1 {
        eprintln!("[flaky] FAILING (retryable) — simulated transient error");
        return Err(TaskError::retryable(
            "Simulated transient failure: service temporarily unavailable",
        ));
    }

    eprintln!("[flaky] Succeeded on attempt {}", ctx.attempt());
    Ok(json!({
        "success": true,
        "attempt": ctx.attempt(),
    }))
}

// ============================================================================
// cleanup — runs after flaky succeeds
// ============================================================================

#[derive(Debug, Deserialize)]
struct CleanupInput {
    flaky: FlakyOutput,
}

#[derive(Debug, Deserialize)]
struct FlakyOutput {
    attempt: u32,
}

#[task(dag = FlakyTaskDag, depends_on = [flaky], idempotent = true)]
async fn cleanup(
    _ctx: TaskContext<FlakyTaskDag>,
    Input(input): Input<CleanupInput>,
) -> TaskResult<Value> {
    eprintln!(
        "[cleanup] Cleaning up (flaky succeeded on attempt {})",
        input.flaky.attempt,
    );
    sleep(Duration::from_millis(150)).await;
    eprintln!("[cleanup] Done");

    Ok(json!({
        "cleaned": true,
        "flaky_attempt": input.flaky.attempt,
    }))
}
