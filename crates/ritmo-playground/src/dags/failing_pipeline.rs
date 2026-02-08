//! Failing Pipeline DAG
//!
//! A linear pipeline where task_b fails unless the `TASK_B_SUCCEED` env var is set.
//! Used to test the `resume` command:
//!
//! ```bash
//! # 1. Run — task_b fails
//! playground run failing_pipeline
//!
//! # 2. Resume — set env var so task_b succeeds
//! TASK_B_SUCCEED=1 playground resume <execution-id>
//! ```
//!
//! Pipeline: task_a → task_b → task_c

use pergamini_orchestrator::{dag, task, Input, TaskContext, TaskError, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

#[dag(name = "failing_pipeline", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct FailingPipelineDag {}

/// First task — always succeeds.
#[task(dag = FailingPipelineDag, idempotent = true)]
async fn task_a(_ctx: TaskContext<FailingPipelineDag>) -> TaskResult<Value> {
    eprintln!("[task_a] Starting — initializing pipeline");
    sleep(Duration::from_secs(1)).await;
    eprintln!("[task_a] Done");

    Ok(json!({
        "step": "a",
        "message": "Initialized",
        "value": 42
    }))
}

#[derive(Debug, Deserialize)]
struct TaskBInput {
    task_a: TaskAOutput,
}

#[derive(Debug, Deserialize)]
struct TaskAOutput {
    value: i32,
}

/// Second task — fails unless TASK_B_SUCCEED=1 is set.
#[task(dag = FailingPipelineDag, depends_on = [task_a], idempotent = true)]
async fn task_b(
    _ctx: TaskContext<FailingPipelineDag>,
    Input(input): Input<TaskBInput>,
) -> TaskResult<Value> {
    eprintln!("[task_b] Starting — received value={}", input.task_a.value);
    sleep(Duration::from_secs(1)).await;

    if std::env::var("TASK_B_SUCCEED").is_err() {
        eprintln!("[task_b] FAILING — set TASK_B_SUCCEED=1 to make this succeed");
        return Err(TaskError::fatal(
            "Simulated failure: payment gateway timeout",
        ));
    }

    eprintln!("[task_b] Done — succeeded");
    Ok(json!({
        "step": "b",
        "processed": true,
        "value": input.task_a.value * 2
    }))
}

#[derive(Debug, Deserialize)]
struct TaskCInput {
    task_b: TaskBOutput,
}

#[derive(Debug, Deserialize)]
struct TaskBOutput {
    value: i32,
}

/// Third task — runs after task_b succeeds.
#[task(dag = FailingPipelineDag, depends_on = [task_b], idempotent = true)]
async fn task_c(
    _ctx: TaskContext<FailingPipelineDag>,
    Input(input): Input<TaskCInput>,
) -> TaskResult<Value> {
    eprintln!(
        "[task_c] Starting — finalizing with value={}",
        input.task_b.value
    );
    sleep(Duration::from_secs(1)).await;
    eprintln!("[task_c] Done");

    Ok(json!({
        "step": "c",
        "final_value": input.task_b.value + 10,
        "message": "Pipeline completed successfully"
    }))
}
