//! Simple Pipeline DAG
//!
//! A basic linear pipeline: task_a → task_b → task_c
//!
//! Each task simulates some work and passes data to the next.

use pergamini_orchestrator::{dag, task, TaskContext, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::sleep;

/// Simple pipeline DAG with a linear chain of tasks.
///
/// # Example
/// ```bash
/// playground run simple_pipeline
/// ```
#[dag(name = "simple_pipeline", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, fake::Dummy)]
pub struct SimplePipelineDag {}

/// First task in the pipeline - initializes the process.
#[task(dag = SimplePipelineDag, idempotent = true)]
async fn task_a(_ctx: TaskContext<SimplePipelineDag>) -> TaskResult<Value> {
    eprintln!("[task_a] Starting — initializing pipeline");
    sleep(Duration::from_millis(500)).await;
    eprintln!("[task_a] Done — value=1");

    Ok(json!({
        "step": "a",
        "message": "Initialized pipeline",
        "value": 1
    }))
}

/// Input for task_b - receives output from task_a.
#[derive(Debug, Deserialize)]
struct TaskBInput {
    task_a: TaskAOutput,
}

#[derive(Debug, Deserialize)]
struct TaskAOutput {
    step: String,
    message: String,
    value: i32,
}

/// Second task - processes data from task_a.
#[task(dag = SimplePipelineDag, depends_on = [task_a], idempotent = true)]
async fn task_b(
    _ctx: TaskContext<SimplePipelineDag>,
    pergamini_orchestrator::Input(input): pergamini_orchestrator::Input<TaskBInput>,
) -> TaskResult<Value> {
    eprintln!(
        "[task_b] Starting — received from task_a: step={}, value={}",
        input.task_a.step, input.task_a.value
    );
    sleep(Duration::from_millis(300)).await;

    let new_value = input.task_a.value * 2;
    eprintln!("[task_b] Done — value={new_value}");

    Ok(json!({
        "step": "b",
        "message": format!("Processed from {}: {}", input.task_a.step, input.task_a.message),
        "value": new_value,
        "previous_value": input.task_a.value
    }))
}

/// Input for task_c - receives output from task_b.
#[derive(Debug, Deserialize)]
struct TaskCInput {
    task_b: TaskBOutput,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct TaskBOutput {
    step: String,
    value: i32,
}

/// Third task - finalizes the pipeline.
#[task(dag = SimplePipelineDag, depends_on = [task_b], idempotent = true)]
async fn task_c(
    _ctx: TaskContext<SimplePipelineDag>,
    pergamini_orchestrator::Input(input): pergamini_orchestrator::Input<TaskCInput>,
) -> TaskResult<Value> {
    eprintln!(
        "[task_c] Starting — received from task_b: step={}, value={}",
        input.task_b.step, input.task_b.value
    );
    sleep(Duration::from_millis(200)).await;

    let final_value = input.task_b.value + 10;
    eprintln!("[task_c] Done — final_value={final_value}");

    Ok(json!({
        "step": "c",
        "message": "Pipeline completed",
        "final_value": final_value,
        "input_from_b": input.task_b.value
    }))
}
