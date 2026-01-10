//! Handler for the `run` command.
//!
//! Executes a DAG and displays real-time progress.

use crate::cli::ExecutionModeArgs;
use crate::display::{DagSummary, DisplayConfig, ProgressDisplay};
use crate::render::OutputFormat as RenderFormat;
use crate::runner::{Runner, RunnerConfig, RunnerError};
use pergamini_orchestrator::scheduler::DagStatus;
use serde_json::Value;
use std::process;

/// Execute the run command.
///
/// # Arguments
/// * `dag_name` - Name of the DAG to execute
/// * `payload` - Optional JSON payload string
/// * `mode` - Execution mode (local or server)
/// * `format` - Output format (human, table, json)
/// * `no_color` - Whether to disable colored output
/// * `db` - Optional database URL (uses in-memory if not provided)
pub async fn execute(
    dag_name: String,
    payload: Option<String>,
    mode: ExecutionModeArgs,
    format: RenderFormat,
    no_color: bool,
    db: Option<String>,
) {
    // Configure display based on output format
    let display_config = match format {
        RenderFormat::Json => DisplayConfig::json(),
        _ if no_color => DisplayConfig::no_color(),
        _ => DisplayConfig::default(),
    };

    let mut display = ProgressDisplay::new(display_config);

    // Only local mode is supported for now
    if mode.mode != crate::cli::ExecutionMode::Local {
        display.error("Server mode not yet implemented. Use --mode local");
        process::exit(1);
    }

    // Parse payload
    let payload_value: Value = match payload {
        Some(ref p) => match serde_json::from_str(p) {
            Ok(v) => v,
            Err(e) => {
                display.error(&format!("Invalid JSON payload: {}", e));
                process::exit(1);
            }
        },
        None => Value::Object(serde_json::Map::new()),
    };

    // Configure runner
    let config = match db {
        Some(url) => RunnerConfig::default().with_postgres(url),
        None => RunnerConfig::default().with_memory(),
    };

    // Create runner
    let runner = match Runner::from(config).await {
        Ok(r) => r,
        Err(e) => {
            display.error(&format!("Failed to create runner: {}", e));
            process::exit(1);
        }
    };

    // Show startup info
    display.info(&format!("Starting DAG: {}", dag_name));

    // Run the DAG
    let result = runner.run_dag(&dag_name, payload_value).await;

    match result {
        Ok(execution) => {
            // Calculate duration
            let duration_secs = execution.completed_at.map_or(0.0, |end| {
                execution.started_at.map_or(0.0, |start| {
                    (end - start).num_milliseconds() as f64 / 1000.0
                })
            });

            // Calculate skipped tasks (task_count - completed - failed)
            let tasks_skipped = execution
                .task_count
                .saturating_sub(execution.tasks_completed)
                .saturating_sub(execution.tasks_failed);

            display.dag_summary(&DagSummary {
                dag: dag_name,
                status: execution.status,
                duration_secs,
                tasks_completed: execution.tasks_completed,
                tasks_failed: execution.tasks_failed,
                tasks_skipped,
                tasks_total: execution.task_count,
            });

            // Exit with error code if DAG failed
            if execution.status == DagStatus::Failed {
                process::exit(1);
            }
        }
        Err(e) => {
            handle_error(&display, e);
            process::exit(1);
        }
    }
}

/// Handle runner errors with appropriate display.
fn handle_error(display: &ProgressDisplay, error: RunnerError) {
    match error {
        RunnerError::DagNotFound(name) => {
            display.error(&format!("DAG '{}' not found in registry", name));
            display.info("Run 'playground list' to see available DAGs");
        }
        RunnerError::DagBuildError(msg) => {
            display.error(&format!("Failed to build DAG: {}", msg));
        }
        RunnerError::SchedulerError(e) => {
            display.error(&format!("Scheduler error: {}", e));
        }
        RunnerError::ExecutorError(msg) => {
            display.error(&format!("Executor error: {}", msg));
        }
        RunnerError::StorageError(msg) => {
            display.error(&format!("Storage error: {}", msg));
        }
    }
}
