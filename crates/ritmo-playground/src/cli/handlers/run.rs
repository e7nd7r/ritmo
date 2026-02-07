//! Handler for the `run` command.
//!
//! Executes a DAG and displays real-time progress.

use crate::cli::Cli;
use crate::context::OrchestratorHandle;
use crate::display::{DagSummary, DisplayConfig, ProgressDisplay};
use crate::render::OutputFormat as RenderFormat;
use pergamini_orchestrator::{DagExecution, DagStatus, OrchestratorError};
use serde_json::Value;
use std::process;
use std::time::Duration;
use tokio::time::sleep;

/// Execute the run command.
///
/// # Arguments
/// * `ctx` - Application context with orchestrator
/// * `cli` - CLI arguments
/// * `dag_name` - Name of the DAG to execute
/// * `payload` - Optional JSON payload string
pub async fn execute(
    orchestrator: &OrchestratorHandle,
    cli: &Cli,
    dag_name: &str,
    payload: Option<&str>,
) {
    // Configure display based on output format
    let display_config = match cli.output {
        RenderFormat::Json => DisplayConfig::json(),
        _ if cli.no_color => DisplayConfig::no_color(),
        _ => DisplayConfig::default(),
    };

    let mut display = ProgressDisplay::new(display_config);

    // Parse payload
    let payload_value: Value = match payload {
        Some(p) => match serde_json::from_str(p) {
            Ok(v) => v,
            Err(e) => {
                display.error(&format!("Invalid JSON payload: {}", e));
                process::exit(1);
            }
        },
        None => Value::Object(serde_json::Map::new()),
    };

    // Show startup info
    display.info(&format!("Starting DAG: {}", dag_name));

    orchestrator.start();

    let execution_id = match orchestrator.schedule(dag_name, payload_value).await {
        Ok(id) => id,
        Err(e) => {
            handle_error(&display, e);
            orchestrator.shutdown().await;
            process::exit(1);
        }
    };

    // Poll for completion
    let poll_interval = Duration::from_millis(100);
    let execution = loop {
        sleep(poll_interval).await;

        match orchestrator.status(execution_id).await {
            Ok(Some(exec)) if exec.status.is_terminal() => break exec,
            Ok(Some(_)) => continue,
            Ok(None) => {
                display.error(&format!("Execution {} not found", execution_id));
                orchestrator.shutdown().await;
                process::exit(1);
            }
            Err(e) => {
                handle_error(&display, e);
                orchestrator.shutdown().await;
                process::exit(1);
            }
        }
    };

    orchestrator.shutdown().await;
    show_summary(&mut display, dag_name, &execution);

    if execution.status == DagStatus::Failed {
        process::exit(1);
    }
}

/// Show execution summary.
fn show_summary(display: &mut ProgressDisplay, dag_name: &str, execution: &DagExecution) {
    let duration_secs = execution.completed_at.map_or(0.0, |end| {
        execution.started_at.map_or(0.0, |start| {
            (end - start).num_milliseconds() as f64 / 1000.0
        })
    });

    let tasks_skipped = execution
        .task_count
        .saturating_sub(execution.tasks_completed)
        .saturating_sub(execution.tasks_failed);

    display.dag_summary(&DagSummary {
        dag: dag_name.to_string(),
        status: execution.status,
        duration_secs,
        tasks_completed: execution.tasks_completed,
        tasks_failed: execution.tasks_failed,
        tasks_skipped,
        tasks_total: execution.task_count,
    });
}

/// Handle orchestrator errors with appropriate display.
fn handle_error(display: &ProgressDisplay, error: OrchestratorError) {
    match error {
        OrchestratorError::DagNotFound(name) => {
            display.error(&format!("DAG '{}' not found in registry", name));
            display.info("Run 'playground list' to see available DAGs");
        }
        OrchestratorError::DagBuildError(msg) => {
            display.error(&format!("Failed to build DAG: {}", msg));
        }
        OrchestratorError::Scheduler(e) => {
            display.error(&format!("Scheduler error: {}", e));
        }
        OrchestratorError::StorageConnection(msg) => {
            display.error(&format!("Storage connection error: {}", msg));
        }
        OrchestratorError::ExecutorCreation(msg) => {
            display.error(&format!("Executor creation error: {}", msg));
        }
        _ => {
            display.error(&format!("Error: {}", error));
        }
    }
}
