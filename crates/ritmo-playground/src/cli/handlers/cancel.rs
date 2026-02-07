//! Handler for the `cancel` command.
//!
//! Cancels a running DAG execution and displays the final status.

use crate::cli::views::status::StatusOutput;
use crate::cli::Cli;
use crate::context::OrchestratorHandle;
use crate::display::{DagSummary, DisplayConfig, ProgressDisplay};
use crate::render::{get_skin, OutputFormat as RenderFormat, Render};
use pergamini_orchestrator::OrchestratorError;
use std::process;
use uuid::Uuid;

/// Execute the cancel command.
///
/// # Arguments
/// * `ctx` - Application context with orchestrator
/// * `cli` - CLI arguments
/// * `run_id` - Execution ID to cancel
pub async fn execute(orchestrator: &OrchestratorHandle, cli: &Cli, run_id: &str) {
    let display_config = match cli.output {
        RenderFormat::Json => DisplayConfig::json(),
        _ if cli.no_color => DisplayConfig::no_color(),
        _ => DisplayConfig::default(),
    };

    let display = ProgressDisplay::new(display_config);
    let skin = get_skin(cli.no_color);

    // Parse execution ID
    let execution_id = match Uuid::parse_str(run_id) {
        Ok(id) => id,
        Err(_) => {
            display.error(&format!("Invalid execution ID format: {}", run_id));
            display.info("Expected UUID format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx");
            process::exit(1);
        }
    };

    let orchestrator = &orchestrator;

    // Show current status before cancelling
    let execution = match orchestrator.status(execution_id).await {
        Ok(Some(exec)) => exec,
        Ok(None) => {
            display.error(&format!("Execution not found: {}", execution_id));
            process::exit(1);
        }
        Err(e) => {
            handle_error(&display, e);
            process::exit(1);
        }
    };

    let task_states = match orchestrator.task_states(execution_id).await {
        Ok(states) => states,
        Err(e) => {
            handle_error(&display, e);
            process::exit(1);
        }
    };

    // Check if execution is in a terminal state before attempting cancel
    if execution.status.is_terminal() {
        display.error(&format!(
            "Cannot cancel execution {}: status is {:?}",
            execution_id, execution.status
        ));
        process::exit(1);
    }

    // Show pre-cancel status
    display.info(&format!(
        "Cancelling execution {} (DAG: {}, status: {:?})",
        execution_id, execution.dag_name, execution.status
    ));

    let pre_status = StatusOutput::new(&execution, &task_states);
    pre_status.print(cli.output, &skin);

    // Cancel the execution
    if let Err(e) = orchestrator.cancel(execution_id).await {
        handle_error(&display, e);
        process::exit(1);
    }

    display.info("Execution cancelled successfully.");

    // Show final status with task details
    let final_execution = match orchestrator.status(execution_id).await {
        Ok(Some(exec)) => exec,
        Ok(None) => {
            display.error(&format!(
                "Execution {} not found after cancellation",
                execution_id
            ));
            process::exit(1);
        }
        Err(e) => {
            handle_error(&display, e);
            process::exit(1);
        }
    };

    let final_task_states = match orchestrator.task_states(execution_id).await {
        Ok(states) => states,
        Err(e) => {
            handle_error(&display, e);
            process::exit(1);
        }
    };

    let final_status = StatusOutput::new(&final_execution, &final_task_states);
    final_status.print(cli.output, &skin);

    // Show summary line
    let duration_secs = final_execution.completed_at.map_or(0.0, |end| {
        final_execution.started_at.map_or(0.0, |start| {
            (end - start).num_milliseconds() as f64 / 1000.0
        })
    });

    let tasks_cancelled = final_execution
        .task_count
        .saturating_sub(final_execution.tasks_completed)
        .saturating_sub(final_execution.tasks_failed);

    let mut display = ProgressDisplay::new(match cli.output {
        RenderFormat::Json => DisplayConfig::json(),
        _ if cli.no_color => DisplayConfig::no_color(),
        _ => DisplayConfig::default(),
    });

    display.dag_summary(&DagSummary {
        dag: final_execution.dag_name.clone(),
        status: final_execution.status,
        duration_secs,
        tasks_completed: final_execution.tasks_completed,
        tasks_failed: final_execution.tasks_failed,
        tasks_skipped: tasks_cancelled,
        tasks_total: final_execution.task_count,
    });
}

/// Handle orchestrator errors with appropriate display.
fn handle_error(display: &ProgressDisplay, error: OrchestratorError) {
    match error {
        OrchestratorError::ExecutionNotFound(id) => {
            display.error(&format!("Execution not found: {}", id));
        }
        OrchestratorError::Scheduler(e) => {
            display.error(&format!("Scheduler error: {}", e));
        }
        OrchestratorError::StorageConnection(msg) => {
            display.error(&format!("Storage connection error: {}", msg));
        }
        _ => {
            display.error(&format!("Error: {}", error));
        }
    }
}
