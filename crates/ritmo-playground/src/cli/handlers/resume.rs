//! Handler for the `resume` command.
//!
//! Resumes a failed or timed-out DAG execution and displays progress.

use crate::cli::views::status::StatusOutput;
use crate::cli::Cli;
use crate::context::OrchestratorHandle;
use crate::display::{DagSummary, DisplayConfig, ProgressDisplay};
use crate::render::{get_skin, OutputFormat as RenderFormat, Render};
use pergamini_orchestrator::{DagStatus, OrchestratorError};
use std::process;
use std::time::Duration;
use tokio::time::sleep;
use uuid::Uuid;

/// Execute the resume command.
///
/// # Arguments
/// * `ctx` - Application context with orchestrator
/// * `cli` - CLI arguments
/// * `run_id` - Execution ID to resume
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

    // Show current status before resuming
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

    // Show pre-resume status
    display.info(&format!(
        "Resuming execution {} (DAG: {}, status: {:?})",
        execution_id, execution.dag_name, execution.status
    ));

    let pre_status = StatusOutput::new(&execution, &task_states);
    pre_status.print(cli.output, &skin);

    // Start orchestrator and resume
    orchestrator.start();

    if let Err(e) = orchestrator.resume(execution_id).await {
        handle_error(&display, e);
        orchestrator.shutdown().await;
        process::exit(1);
    }

    display.info("Execution resumed, waiting for completion...");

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

    // Show final status with task details
    let final_task_states = match orchestrator.task_states(execution_id).await {
        Ok(states) => states,
        Err(e) => {
            handle_error(&display, e);
            process::exit(1);
        }
    };

    let final_status = StatusOutput::new(&execution, &final_task_states);
    final_status.print(cli.output, &skin);

    // Show summary line
    let duration_secs = execution.completed_at.map_or(0.0, |end| {
        execution.started_at.map_or(0.0, |start| {
            (end - start).num_milliseconds() as f64 / 1000.0
        })
    });

    let tasks_skipped = execution
        .task_count
        .saturating_sub(execution.tasks_completed)
        .saturating_sub(execution.tasks_failed);

    let mut display = ProgressDisplay::new(match cli.output {
        RenderFormat::Json => DisplayConfig::json(),
        _ if cli.no_color => DisplayConfig::no_color(),
        _ => DisplayConfig::default(),
    });

    display.dag_summary(&DagSummary {
        dag: execution.dag_name.clone(),
        status: execution.status,
        duration_secs,
        tasks_completed: execution.tasks_completed,
        tasks_failed: execution.tasks_failed,
        tasks_skipped,
        tasks_total: execution.task_count,
    });

    if execution.status == DagStatus::Failed {
        process::exit(1);
    }
}

/// Handle orchestrator errors with appropriate display.
fn handle_error(display: &ProgressDisplay, error: OrchestratorError) {
    match error {
        OrchestratorError::ExecutionNotFound(id) => {
            display.error(&format!("Execution not found: {}", id));
        }
        OrchestratorError::NotResumable {
            execution_id,
            reason,
        } => {
            display.error(&format!(
                "Cannot resume execution {}: {}",
                execution_id, reason
            ));
        }
        OrchestratorError::DagNotFound(name) => {
            display.error(&format!("DAG '{}' not found in registry", name));
            display
                .info("The DAG definition may have been removed since the execution was created");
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
