//! Handler for the `status` command.
//!
//! Displays the status of a DAG execution.

use crate::cli::views::status::StatusOutput;
use crate::cli::Cli;
use crate::context::OrchestratorHandle;
use crate::render::{get_skin, Render};
use pergamini_orchestrator::{DagStatus, OrchestratorError};
use std::process;
use uuid::Uuid;

/// Execute the status command.
///
/// # Arguments
/// * `ctx` - Application context with orchestrator
/// * `cli` - CLI arguments
/// * `run_id` - Execution ID to check
pub async fn execute(orchestrator: &OrchestratorHandle, cli: &Cli, run_id: &str) {
    let skin = get_skin(cli.no_color);

    // Parse execution ID
    let execution_id = match Uuid::parse_str(run_id) {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Error: Invalid execution ID format: {}", run_id);
            eprintln!("Expected UUID format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx");
            process::exit(1);
        }
    };

    let orchestrator = &orchestrator;

    let execution = match orchestrator.status(execution_id).await {
        Ok(Some(exec)) => exec,
        Ok(None) => {
            eprintln!("Error: Execution not found: {}", execution_id);
            process::exit(1);
        }
        Err(e) => {
            handle_error(e);
            process::exit(1);
        }
    };

    let task_states = match orchestrator.task_states(execution_id).await {
        Ok(states) => states,
        Err(e) => {
            handle_error(e);
            process::exit(1);
        }
    };

    let output = StatusOutput::new(&execution, &task_states);
    output.print(cli.output, &skin);

    if execution.status == DagStatus::Failed {
        process::exit(1);
    }
}

/// Handle orchestrator errors with appropriate display.
fn handle_error(error: OrchestratorError) {
    match error {
        OrchestratorError::DagNotFound(name) => {
            eprintln!("Error: DAG '{}' not found in registry", name);
        }
        OrchestratorError::DagBuildError(msg) => {
            eprintln!("Error: Failed to build DAG: {}", msg);
        }
        OrchestratorError::Scheduler(e) => {
            eprintln!("Error: Scheduler error: {}", e);
        }
        OrchestratorError::StorageConnection(msg) => {
            eprintln!("Error: Storage connection error: {}", msg);
        }
        OrchestratorError::ExecutorCreation(msg) => {
            eprintln!("Error: Executor creation error: {}", msg);
        }
        _ => {
            eprintln!("Error: {}", error);
        }
    }
}
