//! Handler for the `status` command.
//!
//! Displays the status of a DAG execution.

use crate::cli::views::status::StatusOutput;
use crate::cli::ExecutionModeArgs;
use crate::render::{get_skin, OutputFormat as RenderFormat, Render};
use crate::runner::{Runner, RunnerConfig, RunnerError};
use std::process;
use uuid::Uuid;

/// Execute the status command.
///
/// # Arguments
/// * `run_id` - Execution ID to check
/// * `mode` - Execution mode (local or server)
/// * `format` - Output format (human, table, json)
/// * `no_color` - Whether to disable colored output
/// * `db` - Optional database URL (uses in-memory if not provided)
pub async fn execute(
    run_id: String,
    mode: ExecutionModeArgs,
    format: RenderFormat,
    no_color: bool,
    db: Option<String>,
) {
    let skin = get_skin(no_color);

    // Only local mode is supported for now
    if mode.mode != crate::cli::ExecutionMode::Local {
        eprintln!("Error: Server mode not yet implemented. Use --mode local");
        process::exit(1);
    }

    // Parse execution ID
    let execution_id = match Uuid::parse_str(&run_id) {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Error: Invalid execution ID format: {}", run_id);
            eprintln!("Expected UUID format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx");
            process::exit(1);
        }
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
            eprintln!("Error: Failed to create runner: {}", e);
            process::exit(1);
        }
    };

    // Get execution status
    let execution = match runner.get_status(&execution_id).await {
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

    // Get task states
    let task_states = match runner.get_task_states(&execution_id).await {
        Ok(states) => states,
        Err(e) => {
            handle_error(e);
            process::exit(1);
        }
    };

    // Build output
    let output = StatusOutput::new(&execution, &task_states);

    // Render output
    output.print(format, &skin);

    // Exit with error code if execution failed
    if execution.status == pergamini_orchestrator::scheduler::DagStatus::Failed {
        process::exit(1);
    }
}

/// Handle runner errors with appropriate display.
fn handle_error(error: RunnerError) {
    match error {
        RunnerError::DagNotFound(name) => {
            eprintln!("Error: DAG '{}' not found in registry", name);
        }
        RunnerError::DagBuildError(msg) => {
            eprintln!("Error: Failed to build DAG: {}", msg);
        }
        RunnerError::SchedulerError(e) => {
            eprintln!("Error: Scheduler error: {}", e);
        }
        RunnerError::ExecutorError(msg) => {
            eprintln!("Error: Executor error: {}", msg);
        }
        RunnerError::StorageError(msg) => {
            eprintln!("Error: Storage error: {}", msg);
        }
    }
}
