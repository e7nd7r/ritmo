//! Handler for the `history` command.
//!
//! Shows recent DAG executions with optional filtering.

use std::process;

use pergamini_orchestrator::{DagStatus, OrchestratorError};

use crate::cli::views::history::HistoryOutput;
use crate::cli::Cli;
use crate::context::OrchestratorHandle;
use crate::render::{get_skin, Render};

/// Execute the history command.
///
/// # Arguments
/// * `ctx` - Application context with orchestrator
/// * `cli` - CLI arguments
/// * `limit` - Maximum number of entries to show
/// * `dag` - Optional DAG name filter
/// * `status` - Optional status filter (as string)
pub async fn execute(
    orchestrator: &OrchestratorHandle,
    cli: &Cli,
    limit: usize,
    dag: Option<&str>,
    status: Option<&str>,
) {
    let skin = get_skin(cli.no_color);

    // Parse status filter if provided
    let status_filter: Option<DagStatus> = match status {
        Some(s) => match s.parse::<DagStatus>() {
            Ok(status) => Some(status),
            Err(_) => {
                eprintln!("Error: Invalid status filter: '{}'", s);
                eprintln!(
                    "Valid statuses: pending, running, completed, failed, timed_out, \
                     rolling_back, rolled_back, cancelling, cancelled"
                );
                process::exit(1);
            }
        },
        None => None,
    };

    let orchestrator = &orchestrator;

    let executions = match orchestrator
        .list_executions(dag, status_filter, limit)
        .await
    {
        Ok(execs) => execs,
        Err(e) => {
            handle_error(e);
            process::exit(1);
        }
    };

    let output = HistoryOutput::new(&executions);
    output.print(cli.output, &skin);
}

/// Handle orchestrator errors with appropriate display.
fn handle_error(error: OrchestratorError) {
    eprintln!("Error: {}", error);
}
