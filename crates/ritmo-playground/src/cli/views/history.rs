//! View models for the `history` command.
//!
//! Contains renderable structs that implement the `Render` trait.

use crate::render::{symbols, Render};
use chrono::{DateTime, Utc};
use pergamini_orchestrator::{DagExecution, DagStatus};
use serde::Serialize;
use tabled::{settings::Style, Table, Tabled};

/// A single execution row for display.
#[derive(Debug, Serialize, Tabled)]
pub struct ExecutionRow {
    /// Status icon
    #[tabled(rename = "")]
    #[serde(skip)]
    pub icon: String,
    /// Execution ID
    #[tabled(rename = "ID")]
    pub id: String,
    /// DAG name
    #[tabled(rename = "DAG")]
    pub dag_name: String,
    /// Execution status
    #[tabled(rename = "Status")]
    pub status: String,
    /// Duration string
    #[tabled(rename = "Duration")]
    pub duration: String,
    /// Tasks progress (e.g., "3/5")
    #[tabled(rename = "Tasks")]
    pub tasks: String,
    /// When the execution started
    #[tabled(rename = "Started")]
    pub started: String,
}

/// Output for the history command.
#[derive(Debug, Serialize)]
pub struct HistoryOutput {
    /// List of executions
    pub executions: Vec<ExecutionRow>,
    /// Total count returned
    pub count: usize,
}

fn status_icon(status: &DagStatus) -> &'static str {
    match status {
        DagStatus::Pending => symbols::PENDING,
        DagStatus::Running => symbols::RUNNING,
        DagStatus::Completed => symbols::SUCCESS,
        DagStatus::Failed => symbols::FAILED,
        DagStatus::TimedOut => symbols::FAILED,
        DagStatus::RollingBack => symbols::RUNNING,
        DagStatus::RolledBack => symbols::SUCCESS,
        DagStatus::Cancelling => symbols::WARNING,
        DagStatus::Cancelled => symbols::CANCELLED,
    }
}

fn format_duration(
    started_at: Option<DateTime<Utc>>,
    completed_at: Option<DateTime<Utc>>,
) -> String {
    match (started_at, completed_at) {
        (Some(start), Some(end)) => {
            let secs = (end - start).num_milliseconds() as f64 / 1000.0;
            format!("{:.1}s", secs)
        }
        (Some(start), None) => {
            let secs = (Utc::now() - start).num_milliseconds() as f64 / 1000.0;
            format!("{:.1}s...", secs)
        }
        _ => "-".to_string(),
    }
}

fn format_started(started_at: Option<DateTime<Utc>>) -> String {
    match started_at {
        Some(dt) => dt.format("%Y-%m-%d %H:%M:%S").to_string(),
        None => "-".to_string(),
    }
}

impl HistoryOutput {
    /// Create HistoryOutput from a list of DagExecution.
    pub fn new(executions: &[DagExecution]) -> Self {
        let rows: Vec<ExecutionRow> = executions
            .iter()
            .map(|e| ExecutionRow {
                icon: status_icon(&e.status).to_string(),
                id: e.id.to_string(),
                dag_name: e.dag_name.clone(),
                status: format!("{:?}", e.status),
                duration: format_duration(e.started_at, e.completed_at),
                tasks: format!("{}/{}", e.tasks_completed, e.task_count),
                started: format_started(e.started_at),
            })
            .collect();

        let count = rows.len();
        Self {
            executions: rows,
            count,
        }
    }
}

impl Render for HistoryOutput {
    fn to_markdown(&self) -> String {
        if self.executions.is_empty() {
            return "**No executions found.**\n\n*Run a DAG with `playground run <dag>` to see history.*\n"
                .to_string();
        }

        let mut md = String::from("# Execution History\n\n");

        for row in &self.executions {
            md.push_str(&format!(
                "  {} `{}` **{}** — {} ({})\n",
                row.icon, row.id, row.dag_name, row.status, row.duration,
            ));
        }

        md.push_str(&format!("\n---\n*Showing {} execution(s)*\n", self.count));
        md
    }

    fn to_table(&self) -> String {
        if self.executions.is_empty() {
            return "No executions found.\n\nHint: Run a DAG with `playground run <dag>` to see history.".to_string();
        }

        let mut output = Table::new(&self.executions)
            .with(Style::rounded())
            .to_string();

        output.push_str(&format!("\n\nShowing {} execution(s)", self.count));
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::render::{plain_skin, OutputFormat};
    use serde_json::json;
    use uuid::Uuid;

    fn create_test_execution(status: DagStatus) -> DagExecution {
        DagExecution {
            id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            dag_version: "1.0".to_string(),
            status,
            task_count: 3,
            tasks_completed: if status == DagStatus::Completed { 3 } else { 1 },
            tasks_failed: if status == DagStatus::Failed { 1 } else { 0 },
            attempt: 1,
            max_attempts: 1,
            payload: json!({}),
            created_at: Utc::now(),
            started_at: Some(Utc::now()),
            completed_at: if status.is_terminal() {
                Some(Utc::now())
            } else {
                None
            },
        }
    }

    #[test]
    fn test_history_output_empty() {
        let output = HistoryOutput::new(&[]);
        assert_eq!(output.count, 0);

        let md = output.to_markdown();
        assert!(md.contains("No executions found"));

        let table = output.to_table();
        assert!(table.contains("No executions found"));
    }

    #[test]
    fn test_history_output_with_executions() {
        let executions = vec![
            create_test_execution(DagStatus::Completed),
            create_test_execution(DagStatus::Failed),
        ];
        let output = HistoryOutput::new(&executions);

        assert_eq!(output.count, 2);
        assert_eq!(output.executions[0].status, "Completed");
        assert_eq!(output.executions[1].status, "Failed");
    }

    #[test]
    fn test_render_json() {
        let executions = vec![create_test_execution(DagStatus::Completed)];
        let output = HistoryOutput::new(&executions);

        let skin = plain_skin();
        let json = output.render(OutputFormat::Json, &skin);
        assert!(json.contains("\"dag_name\": \"test_dag\""));
        assert!(json.contains("\"count\": 1"));
    }

    #[test]
    fn test_render_table() {
        let executions = vec![create_test_execution(DagStatus::Completed)];
        let output = HistoryOutput::new(&executions);

        let table = output.to_table();
        assert!(table.contains("test_dag"));
        assert!(table.contains("Completed"));
        assert!(table.contains("Showing 1 execution(s)"));
    }

    #[test]
    fn test_render_human() {
        let executions = vec![create_test_execution(DagStatus::Completed)];
        let output = HistoryOutput::new(&executions);

        let md = output.to_markdown();
        assert!(md.contains("# Execution History"));
        assert!(md.contains("test_dag"));
    }
}
