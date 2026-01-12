//! View models for the `status` command.
//!
//! Contains renderable structs that implement the `Render` trait.

use crate::render::{symbols, Render};
use chrono::{DateTime, Utc};
use pergamini_orchestrator::scheduler::DagStatus;
use pergamini_orchestrator::state::TaskStatus;
use serde::Serialize;
use tabled::{settings::Style, Table, Tabled};

/// Information about a task for display.
#[derive(Debug, Clone, Serialize, Tabled)]
pub struct TaskInfo {
    /// Status icon
    #[tabled(rename = "")]
    pub icon: String,
    /// Task name
    #[tabled(rename = "Task")]
    pub name: String,
    /// Task status
    #[tabled(rename = "Status")]
    pub status: String,
    /// Duration or timing info
    #[tabled(rename = "Duration")]
    pub duration: String,
    /// Attempt info (e.g., "1/3")
    #[tabled(rename = "Attempts")]
    pub attempts: String,
}

/// Detailed task info for JSON serialization (includes error).
#[derive(Debug, Clone, Serialize)]
pub struct TaskDetail {
    pub name: String,
    pub status: String,
    pub duration: Option<f64>,
    pub attempts: u32,
    pub max_attempts: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl TaskDetail {
    /// Create TaskDetail from a TaskState.
    pub fn from_task_state(state: &pergamini_orchestrator::state::TaskState) -> Self {
        let status_str = match state.status {
            TaskStatus::Pending => "Pending",
            TaskStatus::Scheduled => "Scheduled",
            TaskStatus::Running => "Running",
            TaskStatus::Completed => "Completed",
            TaskStatus::Failed => "Failed",
            TaskStatus::TimedOut => "TimedOut",
            TaskStatus::Skipped => "Skipped",
            TaskStatus::Cancelled => "Cancelled",
            TaskStatus::RetryPending => "RetryPending",
        };

        let duration = match (state.started_at, state.completed_at) {
            (Some(start), Some(end)) => Some((end - start).num_milliseconds() as f64 / 1000.0),
            (Some(start), None) => Some((Utc::now() - start).num_milliseconds() as f64 / 1000.0),
            _ => None,
        };

        Self {
            name: state.task_name.clone(),
            status: status_str.to_string(),
            duration,
            attempts: state.current_attempt,
            max_attempts: state.max_attempts,
            error: state.error.clone(),
        }
    }
}

/// Output for the status command.
#[derive(Debug, Serialize)]
pub struct StatusOutput {
    /// Execution ID
    pub execution_id: String,
    /// DAG name
    pub dag_name: String,
    /// DAG version
    pub dag_version: String,
    /// Overall execution status
    pub status: String,
    /// When execution started
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    /// When execution completed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    /// Total duration in seconds
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_secs: Option<f64>,
    /// Progress info
    pub progress: ProgressInfo,
    /// Task details (for JSON output)
    pub tasks: Vec<TaskDetail>,
}

/// Progress information.
#[derive(Debug, Serialize)]
pub struct ProgressInfo {
    pub completed: u32,
    pub failed: u32,
    pub total: u32,
}

fn dag_status_icon(status: &DagStatus) -> &'static str {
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

impl StatusOutput {
    /// Create StatusOutput from execution and task states.
    pub fn new(
        execution: &pergamini_orchestrator::scheduler::DagExecution,
        task_states: &[pergamini_orchestrator::state::TaskState],
    ) -> Self {
        let duration_secs = match (execution.started_at, execution.completed_at) {
            (Some(start), Some(end)) => Some((end - start).num_milliseconds() as f64 / 1000.0),
            (Some(start), None) => Some((Utc::now() - start).num_milliseconds() as f64 / 1000.0),
            _ => None,
        };

        let tasks: Vec<TaskDetail> = task_states
            .iter()
            .map(TaskDetail::from_task_state)
            .collect();

        Self {
            execution_id: execution.id.to_string(),
            dag_name: execution.dag_name.clone(),
            dag_version: execution.dag_version.clone(),
            status: format!("{:?}", execution.status),
            started_at: execution.started_at,
            completed_at: execution.completed_at,
            duration_secs,
            progress: ProgressInfo {
                completed: execution.tasks_completed as u32,
                failed: execution.tasks_failed as u32,
                total: execution.task_count as u32,
            },
            tasks,
        }
    }

    /// Get the DagStatus for icon rendering (parsed from status string).
    fn dag_status(&self) -> DagStatus {
        match self.status.as_str() {
            "Pending" => DagStatus::Pending,
            "Running" => DagStatus::Running,
            "Completed" => DagStatus::Completed,
            "Failed" => DagStatus::Failed,
            "TimedOut" => DagStatus::TimedOut,
            "RollingBack" => DagStatus::RollingBack,
            "RolledBack" => DagStatus::RolledBack,
            "Cancelling" => DagStatus::Cancelling,
            "Cancelled" => DagStatus::Cancelled,
            _ => DagStatus::Pending,
        }
    }
}

impl Render for StatusOutput {
    fn to_markdown(&self) -> String {
        let status_icon = dag_status_icon(&self.dag_status());

        let mut md = format!(
            "# Execution Status\n\n\
             **Execution:** `{}`\n\
             **DAG:** {} `v{}`\n\
             **Status:** {} {}\n",
            self.execution_id, self.dag_name, self.dag_version, status_icon, self.status,
        );

        if let Some(started) = self.started_at {
            md.push_str(&format!(
                "**Started:** {}\n",
                started.format("%Y-%m-%d %H:%M:%S UTC")
            ));
        }

        if let Some(completed) = self.completed_at {
            md.push_str(&format!(
                "**Completed:** {}\n",
                completed.format("%Y-%m-%d %H:%M:%S UTC")
            ));
        }

        if let Some(duration) = self.duration_secs {
            md.push_str(&format!("**Duration:** {:.1}s\n", duration));
        }

        md.push_str(&format!(
            "\n## Progress\n\n\
             Completed: **{}** / {} | Failed: **{}**\n\n",
            self.progress.completed, self.progress.total, self.progress.failed
        ));

        md.push_str("## Tasks\n\n");

        if self.tasks.is_empty() {
            md.push_str("*No tasks found.*\n");
        } else {
            for task in &self.tasks {
                let icon = match task.status.as_str() {
                    "Completed" => symbols::SUCCESS,
                    "Failed" | "TimedOut" => symbols::FAILED,
                    "Running" => symbols::RUNNING,
                    "Skipped" => symbols::SKIPPED,
                    "Cancelled" => symbols::CANCELLED,
                    "RetryPending" => symbols::WARNING,
                    _ => symbols::PENDING,
                };

                let duration_str = task
                    .duration
                    .map(|d| format!("{:.1}s", d))
                    .unwrap_or_else(|| "-".to_string());

                let error_info = task
                    .error
                    .as_ref()
                    .map(|e| format!("\n    *Error: {}*", e))
                    .unwrap_or_default();

                md.push_str(&format!(
                    "  {} **{}**: {} ({}) [{}/{}]{}\n",
                    icon,
                    task.name,
                    task.status,
                    duration_str,
                    task.attempts,
                    task.max_attempts,
                    error_info
                ));
            }
        }

        md
    }

    fn to_table(&self) -> String {
        let status_icon = dag_status_icon(&self.dag_status());

        let mut output = format!(
            "Execution: {}\n\
             DAG: {} (v{})\n\
             Status: {} {}\n",
            self.execution_id, self.dag_name, self.dag_version, status_icon, self.status,
        );

        if let Some(duration) = self.duration_secs {
            output.push_str(&format!("Duration: {:.1}s\n", duration));
        }

        output.push_str(&format!(
            "\nProgress: {}/{} completed, {} failed\n\n",
            self.progress.completed, self.progress.total, self.progress.failed
        ));

        if self.tasks.is_empty() {
            output.push_str("No tasks found.\n");
        } else {
            // Convert to TaskInfo for table display
            let task_infos: Vec<TaskInfo> = self
                .tasks
                .iter()
                .map(|t| {
                    let icon = match t.status.as_str() {
                        "Completed" => symbols::SUCCESS,
                        "Failed" | "TimedOut" => symbols::FAILED,
                        "Running" => symbols::RUNNING,
                        "Skipped" => symbols::SKIPPED,
                        "Cancelled" => symbols::CANCELLED,
                        "RetryPending" => symbols::WARNING,
                        _ => symbols::PENDING,
                    };
                    TaskInfo {
                        icon: icon.to_string(),
                        name: t.name.clone(),
                        status: t.status.clone(),
                        duration: t
                            .duration
                            .map(|d| format!("{:.1}s", d))
                            .unwrap_or_else(|| "-".to_string()),
                        attempts: format!("{}/{}", t.attempts, t.max_attempts),
                    }
                })
                .collect();

            let table = Table::new(&task_infos).with(Style::rounded()).to_string();
            output.push_str(&table);

            // Show errors separately if any
            let errors: Vec<_> = self
                .tasks
                .iter()
                .filter_map(|t| t.error.as_ref().map(|e| (t.name.as_str(), e.as_str())))
                .collect();

            if !errors.is_empty() {
                output.push_str("\n\nErrors:\n");
                for (name, error) in errors {
                    output.push_str(&format!("  {} - {}\n", name, error));
                }
            }
        }

        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_output() -> StatusOutput {
        StatusOutput {
            execution_id: "01234567-89ab-cdef-0123-456789abcdef".to_string(),
            dag_name: "test_dag".to_string(),
            dag_version: "1.0".to_string(),
            status: "Completed".to_string(),
            started_at: Some(Utc::now()),
            completed_at: Some(Utc::now()),
            duration_secs: Some(5.2),
            progress: ProgressInfo {
                completed: 3,
                failed: 0,
                total: 3,
            },
            tasks: vec![
                TaskDetail {
                    name: "task_1".to_string(),
                    status: "Completed".to_string(),
                    duration: Some(1.2),
                    attempts: 1,
                    max_attempts: 3,
                    error: None,
                },
                TaskDetail {
                    name: "task_2".to_string(),
                    status: "Completed".to_string(),
                    duration: Some(2.0),
                    attempts: 1,
                    max_attempts: 3,
                    error: None,
                },
            ],
        }
    }

    #[test]
    fn test_status_output_serialization() {
        let output = create_test_output();
        let json = serde_json::to_string(&output).unwrap();
        assert!(json.contains("test_dag"));
        assert!(json.contains("Completed"));
    }

    #[test]
    fn test_render_markdown() {
        let output = create_test_output();
        let md = output.to_markdown();
        assert!(md.contains("# Execution Status"));
        assert!(md.contains("test_dag"));
        assert!(md.contains("task_1"));
    }

    #[test]
    fn test_render_table() {
        let output = create_test_output();
        let table = output.to_table();
        assert!(table.contains("test_dag"));
        assert!(table.contains("Progress"));
    }
}
