// Allow unused code - this module will be used by upcoming command implementations
#![allow(dead_code)]

//! Progress display helpers for showing DAG execution status in the terminal.
//!
//! This module provides utilities for displaying task execution progress
//! with colored output, timestamps, and optional JSON formatting.
//!
//! For command output rendering (list, status, etc.), see the `render` module.
//!
//! # Example Output
//!
//! ```text
//! [00:00.0] ● task_a: Running...
//! [00:01.2] ✓ task_a: Completed (1.2s)
//! [00:01.2] ● task_b: Running...
//! [00:02.5] ✓ task_b: Completed (1.3s)
//!
//! DAG completed successfully in 2.5s
//! ```

use crate::render::symbols;
use colored::Colorize;
use indicatif::{ProgressBar, ProgressStyle};
use pergamini_orchestrator::scheduler::DagStatus;
use pergamini_orchestrator::state::TaskStatus;
use serde::Serialize;
use std::io::{self, Write};
use std::time::{Duration, Instant};

/// Get the symbol for a task status.
fn task_status_symbol(status: &TaskStatus) -> &'static str {
    match status {
        TaskStatus::Pending | TaskStatus::RetryPending => symbols::PENDING,
        TaskStatus::Scheduled | TaskStatus::Running => symbols::RUNNING,
        TaskStatus::Completed => symbols::SUCCESS,
        TaskStatus::Failed | TaskStatus::TimedOut => symbols::FAILED,
        TaskStatus::Skipped => symbols::SKIPPED,
        TaskStatus::Cancelled => symbols::CANCELLED,
    }
}

/// Get the colored symbol for a task status.
fn task_status_colored_symbol(status: &TaskStatus) -> String {
    match status {
        TaskStatus::Pending | TaskStatus::RetryPending => symbols::PENDING.dimmed().to_string(),
        TaskStatus::Scheduled | TaskStatus::Running => symbols::RUNNING.cyan().to_string(),
        TaskStatus::Completed => symbols::SUCCESS.green().to_string(),
        TaskStatus::Failed | TaskStatus::TimedOut => symbols::FAILED.red().to_string(),
        TaskStatus::Skipped => symbols::SKIPPED.yellow().to_string(),
        TaskStatus::Cancelled => symbols::CANCELLED.magenta().to_string(),
    }
}

/// Get the default message for a task status.
fn task_status_message(status: &TaskStatus) -> &'static str {
    match status {
        TaskStatus::Pending => "Pending",
        TaskStatus::RetryPending => "Retry pending",
        TaskStatus::Scheduled => "Scheduled",
        TaskStatus::Running => "Running...",
        TaskStatus::Completed => "Completed",
        TaskStatus::Failed => "Failed",
        TaskStatus::TimedOut => "Timed out",
        TaskStatus::Skipped => "Skipped",
        TaskStatus::Cancelled => "Cancelled",
    }
}

/// A task event for display purposes.
#[derive(Debug, Clone, Serialize)]
pub struct TaskEvent {
    /// Task name.
    pub task: String,
    /// Current status.
    pub status: TaskStatus,
    /// Optional message.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Duration since DAG start.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elapsed_secs: Option<f64>,
    /// Task execution duration (for completed tasks).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_secs: Option<f64>,
}

/// DAG execution summary.
#[derive(Debug, Clone, Serialize)]
pub struct DagSummary {
    /// DAG name.
    pub dag: String,
    /// Overall status.
    pub status: DagStatus,
    /// Total execution time in seconds.
    pub duration_secs: f64,
    /// Number of tasks completed.
    pub tasks_completed: usize,
    /// Number of tasks failed.
    pub tasks_failed: usize,
    /// Number of tasks skipped.
    pub tasks_skipped: usize,
    /// Total number of tasks.
    pub tasks_total: usize,
}

/// Output format for display.
#[derive(Debug, Clone, Copy, Default)]
pub enum OutputFormat {
    /// Human-readable text output.
    #[default]
    Text,
    /// JSON output.
    Json,
}

/// Configuration for the progress display.
#[derive(Debug, Clone)]
pub struct DisplayConfig {
    /// Output format.
    pub format: OutputFormat,
    /// Whether to use colors.
    pub colors: bool,
    /// Whether to show timestamps.
    pub timestamps: bool,
}

impl Default for DisplayConfig {
    fn default() -> Self {
        Self {
            format: OutputFormat::Text,
            colors: true,
            timestamps: true,
        }
    }
}

impl DisplayConfig {
    /// Create a new display config with JSON output.
    pub fn json() -> Self {
        Self {
            format: OutputFormat::Json,
            colors: false,
            timestamps: false,
        }
    }

    /// Create a new display config without colors.
    pub fn no_color() -> Self {
        Self {
            format: OutputFormat::Text,
            colors: false,
            timestamps: true,
        }
    }
}

/// Progress display for DAG execution.
pub struct ProgressDisplay {
    config: DisplayConfig,
    start_time: Instant,
    spinner: Option<ProgressBar>,
}

impl ProgressDisplay {
    /// Create a new progress display.
    pub fn new(config: DisplayConfig) -> Self {
        // Disable colors globally if requested
        if !config.colors {
            colored::control::set_override(false);
        }

        Self {
            config,
            start_time: Instant::now(),
            spinner: None,
        }
    }

    /// Format elapsed time as [MM:SS.s].
    fn format_elapsed(&self) -> String {
        let elapsed = self.start_time.elapsed();
        let total_secs = elapsed.as_secs_f64();
        let mins = (total_secs / 60.0).floor() as u64;
        let secs = total_secs % 60.0;
        format!("{:02}:{:04.1}", mins, secs)
    }

    /// Format a duration in human-readable form.
    fn format_duration(duration: Duration) -> String {
        let secs = duration.as_secs_f64();
        if secs < 1.0 {
            format!("{:.0}ms", secs * 1000.0)
        } else if secs < 60.0 {
            format!("{:.1}s", secs)
        } else {
            let mins = (secs / 60.0).floor() as u64;
            let remaining_secs = secs % 60.0;
            format!("{}m{:.1}s", mins, remaining_secs)
        }
    }

    /// Display a task event.
    pub fn task_event(&mut self, event: &TaskEvent) {
        // Clear any active spinner
        if let Some(spinner) = self.spinner.take() {
            spinner.finish_and_clear();
        }

        match self.config.format {
            OutputFormat::Json => {
                if let Ok(json) = serde_json::to_string(event) {
                    println!("{}", json);
                }
            }
            OutputFormat::Text => {
                let timestamp = if self.config.timestamps {
                    format!("[{}] ", self.format_elapsed())
                } else {
                    String::new()
                };

                let symbol = if self.config.colors {
                    task_status_colored_symbol(&event.status)
                } else {
                    task_status_symbol(&event.status).to_string()
                };

                let task_name = if self.config.colors {
                    event.task.bold().to_string()
                } else {
                    event.task.clone()
                };

                let message = event
                    .message
                    .as_deref()
                    .unwrap_or_else(|| task_status_message(&event.status));

                let duration_str = event
                    .duration_secs
                    .map(|d| format!(" ({})", Self::format_duration(Duration::from_secs_f64(d))))
                    .unwrap_or_default();

                println!(
                    "{}{} {}: {}{}",
                    timestamp, symbol, task_name, message, duration_str
                );
            }
        }
    }

    /// Start a spinner for a running task.
    pub fn start_spinner(&mut self, task_name: &str, message: &str) {
        if matches!(self.config.format, OutputFormat::Json) {
            return;
        }

        let spinner = ProgressBar::new_spinner();
        spinner.set_style(
            ProgressStyle::default_spinner()
                .template("{spinner:.cyan} {msg}")
                .expect("Invalid spinner template"),
        );
        spinner.set_message(format!("{}: {}", task_name, message));
        spinner.enable_steady_tick(Duration::from_millis(100));
        self.spinner = Some(spinner);
    }

    /// Stop the current spinner.
    pub fn stop_spinner(&mut self) {
        if let Some(spinner) = self.spinner.take() {
            spinner.finish_and_clear();
        }
    }

    /// Display the DAG execution summary.
    pub fn dag_summary(&mut self, summary: &DagSummary) {
        // Clear any active spinner
        self.stop_spinner();

        match self.config.format {
            OutputFormat::Json => {
                if let Ok(json) = serde_json::to_string(summary) {
                    println!("{}", json);
                }
            }
            OutputFormat::Text => {
                println!();

                let duration_str =
                    Self::format_duration(Duration::from_secs_f64(summary.duration_secs));

                let status_line = match summary.status {
                    DagStatus::Completed => {
                        let msg = format!(
                            "DAG '{}' completed successfully in {}",
                            summary.dag, duration_str
                        );
                        if self.config.colors {
                            msg.green().bold().to_string()
                        } else {
                            msg
                        }
                    }
                    DagStatus::Failed => {
                        let msg = format!("DAG '{}' failed after {}", summary.dag, duration_str);
                        if self.config.colors {
                            msg.red().bold().to_string()
                        } else {
                            msg
                        }
                    }
                    DagStatus::TimedOut => {
                        let msg = format!("DAG '{}' timed out after {}", summary.dag, duration_str);
                        if self.config.colors {
                            msg.red().bold().to_string()
                        } else {
                            msg
                        }
                    }
                    DagStatus::Cancelled => {
                        let msg =
                            format!("DAG '{}' was cancelled after {}", summary.dag, duration_str);
                        if self.config.colors {
                            msg.yellow().bold().to_string()
                        } else {
                            msg
                        }
                    }
                    DagStatus::RolledBack => {
                        let msg =
                            format!("DAG '{}' rolled back after {}", summary.dag, duration_str);
                        if self.config.colors {
                            msg.yellow().bold().to_string()
                        } else {
                            msg
                        }
                    }
                    // Non-terminal states (shouldn't normally reach summary display)
                    DagStatus::Pending => {
                        format!("DAG '{}' is pending", summary.dag)
                    }
                    DagStatus::Running => {
                        format!("DAG '{}' is running ({})", summary.dag, duration_str)
                    }
                    DagStatus::RollingBack => {
                        format!("DAG '{}' is rolling back ({})", summary.dag, duration_str)
                    }
                    DagStatus::Cancelling => {
                        format!(
                            "DAG '{}' is being cancelled ({})",
                            summary.dag, duration_str
                        )
                    }
                };

                println!("{}", status_line);

                // Show task breakdown
                let task_info = format!(
                    "Tasks: {} completed, {} failed, {} skipped ({} total)",
                    summary.tasks_completed,
                    summary.tasks_failed,
                    summary.tasks_skipped,
                    summary.tasks_total
                );

                if self.config.colors {
                    println!("{}", task_info.dimmed());
                } else {
                    println!("{}", task_info);
                }
            }
        }
    }

    /// Print an info message.
    pub fn info(&self, message: &str) {
        match self.config.format {
            OutputFormat::Json => {
                let event = serde_json::json!({
                    "type": "info",
                    "message": message
                });
                println!("{}", event);
            }
            OutputFormat::Text => {
                if self.config.colors {
                    println!("{} {}", symbols::INFO.blue(), message);
                } else {
                    println!("i {}", message);
                }
            }
        }
    }

    /// Print a warning message.
    pub fn warn(&self, message: &str) {
        match self.config.format {
            OutputFormat::Json => {
                let event = serde_json::json!({
                    "type": "warning",
                    "message": message
                });
                println!("{}", event);
            }
            OutputFormat::Text => {
                if self.config.colors {
                    println!("{} {}", symbols::WARNING.yellow(), message.yellow());
                } else {
                    println!("! {}", message);
                }
            }
        }
    }

    /// Print an error message.
    pub fn error(&self, message: &str) {
        match self.config.format {
            OutputFormat::Json => {
                let event = serde_json::json!({
                    "type": "error",
                    "message": message
                });
                eprintln!("{}", event);
            }
            OutputFormat::Text => {
                if self.config.colors {
                    eprintln!("{} {}", symbols::FAILED.red(), message.red());
                } else {
                    eprintln!("x {}", message);
                }
            }
        }
    }

    /// Flush stdout.
    pub fn flush(&self) {
        let _ = io::stdout().flush();
    }
}

impl Drop for ProgressDisplay {
    fn drop(&mut self) {
        self.stop_spinner();
        // Reset color override when display is dropped
        colored::control::unset_override();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_task_status_symbols() {
        assert_eq!(task_status_symbol(&TaskStatus::Pending), symbols::PENDING);
        assert_eq!(task_status_symbol(&TaskStatus::Running), symbols::RUNNING);
        assert_eq!(task_status_symbol(&TaskStatus::Completed), symbols::SUCCESS);
        assert_eq!(task_status_symbol(&TaskStatus::Failed), symbols::FAILED);
        assert_eq!(task_status_symbol(&TaskStatus::Skipped), symbols::SKIPPED);
        assert_eq!(
            task_status_symbol(&TaskStatus::Cancelled),
            symbols::CANCELLED
        );
    }

    #[test]
    fn test_format_duration() {
        assert_eq!(
            ProgressDisplay::format_duration(Duration::from_millis(500)),
            "500ms"
        );
        assert_eq!(
            ProgressDisplay::format_duration(Duration::from_secs_f64(1.5)),
            "1.5s"
        );
        assert_eq!(
            ProgressDisplay::format_duration(Duration::from_secs(90)),
            "1m30.0s"
        );
    }

    #[test]
    fn test_display_config_defaults() {
        let config = DisplayConfig::default();
        assert!(matches!(config.format, OutputFormat::Text));
        assert!(config.colors);
        assert!(config.timestamps);
    }

    #[test]
    fn test_display_config_json() {
        let config = DisplayConfig::json();
        assert!(matches!(config.format, OutputFormat::Json));
        assert!(!config.colors);
    }

    #[test]
    fn test_display_config_no_color() {
        let config = DisplayConfig::no_color();
        assert!(matches!(config.format, OutputFormat::Text));
        assert!(!config.colors);
    }

    #[test]
    fn test_task_event_serialization() {
        let event = TaskEvent {
            task: "my_task".to_string(),
            status: TaskStatus::Completed,
            message: Some("Done!".to_string()),
            elapsed_secs: Some(1.5),
            duration_secs: Some(0.8),
        };

        let json = serde_json::to_string(&event).unwrap();
        assert!(json.contains("\"task\":\"my_task\""));
        // TaskStatus serializes as snake_case
        assert!(json.contains("\"status\":\"completed\""));
        assert!(json.contains("\"message\":\"Done!\""));
    }

    #[test]
    fn test_dag_summary_serialization() {
        let summary = DagSummary {
            dag: "test_dag".to_string(),
            status: DagStatus::Completed,
            duration_secs: 5.5,
            tasks_completed: 3,
            tasks_failed: 0,
            tasks_skipped: 1,
            tasks_total: 4,
        };

        let json = serde_json::to_string(&summary).unwrap();
        assert!(json.contains("\"dag\":\"test_dag\""));
        // DagStatus serializes as snake_case
        assert!(json.contains("\"status\":\"completed\""));
        assert!(json.contains("\"tasks_total\":4"));
    }
}
