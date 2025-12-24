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
use serde::Serialize;
use std::io::{self, Write};
use std::time::{Duration, Instant};

/// Task execution status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    /// Task is pending execution.
    Pending,
    /// Task is currently running.
    Running,
    /// Task completed successfully.
    Completed,
    /// Task failed.
    Failed,
    /// Task was skipped.
    Skipped,
    /// Task was cancelled.
    Cancelled,
}

impl TaskStatus {
    /// Get the symbol for this status.
    pub fn symbol(&self) -> &'static str {
        match self {
            TaskStatus::Pending => symbols::PENDING,
            TaskStatus::Running => symbols::RUNNING,
            TaskStatus::Completed => symbols::SUCCESS,
            TaskStatus::Failed => symbols::FAILED,
            TaskStatus::Skipped => symbols::SKIPPED,
            TaskStatus::Cancelled => symbols::CANCELLED,
        }
    }

    /// Get the colored symbol for this status.
    pub fn colored_symbol(&self) -> String {
        match self {
            TaskStatus::Pending => symbols::PENDING.dimmed().to_string(),
            TaskStatus::Running => symbols::RUNNING.cyan().to_string(),
            TaskStatus::Completed => symbols::SUCCESS.green().to_string(),
            TaskStatus::Failed => symbols::FAILED.red().to_string(),
            TaskStatus::Skipped => symbols::SKIPPED.yellow().to_string(),
            TaskStatus::Cancelled => symbols::CANCELLED.magenta().to_string(),
        }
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

/// DAG execution status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagStatus {
    /// DAG completed successfully.
    Completed,
    /// DAG failed.
    Failed,
    /// DAG was cancelled.
    Cancelled,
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
                    event.status.colored_symbol()
                } else {
                    event.status.symbol().to_string()
                };

                let task_name = if self.config.colors {
                    event.task.bold().to_string()
                } else {
                    event.task.clone()
                };

                let message = event.message.as_deref().unwrap_or(match event.status {
                    TaskStatus::Pending => "Pending",
                    TaskStatus::Running => "Running...",
                    TaskStatus::Completed => "Completed",
                    TaskStatus::Failed => "Failed",
                    TaskStatus::Skipped => "Skipped",
                    TaskStatus::Cancelled => "Cancelled",
                });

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

                let status_line = match summary.status {
                    DagStatus::Completed => {
                        let msg = format!(
                            "DAG '{}' completed successfully in {}",
                            summary.dag,
                            Self::format_duration(Duration::from_secs_f64(summary.duration_secs))
                        );
                        if self.config.colors {
                            msg.green().bold().to_string()
                        } else {
                            msg
                        }
                    }
                    DagStatus::Failed => {
                        let msg = format!(
                            "DAG '{}' failed after {}",
                            summary.dag,
                            Self::format_duration(Duration::from_secs_f64(summary.duration_secs))
                        );
                        if self.config.colors {
                            msg.red().bold().to_string()
                        } else {
                            msg
                        }
                    }
                    DagStatus::Cancelled => {
                        let msg = format!(
                            "DAG '{}' was cancelled after {}",
                            summary.dag,
                            Self::format_duration(Duration::from_secs_f64(summary.duration_secs))
                        );
                        if self.config.colors {
                            msg.yellow().bold().to_string()
                        } else {
                            msg
                        }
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
        assert_eq!(TaskStatus::Pending.symbol(), symbols::PENDING);
        assert_eq!(TaskStatus::Running.symbol(), symbols::RUNNING);
        assert_eq!(TaskStatus::Completed.symbol(), symbols::SUCCESS);
        assert_eq!(TaskStatus::Failed.symbol(), symbols::FAILED);
        assert_eq!(TaskStatus::Skipped.symbol(), symbols::SKIPPED);
        assert_eq!(TaskStatus::Cancelled.symbol(), symbols::CANCELLED);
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
        assert!(json.contains("\"status\":\"completed\""));
        assert!(json.contains("\"tasks_total\":4"));
    }
}
