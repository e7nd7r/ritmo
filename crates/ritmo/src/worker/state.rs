//! Worker state machine types.
//!
//! Defines the states and configuration for the Worker state machine.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::events::AckError;

/// Worker execution mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerMode {
    /// Process single task then exit (K8s Jobs).
    OneShot,
    /// Process tasks until shutdown (long-running).
    #[default]
    Continuous,
}

/// Configuration for Worker behavior.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Execution mode.
    pub mode: WorkerMode,
    /// Timeout waiting for ack from Scheduler.
    pub ack_timeout: Duration,
    /// Max ack send retry attempts.
    pub ack_max_retries: u32,
    /// Base delay for exponential backoff.
    pub ack_base_delay: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            mode: WorkerMode::Continuous,
            ack_timeout: Duration::from_secs(30),
            ack_max_retries: 3,
            ack_base_delay: Duration::from_millis(100),
        }
    }
}

impl WorkerConfig {
    /// Create a new WorkerConfig with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the worker mode.
    pub fn with_mode(mut self, mode: WorkerMode) -> Self {
        self.mode = mode;
        self
    }

    /// Set the ack timeout.
    pub fn with_ack_timeout(mut self, timeout: Duration) -> Self {
        self.ack_timeout = timeout;
        self
    }

    /// Set the max ack retries.
    pub fn with_ack_max_retries(mut self, max_retries: u32) -> Self {
        self.ack_max_retries = max_retries;
        self
    }

    /// Set the ack base delay for backoff.
    pub fn with_ack_base_delay(mut self, base_delay: Duration) -> Self {
        self.ack_base_delay = base_delay;
        self
    }

    /// Calculate backoff duration for a given retry count.
    pub fn calculate_backoff(&self, send_retry_count: u32) -> Duration {
        let base = self.ack_base_delay.as_millis() as u64;
        let delay = base * 2u64.pow(send_retry_count);
        Duration::from_millis(delay.min(30_000)) // Cap at 30s
    }
}

/// Context for task execution within the Worker state machine.
#[derive(Debug, Clone)]
pub struct WorkerTaskContext {
    /// Execution ID.
    pub execution_id: Uuid,
    /// DAG name.
    pub dag_name: String,
    /// Task ID.
    pub task_id: Uuid,
    /// Task name.
    pub task_name: String,
    /// Attempt ID for this specific attempt.
    pub attempt_id: Uuid,
    /// Current attempt number.
    pub attempt: u32,
    /// Maximum attempts allowed.
    pub max_attempts: u32,
    /// Task timeout in seconds.
    pub timeout_secs: u64,
    /// Task payload.
    pub payload: Value,
    /// Current request ID (for ack correlation).
    pub current_request_id: Uuid,
}

/// Worker execution states.
#[derive(Debug)]
pub enum WorkerState {
    /// Waiting for TaskAssignment event.
    Idle,

    /// Resolving task from registry.
    Resolving {
        /// The task assignment being processed.
        context: WorkerTaskContext,
    },

    /// Sending TaskStarted event.
    SendingStarted {
        /// The task context.
        context: WorkerTaskContext,
        /// Number of times we've retried sending this event.
        send_retry_count: u32,
    },

    /// Waiting for ack of TaskStarted.
    AwaitingStartedAck {
        /// The task context.
        context: WorkerTaskContext,
        /// Number of times we've retried sending this event.
        send_retry_count: u32,
    },

    /// Executing task code.
    Executing {
        /// The task context.
        context: WorkerTaskContext,
    },

    /// Sending TaskCompleted event.
    SendingCompleted {
        /// The task context.
        context: WorkerTaskContext,
        /// The task result.
        result: Value,
        /// Number of times we've retried sending this event.
        send_retry_count: u32,
    },

    /// Sending TaskFailed event.
    SendingFailed {
        /// The task context.
        context: WorkerTaskContext,
        /// The error message.
        error: String,
        /// Number of times we've retried sending this event.
        send_retry_count: u32,
    },

    /// Sending TaskTimedOut event.
    SendingTimedOut {
        /// The task context.
        context: WorkerTaskContext,
        /// The timeout duration in seconds.
        timeout_secs: u64,
        /// Number of times we've retried sending this event.
        send_retry_count: u32,
    },

    /// Waiting for ack of result event (TaskCompleted, TaskFailed, or TaskTimedOut).
    AwaitingResultAck {
        /// The task context.
        context: WorkerTaskContext,
        /// Number of times we've retried sending this event.
        send_retry_count: u32,
    },

    /// Task processing complete.
    Done,

    /// Worker terminated (OneShot mode).
    Terminated,

    /// Unrecoverable error.
    Error {
        /// The error that occurred.
        error: WorkerStateError,
    },
}

/// Errors that can occur during Worker state machine execution.
#[derive(Debug, Clone)]
pub enum WorkerStateError {
    /// Task not found in registry.
    TaskNotFound { dag_name: String, task_name: String },
    /// Transport error.
    TransportError(String),
    /// Ack failed after all retries.
    AckFailed(AckError),
    /// Ack timed out after all retries.
    AckTimeout,
    /// Task execution failed.
    TaskExecutionFailed(String),
}

impl std::fmt::Display for WorkerStateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WorkerStateError::TaskNotFound {
                dag_name,
                task_name,
            } => write!(f, "Task not found: {}.{}", dag_name, task_name),
            WorkerStateError::TransportError(msg) => write!(f, "Transport error: {}", msg),
            WorkerStateError::AckFailed(err) => write!(f, "Ack failed: {}", err),
            WorkerStateError::AckTimeout => write!(f, "Ack timed out after all retries"),
            WorkerStateError::TaskExecutionFailed(msg) => {
                write!(f, "Task execution failed: {}", msg)
            }
        }
    }
}

impl std::error::Error for WorkerStateError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_worker_mode_default() {
        let mode = WorkerMode::default();
        assert_eq!(mode, WorkerMode::Continuous);
    }

    #[test]
    fn test_worker_config_default() {
        let config = WorkerConfig::default();
        assert_eq!(config.mode, WorkerMode::Continuous);
        assert_eq!(config.ack_timeout, Duration::from_secs(30));
        assert_eq!(config.ack_max_retries, 3);
        assert_eq!(config.ack_base_delay, Duration::from_millis(100));
    }

    #[test]
    fn test_worker_config_builder() {
        let config = WorkerConfig::new()
            .with_mode(WorkerMode::OneShot)
            .with_ack_timeout(Duration::from_secs(10))
            .with_ack_max_retries(5)
            .with_ack_base_delay(Duration::from_millis(200));

        assert_eq!(config.mode, WorkerMode::OneShot);
        assert_eq!(config.ack_timeout, Duration::from_secs(10));
        assert_eq!(config.ack_max_retries, 5);
        assert_eq!(config.ack_base_delay, Duration::from_millis(200));
    }

    #[test]
    fn test_calculate_backoff() {
        let config = WorkerConfig::new().with_ack_base_delay(Duration::from_millis(100));

        // Exponential backoff: 100ms, 200ms, 400ms, 800ms, ...
        assert_eq!(config.calculate_backoff(0), Duration::from_millis(100));
        assert_eq!(config.calculate_backoff(1), Duration::from_millis(200));
        assert_eq!(config.calculate_backoff(2), Duration::from_millis(400));
        assert_eq!(config.calculate_backoff(3), Duration::from_millis(800));
    }

    #[test]
    fn test_calculate_backoff_caps_at_30s() {
        let config = WorkerConfig::new().with_ack_base_delay(Duration::from_secs(10));

        // 10s * 2^2 = 40s, should be capped at 30s
        assert_eq!(config.calculate_backoff(2), Duration::from_secs(30));
    }

    #[test]
    fn test_worker_mode_serialization() {
        let oneshot = WorkerMode::OneShot;
        let json = serde_json::to_string(&oneshot).unwrap();
        assert_eq!(json, "\"one_shot\"");

        let continuous = WorkerMode::Continuous;
        let json = serde_json::to_string(&continuous).unwrap();
        assert_eq!(json, "\"continuous\"");
    }

    #[test]
    fn test_worker_state_error_display() {
        let err = WorkerStateError::TaskNotFound {
            dag_name: "my_dag".to_string(),
            task_name: "my_task".to_string(),
        };
        assert_eq!(format!("{}", err), "Task not found: my_dag.my_task");

        let err = WorkerStateError::AckTimeout;
        assert_eq!(format!("{}", err), "Ack timed out after all retries");
    }
}
