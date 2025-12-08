//! Core types for the orchestrator.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::TaskError;

/// Result type for task functions.
///
/// Tasks return a JSON value on success, which is merged with the task's
/// initial payload on completion.
pub type TaskResult = Result<serde_json::Value, TaskError>;

/// Unique identifier for a DAG execution.
///
/// Each DAG execution gets a unique ID that is used to track state
/// and correlate events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DagId(pub u64);

impl std::fmt::Display for DagId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "dag-{}", self.0)
    }
}

/// Unique identifier for a task within a DAG.
///
/// Task IDs are unique within a single DAG execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TaskId(pub u64);

impl std::fmt::Display for TaskId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "task-{}", self.0)
    }
}

/// Retry strategy for tasks.
///
/// Different strategies provide different trade-offs between speed and
/// resilience to transient failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryStrategy {
    /// No retries - fail immediately on first error.
    None,

    /// Quick retries with short delays.
    /// - 3 attempts
    /// - 100ms initial delay
    /// - 1s max delay
    Quick,

    /// Patient retries with longer delays.
    /// - 5 attempts
    /// - 1s initial delay
    /// - 60s max delay
    Patient,

    /// Default retry strategy.
    /// - 3 attempts
    /// - 1s initial delay
    /// - 30s max delay
    #[default]
    Default,
}

impl RetryStrategy {
    /// Convert the strategy to a concrete `RetryConfig`.
    pub fn to_config(self) -> RetryConfig {
        match self {
            RetryStrategy::None => RetryConfig {
                max_attempts: 1,
                initial_delay: Duration::ZERO,
                max_delay: Duration::ZERO,
                backoff_multiplier: 1.0,
            },
            RetryStrategy::Quick => RetryConfig {
                max_attempts: 3,
                initial_delay: Duration::from_millis(100),
                max_delay: Duration::from_secs(1),
                backoff_multiplier: 2.0,
            },
            RetryStrategy::Patient => RetryConfig {
                max_attempts: 5,
                initial_delay: Duration::from_secs(1),
                max_delay: Duration::from_secs(60),
                backoff_multiplier: 2.0,
            },
            RetryStrategy::Default => RetryConfig::default(),
        }
    }
}

/// Configuration for task retry behavior.
///
/// Uses exponential backoff with configurable parameters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryConfig {
    /// Maximum number of attempts (1 = no retry).
    pub max_attempts: u32,

    /// Initial delay before first retry.
    pub initial_delay: Duration,

    /// Maximum delay between retries.
    pub max_delay: Duration,

    /// Multiplier for exponential backoff.
    pub backoff_multiplier: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            backoff_multiplier: 2.0,
        }
    }
}

impl RetryConfig {
    /// Create a new retry config with the specified max attempts.
    pub fn with_max_attempts(max_attempts: u32) -> Self {
        Self {
            max_attempts,
            ..Default::default()
        }
    }

    /// Calculate the delay for a given attempt number (1-indexed).
    ///
    /// Returns `None` if no more retries should be attempted.
    pub fn delay_for(&self, attempt: u32) -> Option<Duration> {
        if attempt >= self.max_attempts {
            return None;
        }

        if attempt == 0 {
            return Some(Duration::ZERO);
        }

        let delay_secs =
            self.initial_delay.as_secs_f64() * self.backoff_multiplier.powi((attempt - 1) as i32);
        let delay = Duration::from_secs_f64(delay_secs);

        Some(delay.min(self.max_delay))
    }

    /// Check if a retry should be attempted for the given attempt number.
    pub fn should_retry(&self, attempt: u32) -> bool {
        attempt < self.max_attempts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dag_id_display() {
        let id = DagId(42);
        assert_eq!(format!("{}", id), "dag-42");
    }

    #[test]
    fn test_task_id_display() {
        let id = TaskId(123);
        assert_eq!(format!("{}", id), "task-123");
    }

    #[test]
    fn test_retry_strategy_to_config() {
        let none = RetryStrategy::None.to_config();
        assert_eq!(none.max_attempts, 1);

        let quick = RetryStrategy::Quick.to_config();
        assert_eq!(quick.max_attempts, 3);
        assert_eq!(quick.initial_delay, Duration::from_millis(100));

        let patient = RetryStrategy::Patient.to_config();
        assert_eq!(patient.max_attempts, 5);
        assert_eq!(patient.initial_delay, Duration::from_secs(1));

        let default = RetryStrategy::Default.to_config();
        assert_eq!(default.max_attempts, 3);
    }

    #[test]
    fn test_retry_config_delay_for() {
        let config = RetryConfig {
            max_attempts: 3,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(10),
            backoff_multiplier: 2.0,
        };

        // First attempt has no delay
        assert_eq!(config.delay_for(0), Some(Duration::ZERO));

        // Second attempt: 1s
        assert_eq!(config.delay_for(1), Some(Duration::from_secs(1)));

        // Third attempt: 2s
        assert_eq!(config.delay_for(2), Some(Duration::from_secs(2)));

        // No more retries after max_attempts
        assert_eq!(config.delay_for(3), None);
    }

    #[test]
    fn test_retry_config_max_delay_cap() {
        let config = RetryConfig {
            max_attempts: 10,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(5),
            backoff_multiplier: 10.0,
        };

        // Should be capped at max_delay
        assert_eq!(config.delay_for(3), Some(Duration::from_secs(5)));
    }

    #[test]
    fn test_retry_config_should_retry() {
        let config = RetryConfig::with_max_attempts(3);

        assert!(config.should_retry(0));
        assert!(config.should_retry(1));
        assert!(config.should_retry(2));
        assert!(!config.should_retry(3));
    }
}
