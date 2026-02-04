//! Configuration types for the Scheduler.
//!
//! This module provides configuration structs for controlling scheduler
//! behavior, including parallelism limits and DAG-level retry settings.

use std::time::Duration;

/// Configuration for the Scheduler.
///
/// Controls overall scheduler behavior including task parallelism,
/// DAG-level retry settings, and cancellation behavior.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::scheduler::SchedulerConfig;
/// use std::time::Duration;
///
/// let config = SchedulerConfig::default()
///     .with_max_parallelism(8)
///     .with_cancellation_grace_period(Duration::from_secs(10));
///
/// assert_eq!(config.max_parallelism, 8);
/// assert_eq!(config.cancellation_grace_period, Duration::from_secs(10));
/// ```
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    /// Maximum number of tasks to run in parallel.
    ///
    /// Defaults to 4. Set higher for I/O-bound tasks, lower for
    /// CPU-bound tasks or when external rate limits apply.
    pub max_parallelism: usize,

    /// DAG-level retry configuration.
    ///
    /// Controls whether and how failed DAGs are retried.
    pub dag_retry: DagRetryConfig,

    /// Grace period for cooperative cancellation.
    ///
    /// When cancelling a DAG, running tasks are first signaled to cancel
    /// cooperatively. If they don't complete within this grace period,
    /// they are forcefully terminated.
    ///
    /// Defaults to 5 seconds.
    pub cancellation_grace_period: Duration,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            max_parallelism: 4,
            dag_retry: DagRetryConfig::default(),
            cancellation_grace_period: Duration::from_secs(5),
        }
    }
}

impl SchedulerConfig {
    /// Create a new configuration with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the maximum parallelism.
    ///
    /// # Panics
    ///
    /// Panics if `max_parallelism` is 0.
    pub fn with_max_parallelism(mut self, max_parallelism: usize) -> Self {
        assert!(max_parallelism > 0, "max_parallelism must be at least 1");
        self.max_parallelism = max_parallelism;
        self
    }

    /// Set the DAG retry configuration.
    pub fn with_dag_retry(mut self, dag_retry: DagRetryConfig) -> Self {
        self.dag_retry = dag_retry;
        self
    }

    /// Set the cancellation grace period.
    ///
    /// This is the time to wait for cooperative cancellation before
    /// forcefully terminating running tasks.
    pub fn with_cancellation_grace_period(mut self, duration: Duration) -> Self {
        self.cancellation_grace_period = duration;
        self
    }
}

/// Configuration for DAG-level retries.
///
/// When a DAG fails (one or more tasks exhaust their retries), the scheduler
/// can optionally retry the entire DAG. This is controlled by this configuration.
///
/// # Requirements
///
/// DAG-level retry only works if:
/// - The DAG is marked as idempotent, OR
/// - The DAG has rollback tasks defined
///
/// # Example
///
/// ```ignore
/// use std::time::Duration;
/// use pergamini_orchestrator::scheduler::DagRetryConfig;
///
/// let config = DagRetryConfig::default()
///     .with_max_attempts(3)
///     .with_retry_delay(Duration::from_secs(10));
///
/// assert_eq!(config.max_attempts, 3);
/// ```
#[derive(Debug, Clone)]
pub struct DagRetryConfig {
    /// Maximum number of DAG-level retry attempts.
    ///
    /// - `1` means no retry (run once, fail on error)
    /// - `2` means one retry after failure
    /// - etc.
    ///
    /// Defaults to 1 (no retry).
    pub max_attempts: u32,

    /// Delay before retrying a failed DAG.
    ///
    /// This delay is applied after rollback (if any) completes and before
    /// the retry attempt begins.
    ///
    /// Defaults to 5 seconds.
    pub retry_delay: Duration,
}

impl Default for DagRetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            retry_delay: Duration::from_secs(5),
        }
    }
}

impl DagRetryConfig {
    /// Create a new configuration with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the maximum number of retry attempts.
    ///
    /// # Panics
    ///
    /// Panics if `max_attempts` is 0.
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        assert!(max_attempts > 0, "max_attempts must be at least 1");
        self.max_attempts = max_attempts;
        self
    }

    /// Set the delay before retrying.
    pub fn with_retry_delay(mut self, retry_delay: Duration) -> Self {
        self.retry_delay = retry_delay;
        self
    }

    /// Check if retries are enabled.
    ///
    /// Returns `true` if `max_attempts > 1`.
    pub fn retries_enabled(&self) -> bool {
        self.max_attempts > 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_scheduler_config_default() {
        let config = SchedulerConfig::default();
        assert_eq!(config.max_parallelism, 4);
        assert_eq!(config.dag_retry.max_attempts, 1);
        assert_eq!(config.cancellation_grace_period, Duration::from_secs(5));
    }

    #[test]
    fn test_scheduler_config_builder() {
        let config = SchedulerConfig::new()
            .with_max_parallelism(8)
            .with_dag_retry(DagRetryConfig::new().with_max_attempts(3))
            .with_cancellation_grace_period(Duration::from_secs(10));

        assert_eq!(config.max_parallelism, 8);
        assert_eq!(config.dag_retry.max_attempts, 3);
        assert_eq!(config.cancellation_grace_period, Duration::from_secs(10));
    }

    #[test]
    #[should_panic(expected = "max_parallelism must be at least 1")]
    fn test_scheduler_config_zero_parallelism_panics() {
        SchedulerConfig::new().with_max_parallelism(0);
    }

    #[test]
    fn test_dag_retry_config_default() {
        let config = DagRetryConfig::default();
        assert_eq!(config.max_attempts, 1);
        assert_eq!(config.retry_delay, Duration::from_secs(5));
        assert!(!config.retries_enabled());
    }

    #[test]
    fn test_dag_retry_config_builder() {
        let config = DagRetryConfig::new()
            .with_max_attempts(3)
            .with_retry_delay(Duration::from_secs(10));

        assert_eq!(config.max_attempts, 3);
        assert_eq!(config.retry_delay, Duration::from_secs(10));
        assert!(config.retries_enabled());
    }

    #[test]
    #[should_panic(expected = "max_attempts must be at least 1")]
    fn test_dag_retry_config_zero_attempts_panics() {
        DagRetryConfig::new().with_max_attempts(0);
    }
}
