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

    /// Execution buffer configuration.
    ///
    /// Controls how the scheduler claims, owns, and processes DAG executions
    /// in the event-driven model.
    pub buffer: BufferConfig,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            max_parallelism: 4,
            dag_retry: DagRetryConfig::default(),
            cancellation_grace_period: Duration::from_secs(5),
            buffer: BufferConfig::default(),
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

    /// Set the execution buffer configuration.
    pub fn with_buffer(mut self, buffer: BufferConfig) -> Self {
        self.buffer = buffer;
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

/// Configuration for the execution buffer.
///
/// Controls how the scheduler claims, owns, and processes DAG executions.
/// These settings affect both single-process and multi-process deployments.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::scheduler::BufferConfig;
/// use std::time::Duration;
///
/// let config = BufferConfig::default()
///     .with_max_size(1000)
///     .with_lease_ttl(Duration::from_secs(60));
/// ```
#[derive(Debug, Clone)]
pub struct BufferConfig {
    /// Maximum number of executions to own concurrently.
    ///
    /// The scheduler will not claim more executions from the database
    /// once this limit is reached. Higher values increase throughput
    /// but use more memory.
    ///
    /// Defaults to 500.
    pub max_size: usize,

    /// How often the claimer checks for new work in the database.
    ///
    /// Lower values reduce latency for new submissions but increase
    /// database query frequency.
    ///
    /// Defaults to 5 seconds.
    pub claim_interval: Duration,

    /// Lease duration for owned executions.
    ///
    /// If a process crashes, its owned executions become reclaimable
    /// after this duration. Must be greater than `heartbeat_interval`.
    ///
    /// Defaults to 30 seconds.
    pub lease_ttl: Duration,

    /// How often to renew leases for owned executions.
    ///
    /// Must be less than `lease_ttl` to prevent premature reclaiming.
    ///
    /// Defaults to 10 seconds.
    pub heartbeat_interval: Duration,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self {
            max_size: 500,
            claim_interval: Duration::from_secs(5),
            lease_ttl: Duration::from_secs(30),
            heartbeat_interval: Duration::from_secs(10),
        }
    }
}

impl BufferConfig {
    /// Create a new configuration with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the maximum buffer size.
    ///
    /// # Panics
    ///
    /// Panics if `max_size` is 0.
    pub fn with_max_size(mut self, max_size: usize) -> Self {
        assert!(max_size > 0, "max_size must be at least 1");
        self.max_size = max_size;
        self
    }

    /// Set the claim interval.
    pub fn with_claim_interval(mut self, interval: Duration) -> Self {
        self.claim_interval = interval;
        self
    }

    /// Set the lease TTL.
    pub fn with_lease_ttl(mut self, ttl: Duration) -> Self {
        self.lease_ttl = ttl;
        self
    }

    /// Set the heartbeat interval.
    pub fn with_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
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

    #[test]
    fn test_buffer_config_default() {
        let config = BufferConfig::default();
        assert_eq!(config.max_size, 500);
        assert_eq!(config.claim_interval, Duration::from_secs(5));
        assert_eq!(config.lease_ttl, Duration::from_secs(30));
        assert_eq!(config.heartbeat_interval, Duration::from_secs(10));
    }

    #[test]
    fn test_buffer_config_builder() {
        let config = BufferConfig::new()
            .with_max_size(1000)
            .with_claim_interval(Duration::from_secs(2))
            .with_lease_ttl(Duration::from_secs(60))
            .with_heartbeat_interval(Duration::from_secs(20));

        assert_eq!(config.max_size, 1000);
        assert_eq!(config.claim_interval, Duration::from_secs(2));
        assert_eq!(config.lease_ttl, Duration::from_secs(60));
        assert_eq!(config.heartbeat_interval, Duration::from_secs(20));
    }

    #[test]
    #[should_panic(expected = "max_size must be at least 1")]
    fn test_buffer_config_zero_size_panics() {
        BufferConfig::new().with_max_size(0);
    }

    #[test]
    fn test_scheduler_config_with_buffer() {
        let config = SchedulerConfig::new().with_buffer(BufferConfig::new().with_max_size(100));

        assert_eq!(config.buffer.max_size, 100);
    }
}
