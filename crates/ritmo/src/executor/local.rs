//! LocalExecutor implementation.
//!
//! The LocalExecutor runs tasks as tokio tasks in the current process.
//! This is suitable for CLI tools and small-scale deployments.
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────┐
//! │                       LocalExecutor                              │
//! │  ┌─────────────────────────────────────────────────────────────┐│
//! │  │  config: ExecutorConfig                                     ││
//! │  │  running_tasks: Arc<RwLock<HashMap<Uuid, RunningTask>>>     ││
//! │  └─────────────────────────────────────────────────────────────┘│
//! │                            │                                     │
//! │                      execute(task)                               │
//! │                            │                                     │
//! │                            ▼                                     │
//! │                   ┌─────────────────┐                            │
//! │                   │  tokio::spawn   │                            │
//! │                   │  + Worker       │                            │
//! │                   └─────────────────┘                            │
//! └─────────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Implementation Tasks
//!
//! - E05: LocalExecutor struct with config and running_tasks (this file)
//! - E06: Implement retry loop with backoff and cancellation
//! - E07: Implement timeout handling with tokio::select!
//! - E08: Implement cancel_task() for LocalExecutor
//! - E09: Unit tests for LocalExecutor
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::executor::{LocalExecutor, ExecutorConfig};
//!
//! // Create with default config
//! let executor = LocalExecutor::new(ExecutorConfig::default());
//!
//! // Or with custom concurrency
//! let executor = LocalExecutor::with_max_concurrency(8);
//!
//! // Check capacity
//! if executor.has_capacity() {
//!     // Submit task...
//! }
//! ```

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::ExecutorConfig;

/// A running task tracked by the LocalExecutor.
///
/// Contains the tokio JoinHandle and cancellation token for lifecycle management.
pub(crate) struct RunningTask {
    /// Handle to the spawned tokio task.
    #[allow(dead_code)] // Will be used in E08 for cancel_task
    pub handle: JoinHandle<()>,

    /// Token for cooperative cancellation.
    #[allow(dead_code)] // Will be used in E08 for cancel_task
    pub cancellation_token: CancellationToken,
}

/// Executor that runs tasks as tokio tasks in the current process.
///
/// This is the Phase 0 executor - simple, single-process execution.
/// Suitable for CLI tools and small-scale deployments.
///
/// # Thread Safety
///
/// LocalExecutor is `Clone` and can be shared across tasks. All internal
/// state is wrapped in `Arc` for safe concurrent access.
///
/// # Capacity Management
///
/// The executor tracks running tasks and enforces `max_concurrency`.
/// Use `has_capacity()` to check before submitting new tasks.
#[derive(Clone)]
pub struct LocalExecutor {
    /// Configuration for executor behavior.
    config: ExecutorConfig,

    /// Currently running tasks, keyed by task_id.
    running_tasks: Arc<RwLock<HashMap<Uuid, RunningTask>>>,
}

impl LocalExecutor {
    /// Create a new LocalExecutor with the given configuration.
    ///
    /// # Arguments
    ///
    /// * `config` - Configuration controlling concurrency and timeouts
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::executor::{LocalExecutor, ExecutorConfig};
    /// use std::time::Duration;
    ///
    /// let config = ExecutorConfig::default()
    ///     .with_max_concurrency(8)
    ///     .with_default_timeout(Duration::from_secs(60));
    ///
    /// let executor = LocalExecutor::new(config);
    /// ```
    pub fn new(config: ExecutorConfig) -> Self {
        Self {
            config,
            running_tasks: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Create a LocalExecutor with specified max concurrency.
    ///
    /// Uses default timeout from `ExecutorConfig::default()`.
    ///
    /// # Arguments
    ///
    /// * `n` - Maximum concurrent tasks
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::executor::LocalExecutor;
    ///
    /// let executor = LocalExecutor::with_max_concurrency(16);
    /// assert_eq!(executor.max_concurrency(), 16);
    /// ```
    pub fn with_max_concurrency(n: usize) -> Self {
        Self::new(ExecutorConfig::default().with_max_concurrency(n))
    }

    /// Get the executor configuration.
    pub fn config(&self) -> &ExecutorConfig {
        &self.config
    }

    /// Maximum concurrent tasks this executor supports.
    pub fn max_concurrency(&self) -> usize {
        self.config.max_concurrency
    }

    /// Current number of running tasks.
    pub fn running_count(&self) -> usize {
        self.running_tasks.read().len()
    }

    /// Check if executor has capacity for more tasks.
    pub fn has_capacity(&self) -> bool {
        self.running_count() < self.max_concurrency()
    }

    /// Register a running task.
    ///
    /// Called internally when a task is spawned.
    #[allow(dead_code)] // Will be used in E06
    pub(crate) fn register_task(&self, task_id: Uuid, running_task: RunningTask) {
        self.running_tasks.write().insert(task_id, running_task);
    }

    /// Unregister a completed task.
    ///
    /// Called internally when a task completes or is cancelled.
    #[allow(dead_code)] // Will be used in E06
    pub(crate) fn unregister_task(&self, task_id: &Uuid) -> Option<RunningTask> {
        self.running_tasks.write().remove(task_id)
    }

    /// Get the cancellation token for a running task.
    ///
    /// Returns None if the task is not found.
    #[allow(dead_code)] // Will be used in E08
    pub(crate) fn get_cancellation_token(&self, task_id: &Uuid) -> Option<CancellationToken> {
        self.running_tasks
            .read()
            .get(task_id)
            .map(|t| t.cancellation_token.clone())
    }
}

impl Default for LocalExecutor {
    fn default() -> Self {
        Self::new(ExecutorConfig::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_local_executor_new() {
        let config = ExecutorConfig::new(8, Duration::from_secs(120));
        let executor = LocalExecutor::new(config);

        assert_eq!(executor.max_concurrency(), 8);
        assert_eq!(executor.config().default_timeout, Duration::from_secs(120));
    }

    #[test]
    fn test_local_executor_with_max_concurrency() {
        let executor = LocalExecutor::with_max_concurrency(16);
        assert_eq!(executor.max_concurrency(), 16);
    }

    #[test]
    fn test_local_executor_default() {
        let executor = LocalExecutor::default();
        assert_eq!(executor.max_concurrency(), 4);
        assert_eq!(executor.config().default_timeout, Duration::from_secs(300));
    }

    #[tokio::test]
    async fn test_local_executor_clone() {
        let executor1 = LocalExecutor::with_max_concurrency(8);
        let executor2 = executor1.clone();

        // Both should see the same running_tasks
        assert_eq!(executor1.running_count(), 0);
        assert_eq!(executor2.running_count(), 0);

        // Register a task via executor1
        let task_id = Uuid::now_v7();
        let token = CancellationToken::new();
        let handle = tokio::spawn(async {});
        executor1.register_task(
            task_id,
            RunningTask {
                handle,
                cancellation_token: token,
            },
        );

        // executor2 should see it too
        assert_eq!(executor1.running_count(), 1);
        assert_eq!(executor2.running_count(), 1);
    }

    #[tokio::test]
    async fn test_local_executor_capacity() {
        let executor = LocalExecutor::with_max_concurrency(2);

        assert!(executor.has_capacity());
        assert_eq!(executor.running_count(), 0);

        // Register first task
        let task1 = Uuid::now_v7();
        executor.register_task(
            task1,
            RunningTask {
                handle: tokio::spawn(async {}),
                cancellation_token: CancellationToken::new(),
            },
        );
        assert!(executor.has_capacity());
        assert_eq!(executor.running_count(), 1);

        // Register second task - now at capacity
        let task2 = Uuid::now_v7();
        executor.register_task(
            task2,
            RunningTask {
                handle: tokio::spawn(async {}),
                cancellation_token: CancellationToken::new(),
            },
        );
        assert!(!executor.has_capacity());
        assert_eq!(executor.running_count(), 2);

        // Unregister one - capacity restored
        executor.unregister_task(&task1);
        assert!(executor.has_capacity());
        assert_eq!(executor.running_count(), 1);
    }

    #[tokio::test]
    async fn test_local_executor_get_cancellation_token() {
        let executor = LocalExecutor::default();
        let task_id = Uuid::now_v7();
        let token = CancellationToken::new();

        // Not registered yet
        assert!(executor.get_cancellation_token(&task_id).is_none());

        // Register
        executor.register_task(
            task_id,
            RunningTask {
                handle: tokio::spawn(async {}),
                cancellation_token: token.clone(),
            },
        );

        // Now we can get it
        let retrieved = executor.get_cancellation_token(&task_id);
        assert!(retrieved.is_some());

        // Cancel via retrieved token
        retrieved.unwrap().cancel();
        assert!(token.is_cancelled());
    }

    #[tokio::test]
    async fn test_local_executor_unregister_returns_task() {
        let executor = LocalExecutor::default();
        let task_id = Uuid::now_v7();

        executor.register_task(
            task_id,
            RunningTask {
                handle: tokio::spawn(async {}),
                cancellation_token: CancellationToken::new(),
            },
        );

        // Unregister returns the task
        let task = executor.unregister_task(&task_id);
        assert!(task.is_some());

        // Second unregister returns None
        let task2 = executor.unregister_task(&task_id);
        assert!(task2.is_none());
    }
}
