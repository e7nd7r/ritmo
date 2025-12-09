//! Scheduler for DAG execution orchestration.
//!
//! The Scheduler is responsible for orchestrating DAG execution by:
//! - Resolving task dependencies to determine execution order
//! - Managing DAG and task state transitions
//! - Coordinating with the StorageBackend for persistence
//! - Handling DAG-level retries and rollbacks
//! - Emitting DAG lifecycle events
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │                         Scheduler                            │
//! │  ┌─────────────────────────────────────────────────────────┐ │
//! │  │  Orchestration Logic                                     │ │
//! │  │  - Dependency resolution                                │ │
//! │  │  - State transitions                                    │ │
//! │  │  - DAG-level retry/rollback                             │ │
//! │  └─────────────────────────────────────────────────────────┘ │
//! │                            │                                 │
//! │              ┌─────────────┴─────────────┐                   │
//! │              ▼                           ▼                   │
//! │     ┌─────────────────┐         ┌─────────────────┐         │
//! │     │ StorageBackend  │         │    Executor     │         │
//! │     │ (persistence)   │         │ (task running)  │         │
//! │     └─────────────────┘         └─────────────────┘         │
//! └─────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Scheduler vs Executor
//!
//! | Aspect | Scheduler | Executor |
//! |--------|-----------|----------|
//! | Focus | What to run | How to run it |
//! | Dependencies | Resolves task graph | Unaware of graph |
//! | State | DAG-level transitions | Task-level lifecycle |
//! | Events | DagStarted, DagCompleted | TaskStarted, TaskCompleted |
//! | Retries | DAG-level (with rollback) | Task-level (with backoff) |
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::{
//!     scheduler::{Scheduler, SchedulerConfig},
//!     storage::InMemoryBackend,
//! };
//!
//! let backend = InMemoryBackend::new();
//! let config = SchedulerConfig::default();
//! let scheduler = Scheduler::new(backend, config);
//!
//! // Run a DAG
//! let dag = MyDag::new().into_dag();
//! let result = scheduler.run(dag).await?;
//! ```

mod config;
mod error;
pub mod orchestration;
pub mod state;

pub use config::{DagRetryConfig, SchedulerConfig};
pub use error::{DagResult, SchedulerError};
pub use orchestration::{
    check_execution_status, find_next_rollback_task, find_ready_tasks, find_rollback_tasks,
    handle_dag_failure, initialize_execution, is_rollback_complete, load_task_states,
    mark_task_completed, mark_task_failed, mark_task_running, prepare_for_retry, reset_for_retry,
    update_execution_progress, update_execution_status, update_task_state, FailureAction,
    DAG_EXECUTIONS_COLLECTION, TASK_STATES_COLLECTION,
};
pub use state::{DagExecution, DagStatus, ParseStatusError, TaskState, TaskStatus};

use std::marker::PhantomData;

use crate::storage::StorageBackend;

/// Orchestrates DAG execution with dependency resolution and state management.
///
/// The Scheduler is generic over the storage backend, allowing different
/// persistence implementations (PostgreSQL, Redis, in-memory) to be used.
///
/// # Type Parameters
///
/// * `B` - The storage backend type implementing [`StorageBackend`]
///
/// # Thread Safety
///
/// The Scheduler is `Send + Sync` and can be safely shared across threads.
/// Internal state is managed through the storage backend.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{
///     scheduler::{Scheduler, SchedulerConfig},
///     storage::InMemoryBackend,
/// };
///
/// // Create with in-memory backend for testing
/// let backend = InMemoryBackend::new();
/// let scheduler = Scheduler::new(backend, SchedulerConfig::default());
///
/// // Or with custom config
/// let config = SchedulerConfig::default()
///     .with_max_parallelism(8);
/// let scheduler = Scheduler::new(InMemoryBackend::new(), config);
/// ```
#[derive(Debug)]
pub struct Scheduler<B: StorageBackend> {
    /// Storage backend for persistence.
    backend: B,

    /// Scheduler configuration.
    config: SchedulerConfig,

    /// Phantom data for future extensions (e.g., executor type).
    _phantom: PhantomData<()>,
}

impl<B: StorageBackend> Scheduler<B> {
    /// Create a new Scheduler with the given backend and configuration.
    ///
    /// # Arguments
    ///
    /// * `backend` - Storage backend for persistence
    /// * `config` - Scheduler configuration
    ///
    /// # Example
    ///
    /// ```ignore
    /// let backend = InMemoryBackend::new();
    /// let config = SchedulerConfig::default();
    /// let scheduler = Scheduler::new(backend, config);
    /// ```
    pub fn new(backend: B, config: SchedulerConfig) -> Self {
        Self {
            backend,
            config,
            _phantom: PhantomData,
        }
    }

    /// Create a new Scheduler with default configuration.
    ///
    /// Equivalent to `Scheduler::new(backend, SchedulerConfig::default())`.
    pub fn with_backend(backend: B) -> Self {
        Self::new(backend, SchedulerConfig::default())
    }

    /// Get a reference to the storage backend.
    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// Get a reference to the configuration.
    pub fn config(&self) -> &SchedulerConfig {
        &self.config
    }

    /// Get the maximum parallelism setting.
    pub fn max_parallelism(&self) -> usize {
        self.config.max_parallelism
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::InMemoryBackend;

    #[test]
    fn test_scheduler_creation() {
        let backend = InMemoryBackend::new();
        let config = SchedulerConfig::default();
        let scheduler = Scheduler::new(backend, config);

        assert_eq!(scheduler.max_parallelism(), 4);
    }

    #[test]
    fn test_scheduler_with_backend() {
        let backend = InMemoryBackend::new();
        let scheduler = Scheduler::with_backend(backend);

        assert_eq!(scheduler.max_parallelism(), 4);
        assert_eq!(scheduler.config().dag_retry.max_attempts, 1);
    }

    #[test]
    fn test_scheduler_custom_config() {
        let backend = InMemoryBackend::new();
        let config = SchedulerConfig::default()
            .with_max_parallelism(16)
            .with_dag_retry(DagRetryConfig::default().with_max_attempts(3));

        let scheduler = Scheduler::new(backend, config);

        assert_eq!(scheduler.max_parallelism(), 16);
        assert_eq!(scheduler.config().dag_retry.max_attempts, 3);
    }

    #[test]
    fn test_scheduler_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Scheduler<InMemoryBackend>>();
    }
}
