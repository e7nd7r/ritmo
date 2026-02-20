//! Scheduler for DAG execution orchestration.
//!
//! The Scheduler is responsible for orchestrating DAG execution by:
//! - Resolving task dependencies to determine execution order
//! - Managing DAG and task state transitions
//! - Coordinating with the StorageBackend for persistence
//! - Handling DAG-level retries and rollbacks
//! - Forwarding task messages to consumers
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
//! # Event Model
//!
//! The Scheduler separates two concerns:
//! - **Status**: Polled via `get_execution()` and `get_task_states()`
//! - **Messages**: Pushed via channel (only `TaskMessage` from task executors)
//!
//! Lifecycle events (DagStarted, TaskCompleted, etc.) are internal to the
//! Scheduler for state management. Only `TaskMessage` events are forwarded
//! to consumers through the optional message channel.
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::{
//!     scheduler::{Scheduler, SchedulerConfig},
//!     storage::InMemoryBackend,
//! };
//! use tokio::sync::mpsc;
//!
//! // Create with message channel for task notifications
//! let (message_tx, mut message_rx) = mpsc::channel(100);
//! let scheduler = Scheduler::with_backend(InMemoryBackend::new())
//!     .with_message_sender(message_tx);
//!
//! // Consumer handles task messages
//! tokio::spawn(async move {
//!     while let Some(msg) = message_rx.recv().await {
//!         println!("[{}] {}", msg.task_name, msg.message_type);
//!     }
//! });
//!
//! // Schedule and tick a DAG
//! let dag = MyDag::new().into_dag();
//! let execution_id = scheduler.schedule(&dag, serde_json::json!({})).await?;
//! while scheduler.tick(&execution_id).await? {}
//! ```

pub mod buffer;
mod cancellation;
mod config;
mod error;
mod execution;
mod handlers;
mod loops;
mod messages;
mod queries;
mod recovery;

pub use config::SchedulerConfig;
pub use error::{DagResult, SchedulerError};

// Re-export state types used by the public API
pub use crate::state::{DagExecution, DagStatus, TaskState, TaskStatus};

use std::sync::Arc;

use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;

use crate::events::Event;
use crate::executor::Executor;
use crate::metrics::MetricsRecorder;
use crate::storage::StorageBackend;
use buffer::ExecutionBuffer;

/// Unique identifier for a DAG execution.
///
/// This is a type alias for `Uuid`. New IDs are generated using `Uuid::now_v7()`
/// which provides time-ordered, unique identifiers suitable for database keys.
pub type ExecutionId = Uuid;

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
/// # Event Model
///
/// The Scheduler separates two concerns:
/// - **Status**: Polled via `get_execution()` and `get_task_states()`
/// - **Messages**: Pushed via channel (only `TaskMessage` from task executors)
///
/// Lifecycle events (DagStarted, TaskCompleted, etc.) are internal.
/// Only `TaskMessage` events are forwarded to consumers.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{
///     scheduler::{Scheduler, SchedulerConfig},
///     storage::InMemoryBackend,
/// };
/// use tokio::sync::mpsc;
///
/// // Create with message channel for task notifications
/// let (message_tx, mut message_rx) = mpsc::channel(100);
/// let scheduler = Scheduler::with_backend(InMemoryBackend::new())
///     .with_message_sender(message_tx);
///
/// // Or with custom config
/// let config = SchedulerConfig::default().with_max_parallelism(8);
/// let scheduler = Scheduler::with_backend(InMemoryBackend::new())
///     .with_config(config);
/// ```
#[derive(Debug)]
pub struct Scheduler<B: StorageBackend, E: Executor> {
    /// Storage backend for persistence.
    backend: B,

    /// Executor for running tasks.
    executor: E,

    /// Scheduler configuration.
    config: SchedulerConfig,

    /// Message sender for task notifications (TaskMessage events only).
    ///
    /// Caller creates channel, keeps receiver, passes sender here.
    /// This allows flexible consumption: CLI output, gRPC streaming, etc.
    message_tx: Option<mpsc::Sender<Event>>,

    /// Metrics recorder for emitting counters, gauges, and histograms.
    metrics: MetricsRecorder,

    /// Unique owner identifier for distributed scheduling.
    ///
    /// Each Scheduler instance gets a UUID v7, used as the `owner_id`
    /// when claiming executions from the storage backend. Other processes
    /// can reclaim executions whose lease has expired.
    owner_id: String,

    /// Execution buffer for event-driven scheduling.
    ///
    /// Shared via `Arc<RwLock<>>` because the claimer, heartbeat, and tick
    /// loops all access it concurrently.
    buffer: Arc<RwLock<ExecutionBuffer>>,
}

impl<B: StorageBackend, E: Executor> Scheduler<B, E> {
    /// Create a new Scheduler with explicit backend, executor, and configuration.
    ///
    /// # Arguments
    ///
    /// * `backend` - Storage backend for persistence
    /// * `executor` - Executor for running tasks
    /// * `config` - Scheduler configuration
    ///
    /// # Example
    ///
    /// ```ignore
    /// let backend = InMemoryBackend::new();
    /// let executor = LocalExecutor::default();
    /// let config = SchedulerConfig::default();
    /// let scheduler = Scheduler::new(backend, executor, config);
    /// ```
    pub fn new(backend: B, executor: E, config: SchedulerConfig) -> Self {
        let buffer = ExecutionBuffer::new(&config.buffer);
        Self {
            backend,
            executor,
            buffer: Arc::new(RwLock::new(buffer)),
            config,
            message_tx: None,
            metrics: MetricsRecorder::default(),
            owner_id: Uuid::now_v7().to_string(),
        }
    }

    /// Set a custom executor (builder pattern).
    ///
    /// Replaces the default `LocalExecutor` with a custom executor.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let scheduler = Scheduler::with_backend(InMemoryBackend::new())
    ///     .with_executor(K8sExecutor::new(config));
    /// ```
    pub fn with_executor<E2: Executor>(self, executor: E2) -> Scheduler<B, E2> {
        Scheduler {
            backend: self.backend,
            executor,
            buffer: self.buffer,
            config: self.config,
            message_tx: self.message_tx,
            metrics: self.metrics,
            owner_id: self.owner_id,
        }
    }

    /// Set a custom metrics recorder (builder pattern).
    pub fn with_metrics(mut self, metrics: MetricsRecorder) -> Self {
        self.metrics = metrics;
        self
    }

    /// Get a reference to the metrics recorder.
    pub fn metrics(&self) -> &MetricsRecorder {
        &self.metrics
    }

    // ========================================================================
    // Lite Builder Methods
    // ========================================================================

    /// Set the scheduler configuration (builder pattern).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let scheduler = Scheduler::with_backend(backend)
    ///     .with_config(SchedulerConfig::default()
    ///         .with_max_parallelism(8)
    ///         .with_dag_retry(DagRetryConfig::default().with_max_attempts(3)));
    /// ```
    pub fn with_config(mut self, config: SchedulerConfig) -> Self {
        self.config = config;
        self
    }

    /// Set the message sender for task notifications (builder pattern).
    ///
    /// Only `TaskMessage` events (progress, checkpoints, notifications)
    /// are forwarded through this channel. Lifecycle events (DagStarted,
    /// TaskCompleted, etc.) are internal to the Scheduler.
    ///
    /// The caller creates the channel and keeps the receiver.
    /// This allows flexible consumption:
    /// - Console output (CLI)
    /// - gRPC streaming (service)
    /// - Message broker publishing (distributed)
    ///
    /// For overall status, use polling via `get_execution()`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let (message_tx, mut message_rx) = mpsc::channel(100);
    /// let scheduler = Scheduler::with_backend(backend)
    ///     .with_message_sender(message_tx);
    ///
    /// // Consumer handles task messages
    /// tokio::spawn(async move {
    ///     while let Some(event) = message_rx.recv().await {
    ///         if let Event::TaskMessage { task_name, message_type, payload, .. } = event {
    ///             println!("[{}] {}: {:?}", task_name, message_type, payload);
    ///         }
    ///     }
    /// });
    /// ```
    pub fn with_message_sender(mut self, tx: mpsc::Sender<Event>) -> Self {
        self.message_tx = Some(tx);
        self
    }

    // ========================================================================
    // Accessors
    // ========================================================================

    /// Get a reference to the storage backend.
    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// Get a reference to the executor.
    pub fn executor(&self) -> &E {
        &self.executor
    }

    /// Get a reference to the configuration.
    pub fn config(&self) -> &SchedulerConfig {
        &self.config
    }

    /// Get the maximum parallelism setting.
    pub fn max_parallelism(&self) -> usize {
        self.config.max_parallelism
    }

    /// Check if a message sender is configured.
    pub fn has_message_sender(&self) -> bool {
        self.message_tx.is_some()
    }

    /// Get the owner identifier for distributed scheduling.
    pub fn owner_id(&self) -> &str {
        &self.owner_id
    }

    /// Get a reference to the execution buffer.
    pub fn buffer(&self) -> &Arc<RwLock<ExecutionBuffer>> {
        &self.buffer
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::config::DagRetryConfig;
    use crate::storage::InMemoryBackend;
    use crate::test_utils::create_test_executor;

    #[tokio::test]
    async fn test_scheduler_creation() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let config = SchedulerConfig::default();
        let scheduler = Scheduler::new(backend, executor, config);

        assert_eq!(scheduler.max_parallelism(), 4);
    }

    #[tokio::test]
    async fn test_scheduler_custom_config() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let config = SchedulerConfig::default()
            .with_max_parallelism(16)
            .with_dag_retry(DagRetryConfig::default().with_max_attempts(3));

        let scheduler = Scheduler::new(backend, executor, config);

        assert_eq!(scheduler.max_parallelism(), 16);
        assert_eq!(scheduler.config().dag_retry.max_attempts, 3);
    }

    #[tokio::test]
    async fn test_scheduler_with_message_sender() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let (tx, _rx) = mpsc::channel(10);

        let scheduler =
            Scheduler::new(backend, executor, SchedulerConfig::default()).with_message_sender(tx);

        assert!(scheduler.has_message_sender());
    }

    #[tokio::test]
    async fn test_scheduler_without_message_sender() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        assert!(!scheduler.has_message_sender());
    }
}
