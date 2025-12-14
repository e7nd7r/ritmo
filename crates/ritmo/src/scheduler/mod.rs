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
//! // Run a DAG
//! let dag = MyDag::new().into_dag();
//! let result = scheduler.run(&dag).await?;
//! ```

mod config;
mod error;
mod execution;
mod handlers;
mod messages;
pub mod orchestration;
mod queries;
mod recovery;
pub mod state;
mod triggers;

pub use config::{DagRetryConfig, SchedulerConfig};
pub use error::{DagOutcome, DagResult, SchedulerError};
pub use orchestration::{
    check_execution_status, find_next_rollback_task, find_ready_tasks, find_rollback_tasks,
    get_input_schema_mismatch_tasks, get_schema_mismatch_tasks, handle_dag_failure,
    initialize_execution, initialize_execution_with_id, is_rollback_complete, load_task_states,
    mark_task_completed, mark_task_failed, mark_task_scheduled, mark_task_started,
    prepare_for_retry, reset_for_retry, update_execution_progress, update_execution_status,
    update_task_state, validate_compatibility, validate_input_schemas, validate_result_schemas,
    CompatibilityResult, FailureAction, DAG_EXECUTIONS_COLLECTION, TASK_ATTEMPTS_COLLECTION,
    TASK_STATES_COLLECTION,
};
pub use state::{
    ActiveExecution, AttemptStatus, DagExecution, DagStatus, ParseStatusError, TaskAttempt,
    TaskState, TaskStatus,
};

use tokio::sync::mpsc;
use uuid::Uuid;

use crate::dispatcher::{NoTriggerReceiver, TriggerReceiver};
use crate::events::Event;
use crate::executor::Executor;
use crate::storage::StorageBackend;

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
/// Orchestrates DAG execution with dependency resolution and state management.
///
/// The Scheduler is generic over:
/// - `B`: The storage backend for persistence
/// - `R`: The trigger receiver for incoming dispatch events
///
/// # Type Parameters
///
/// * `B` - The storage backend type implementing [`StorageBackend`]
/// * `R` - The trigger receiver type implementing [`TriggerReceiver`]
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{
///     scheduler::Scheduler,
///     storage::InMemoryBackend,
///     ChannelDispatch, ChannelTriggerReceiver, Dispatcher,
/// };
///
/// // Create channel pair
/// let (transport, trigger_rx) = ChannelDispatch::channel(100);
///
/// // Create dispatcher (for application use)
/// let dispatcher = Dispatcher::new(transport);
///
/// // Create scheduler with trigger receiver
/// let scheduler: Scheduler<_, ChannelTriggerReceiver> =
///     Scheduler::with_backend(InMemoryBackend::new())
///         .with_trigger_receiver(trigger_rx);
/// ```
#[derive(Debug)]
pub struct Scheduler<B: StorageBackend, E: Executor, R: TriggerReceiver = NoTriggerReceiver> {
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

    /// Receiver for trigger events from the dispatcher.
    ///
    /// The dispatcher sends trigger events through this receiver when
    /// external sources (HTTP handlers, Kafka consumers, etc.) dispatch
    /// triggers. The scheduler processes these events to start DAG executions.
    ///
    /// Defaults to [`NoTriggerReceiver`] which never receives any events.
    trigger_rx: R,
}

impl<B: StorageBackend, E: Executor> Scheduler<B, E, NoTriggerReceiver> {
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
        Self {
            backend,
            executor,
            config,
            message_tx: None,
            trigger_rx: NoTriggerReceiver,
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
    pub fn with_executor<E2: Executor>(self, executor: E2) -> Scheduler<B, E2, NoTriggerReceiver> {
        Scheduler {
            backend: self.backend,
            executor,
            config: self.config,
            message_tx: self.message_tx,
            trigger_rx: NoTriggerReceiver,
        }
    }
}

impl<B: StorageBackend, E: Executor, R: TriggerReceiver> Scheduler<B, E, R> {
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

    /// Set the trigger receiver for incoming dispatch events (builder pattern).
    ///
    /// This method transforms the scheduler to use the specified trigger receiver.
    /// The scheduler listens to this receiver for [`TriggerEvent`] messages
    /// from the dispatcher. When a trigger is received, the scheduler:
    /// 1. Matches the trigger to a registered DAG
    /// 2. Starts a new DAG execution
    /// 3. Sends acknowledgment back via the event's response channel
    ///
    /// Use [`ChannelDispatch::channel()`](crate::ChannelDispatch::channel) to
    /// create a matching sender/receiver pair:
    ///
    /// # Example
    ///
    /// ```ignore
    /// use pergamini_orchestrator::{
    ///     scheduler::Scheduler,
    ///     storage::InMemoryBackend,
    ///     ChannelDispatch, Dispatcher,
    /// };
    ///
    /// // Create channel pair
    /// let (transport, trigger_rx) = ChannelDispatch::channel(100);
    ///
    /// // Create dispatcher (for application use)
    /// let dispatcher = Dispatcher::new(transport);
    ///
    /// // Create scheduler with trigger receiver (type inferred)
    /// let scheduler = Scheduler::with_backend(InMemoryBackend::new())
    ///     .with_trigger_receiver(trigger_rx);
    ///
    /// // Now dispatcher.dispatch::<MyTrigger>(input) will send to scheduler
    /// ```
    pub fn with_trigger_receiver<R2: TriggerReceiver>(self, rx: R2) -> Scheduler<B, E, R2> {
        Scheduler {
            backend: self.backend,
            executor: self.executor,
            config: self.config,
            message_tx: self.message_tx,
            trigger_rx: rx,
        }
    }

    // ========================================================================
    // Accessors
    // ========================================================================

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

    /// Check if a message sender is configured.
    pub fn has_message_sender(&self) -> bool {
        self.message_tx.is_some()
    }

    /// Get a mutable reference to the trigger receiver.
    ///
    /// This is useful when the scheduler needs to poll the receiver
    /// in its event loop.
    pub fn trigger_receiver_mut(&mut self) -> &mut R {
        &mut self.trigger_rx
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
