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
pub mod orchestration;
pub mod state;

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

use crate::dispatcher::{NoTriggerReceiver, TriggerEvent, TriggerReceiver};
use crate::events::Event;
use crate::executor::{ExecutionContext, Executor};
use crate::registry::{find_trigger_registration_for_dag, get_global_registry};
use crate::storage::StorageBackend;
use crate::TriggerContext;
use tokio_util::sync::CancellationToken;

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

    // ========================================================================
    // Event Processing Methods
    // ========================================================================

    /// Process pending events from the Executor.
    ///
    /// Drains all available events and updates task states accordingly:
    /// - `TaskCompleted` → transitions task to Completed state
    /// - `TaskFailed` (will_retry=false) → transitions task to Failed state
    /// - Other events are forwarded to the message channel if configured
    ///
    /// This method is non-blocking - it only processes events that are
    /// currently available in the channel.
    ///
    /// # Returns
    ///
    /// The number of events processed.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // In the main execution loop
    /// loop {
    ///     scheduler.tick(&execution_id).await?;
    ///     scheduler.process_events().await?;
    ///
    ///     if execution.status.is_terminal() {
    ///         break;
    ///     }
    /// }
    /// ```
    pub async fn process_events(&self) -> DagResult<usize> {
        let event_rx = self.executor.events();
        let mut count = 0;

        while let Some(event) = event_rx.try_recv() {
            self.handle_event(&event).await?;
            count += 1;
        }

        Ok(count)
    }

    /// Handle a single event from the Executor.
    ///
    /// After processing events that require acknowledgment (TaskStarted,
    /// TaskCompleted, TaskFailed), sends an ack back to the Worker via
    /// the Executor's transport.
    async fn handle_event(&self, event: &Event) -> DagResult<()> {
        // Extract request_id for events that need acknowledgment
        let request_id = event.request_id();

        let result = match event {
            Event::TaskStarted {
                execution_id,
                task_name,
                ..
            } => {
                // Transition task from Scheduled to Running
                self.handle_task_started(*execution_id, task_name).await
            }
            Event::TaskCompleted {
                execution_id,
                task_name,
                result,
                ..
            } => {
                self.handle_task_completed(*execution_id, task_name, result.clone())
                    .await
            }
            Event::TaskFailed {
                execution_id,
                task_name,
                error,
                attempt,
                will_retry,
                ..
            } => {
                // Only update state if not retrying (Worker handles retries internally)
                if !will_retry {
                    self.handle_task_failed(*execution_id, task_name, error.clone(), *attempt)
                        .await
                } else {
                    Ok(())
                }
            }
            _ => {
                // Forward other events to message channel
                self.send_task_message(event.clone());
                Ok(())
            }
        };

        // Send ack for events that have request_ids
        if let Some(req_id) = request_id {
            let ack_result = match &result {
                Ok(()) => Ok(()),
                Err(e) => Err(crate::events::AckError::StorageError(e.to_string())),
            };
            // Ignore send_ack errors - worker may have disconnected
            let _ = self.executor.send_ack(req_id, ack_result).await;
        }

        result
    }

    /// Handle a TaskStarted event by transitioning task from Scheduled to Running.
    async fn handle_task_started(
        &self,
        execution_id: ExecutionId,
        task_name: &str,
    ) -> DagResult<()> {
        use crate::storage::Filter;

        // Find the task state for this execution and task name
        let filter = Filter::and(vec![
            Filter::eq("dag_execution_id", execution_id.to_string()),
            Filter::eq("task_name", task_name.to_string()),
        ]);

        let task_states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        if let Some(mut task_state) = task_states.into_iter().next() {
            // Only transition if currently Scheduled (avoid duplicate transitions)
            if task_state.status == TaskStatus::Scheduled {
                mark_task_started(&mut task_state);
                update_task_state(&self.backend, &task_state).await?;
            }
        }

        Ok(())
    }

    /// Handle a TaskCompleted event by updating task state.
    async fn handle_task_completed(
        &self,
        execution_id: ExecutionId,
        task_name: &str,
        result: serde_json::Value,
    ) -> DagResult<()> {
        use crate::storage::Filter;

        // Find the task state for this execution and task name
        let filter = Filter::and(vec![
            Filter::eq("dag_execution_id", execution_id.to_string()),
            Filter::eq("task_name", task_name.to_string()),
        ]);

        let task_states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        if let Some(mut task_state) = task_states.into_iter().next() {
            mark_task_completed(&mut task_state, result);
            update_task_state(&self.backend, &task_state).await?;
        }

        Ok(())
    }

    /// Handle a TaskFailed event by updating task state.
    async fn handle_task_failed(
        &self,
        execution_id: ExecutionId,
        task_name: &str,
        error: String,
        attempt: u32,
    ) -> DagResult<()> {
        use crate::storage::Filter;

        // Find the task state for this execution and task name
        let filter = Filter::and(vec![
            Filter::eq("dag_execution_id", execution_id.to_string()),
            Filter::eq("task_name", task_name.to_string()),
        ]);

        let task_states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        if let Some(mut task_state) = task_states.into_iter().next() {
            mark_task_failed(&mut task_state, error, attempt);
            update_task_state(&self.backend, &task_state).await?;
        }

        Ok(())
    }

    // ========================================================================
    // Message Emission Methods
    // ========================================================================

    /// Send a task message event to the message channel.
    ///
    /// This method forwards `TaskMessage` events from task executors to
    /// consumers (CLI, gRPC stream, message broker, etc.).
    ///
    /// If no message sender is configured, this is a no-op.
    /// If the channel is full or closed, the message is dropped gracefully
    /// (logged but not treated as an error).
    ///
    /// # Arguments
    ///
    /// * `event` - The event to send (should be `Event::TaskMessage`)
    ///
    /// # Returns
    ///
    /// * `true` if the message was sent successfully
    /// * `false` if no sender configured, channel full, or channel closed
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Inside tick() when forwarding task messages:
    /// let event = Event::TaskMessage {
    ///     execution_id: execution.id,
    ///     dag_name: execution.dag_name.clone(),
    ///     task_id: task.id,
    ///     task_name: task.name.clone(),
    ///     message_type: "progress".to_string(),
    ///     payload: json!({"percent": 50}),
    ///     timestamp: Utc::now(),
    /// };
    /// scheduler.send_task_message(event);
    /// ```
    pub fn send_task_message(&self, event: Event) -> bool {
        let Some(tx) = &self.message_tx else {
            return false;
        };

        // Use try_send to avoid blocking and handle full/closed channels gracefully
        match tx.try_send(event) {
            Ok(()) => true,
            // Channel full - drop message and continue (don't block execution)
            // Caller can check return value if needed
            Err(mpsc::error::TrySendError::Full(_)) => false,
            // Channel closed - receiver dropped
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    /// Create a TaskMessage event for a task.
    ///
    /// Helper method to construct a properly formatted `TaskMessage` event
    /// with the current timestamp.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - The DAG execution ID
    /// * `dag_name` - The name of the DAG
    /// * `task_id` - The task ID
    /// * `task_name` - The task name
    /// * `message_type` - The type of message (e.g., "progress", "checkpoint")
    /// * `payload` - Additional JSON data for this message
    ///
    /// # Example
    ///
    /// ```ignore
    /// let event = scheduler.create_task_message(
    ///     execution_id,
    ///     "provision_dag",
    ///     task.id,
    ///     &task.name,
    ///     "progress",
    ///     json!({"percent": 50}),
    /// );
    /// scheduler.send_task_message(event);
    /// ```
    #[allow(clippy::too_many_arguments)]
    pub fn create_task_message(
        &self,
        execution_id: ExecutionId,
        dag_name: &str,
        task_id: uuid::Uuid,
        task_name: &str,
        attempt_id: uuid::Uuid,
        message_type: &str,
        payload: serde_json::Value,
    ) -> Event {
        Event::TaskMessage {
            execution_id,
            dag_name: dag_name.to_string(),
            task_id,
            task_name: task_name.to_string(),
            attempt_id,
            message_type: message_type.to_string(),
            payload,
            timestamp: chrono::Utc::now(),
        }
    }

    /// Send a task message with the given parameters.
    ///
    /// Convenience method that combines `create_task_message` and `send_task_message`.
    ///
    /// # Returns
    ///
    /// * `true` if the message was sent successfully
    /// * `false` if no sender configured, channel full, or channel closed
    #[allow(clippy::too_many_arguments)]
    pub fn emit_task_message(
        &self,
        execution_id: ExecutionId,
        dag_name: &str,
        task_id: uuid::Uuid,
        task_name: &str,
        attempt_id: uuid::Uuid,
        message_type: &str,
        payload: serde_json::Value,
    ) -> bool {
        let event = self.create_task_message(
            execution_id,
            dag_name,
            task_id,
            task_name,
            attempt_id,
            message_type,
            payload,
        );
        self.send_task_message(event)
    }

    // ========================================================================
    // Trigger Handling Methods
    // ========================================================================

    /// Handle an incoming trigger event from the dispatcher.
    ///
    /// This method:
    /// 1. Validates the trigger is registered for the specified DAG
    /// 2. Executes the trigger to transform input → output
    /// 3. Builds the DAG with the trigger output
    /// 4. Schedules the DAG for execution
    /// 5. Sends acknowledgment back to the dispatcher
    ///
    /// # Arguments
    ///
    /// * `event` - The trigger event from the dispatcher
    ///
    /// # Example
    ///
    /// ```ignore
    /// // In scheduler event loop
    /// while let Some(event) = trigger_rx.recv().await {
    ///     scheduler.handle_trigger_event(event).await;
    /// }
    /// ```
    pub async fn handle_trigger_event(&self, event: TriggerEvent) {
        // 1. Find the trigger registration
        let registration =
            match find_trigger_registration_for_dag(&event.dag_name, &event.trigger_name) {
                Some(reg) => reg,
                None => {
                    let _ = event.response_tx.send(Err(format!(
                        "trigger '{}' not registered for DAG '{}'",
                        event.trigger_name, event.dag_name
                    )));
                    return;
                }
            };

        // 2. Create trigger context
        let registry = get_global_registry();
        let dag_def = match registry.get_latest(&event.dag_name) {
            Some(def) => def,
            None => {
                let _ = event.response_tx.send(Err(format!(
                    "DAG '{}' not found in registry",
                    event.dag_name
                )));
                return;
            }
        };

        let ctx = TriggerContext::new(
            event.execution_id.as_uuid(),
            &event.dag_name,
            dag_def.version.to_string(),
        );

        // 3. Execute the trigger to get output
        let trigger_output = match (registration.execute)(event.input.clone(), ctx).await {
            Ok(output) => output,
            Err(e) => {
                let _ = event
                    .response_tx
                    .send(Err(format!("trigger execution failed: {}", e)));
                return;
            }
        };

        // 4. Build the DAG with trigger output
        let dag = match dag_def.builder.build(&trigger_output) {
            Ok(dag) => dag,
            Err(e) => {
                let _ = event
                    .response_tx
                    .send(Err(format!("failed to build DAG: {}", e)));
                return;
            }
        };

        // 5. Schedule the DAG with the execution_id and trigger output as payload
        // The payload is stored so tick() can rebuild the DAG from the registry
        match self
            .schedule_with_id(&dag, event.execution_id, trigger_output)
            .await
        {
            Ok(_execution_id) => {
                // Success - send acknowledgment
                let _ = event.response_tx.send(Ok(()));
            }
            Err(e) => {
                let _ = event
                    .response_tx
                    .send(Err(format!("failed to schedule DAG: {}", e)));
            }
        }
    }

    // ========================================================================
    // Execution Methods
    // ========================================================================

    /// Schedule a new DAG for execution.
    ///
    /// Creates `DagExecution` and `TaskState` records in storage.
    /// Returns the execution ID for tracking.
    ///
    /// This does NOT start execution - call `tick()` or `run_to_completion()`
    /// to actually run the DAG.
    ///
    /// # Arguments
    ///
    /// * `dag` - The DAG to schedule
    ///
    /// # Returns
    ///
    /// The execution ID (`Uuid::now_v7()`) for tracking this execution.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let execution_id = scheduler.schedule(&dag).await?;
    /// println!("Scheduled execution: {}", execution_id);
    ///
    /// // Now run it
    /// while scheduler.tick(&execution_id).await? {
    ///     let exec = scheduler.get_execution(&execution_id).await?.unwrap();
    ///     println!("Progress: {}/{}", exec.tasks_completed, exec.task_count);
    /// }
    /// ```
    pub async fn schedule(&self, dag: &crate::dag::Dag) -> DagResult<ExecutionId> {
        let execution = initialize_execution(&self.backend, dag, &self.config).await?;
        Ok(execution.id)
    }

    /// Schedule a new DAG for execution with a specific execution ID and payload.
    ///
    /// This variant allows the caller to provide the execution ID, which is useful
    /// for trigger dispatch where the ID is generated by the dispatcher for correlation.
    ///
    /// The payload is stored with the execution and used by `tick()` to rebuild
    /// the DAG from the registry. This is essential for triggered DAGs where the
    /// DAG struct is deserialized from the trigger output.
    ///
    /// # Arguments
    ///
    /// * `dag` - The DAG to schedule
    /// * `execution_id` - The execution ID to use
    /// * `payload` - The payload used to build the DAG (trigger output)
    ///
    /// # Returns
    ///
    /// The execution ID (same as provided) for confirmation.
    pub async fn schedule_with_id(
        &self,
        dag: &crate::dag::Dag,
        execution_id: crate::ExecutionId,
        payload: serde_json::Value,
    ) -> DagResult<crate::ExecutionId> {
        let execution = initialize_execution_with_id(
            &self.backend,
            dag,
            &self.config,
            execution_id.as_uuid(),
            payload,
        )
        .await?;
        Ok(execution.id.into())
    }

    /// Run a single scheduling cycle.
    ///
    /// Finds ready tasks, executes them, and updates state.
    /// Returns after one batch of tasks completes.
    ///
    /// This allows the caller to:
    /// - Report progress between cycles
    /// - Check for cancellation
    /// - Update UI/logs
    ///
    /// # Returns
    ///
    /// * `Ok(true)` - Work was done (tasks executed or state changed)
    /// * `Ok(false)` - DAG is complete or blocked (no progress possible)
    ///
    /// # Example
    ///
    /// ```ignore
    /// loop {
    ///     let work_done = scheduler.tick(&execution_id).await?;
    ///     if !work_done {
    ///         let exec = scheduler.get_execution(&execution_id).await?.unwrap();
    ///         if exec.status.is_terminal() {
    ///             break;
    ///         }
    ///     }
    ///     // Update progress UI here
    /// }
    /// ```
    pub async fn tick(&self, execution_id: &ExecutionId) -> DagResult<bool> {
        // 1. Load execution from storage
        let mut execution = self
            .get_execution(execution_id)
            .await?
            .ok_or(SchedulerError::ExecutionNotFound(*execution_id))?;

        // 2. Check if execution is in a terminal state
        if execution.status.is_terminal() {
            return Ok(false);
        }

        // 3. Transition from Pending to Running on first tick
        if execution.status == DagStatus::Pending {
            update_execution_status(&self.backend, &mut execution, DagStatus::Running).await?;
        }

        // 4. Load DAG from registry and build it
        let version = execution
            .dag_version
            .parse()
            .map_err(|_| SchedulerError::invalid_version(&execution.dag_version))?;
        let dag_def = get_global_registry()
            .get_version(&execution.dag_name, version)
            .ok_or_else(|| SchedulerError::dag_not_found(&execution.dag_name))?;
        let dag = dag_def
            .builder
            .build(&execution.payload)
            .map_err(|e| SchedulerError::dag_not_found(format!("{}: {}", execution.dag_name, e)))?;

        // 5. Load task states
        let mut task_states = load_task_states(&self.backend, *execution_id, &dag).await?;

        // 6. Find ready tasks
        let ready_task_ids = find_ready_tasks(&dag, &task_states);

        // 7. If no ready tasks, check and update execution status
        if ready_task_ids.is_empty() {
            if let Some(new_status) = check_execution_status(&dag, &task_states) {
                update_execution_progress(&mut execution, &task_states);
                update_execution_status(&self.backend, &mut execution, new_status).await?;
            }
            return Ok(false);
        }

        // 8. Limit to executor capacity
        let available_capacity = self
            .executor
            .max_concurrency()
            .saturating_sub(self.executor.running_count());
        let tasks_to_run: Vec<_> = ready_task_ids
            .into_iter()
            .take(available_capacity)
            .collect();

        if tasks_to_run.is_empty() {
            return Ok(false); // Executor at capacity
        }

        // 9. Execute each task
        let mut work_done = false;

        for task_id in tasks_to_run {
            // Find task state
            let task_state = task_states
                .iter_mut()
                .find(|t| t.task_id == task_id)
                .expect("task state should exist");

            // Find task definition
            let task = dag.tasks.get(&task_id).expect("task should exist in DAG");

            // Mark as scheduled and persist (transitions to Running on TaskStarted)
            mark_task_scheduled(task_state);
            update_task_state(&self.backend, task_state).await?;

            // Create execution context
            let ctx = ExecutionContext::new(
                *execution_id,
                &execution.dag_name,
                task_state.id, // Use TaskState's UUID
                &task_state.task_name,
                task_state.current_attempt,
                task.retry_config.max_attempts,
                None, // Use executor default timeout
                CancellationToken::new(),
                execution.payload.clone(), // Payload for Worker to build DAG
            );

            // Execute task via executor (non-blocking - just starts the task)
            // Task completion will be reported via events
            match self.executor.execute(task, ctx).await {
                Ok(()) => {
                    // Task started successfully, state already marked as Running
                }
                Err(executor_err) => {
                    // Failed to start task - use current attempt count
                    mark_task_failed(
                        task_state,
                        format!("executor error: {}", executor_err),
                        task_state.current_attempt,
                    );
                    update_task_state(&self.backend, task_state).await?;
                }
            }
            work_done = true;
        }

        // 10. Process any events that arrived during execution
        self.process_events().await?;

        // 11. Update execution progress
        update_execution_progress(&mut execution, &task_states);

        // Check if execution is complete
        if let Some(new_status) = check_execution_status(&dag, &task_states) {
            update_execution_status(&self.backend, &mut execution, new_status).await?;
        } else {
            // Just save progress update
            self.backend
                .set(
                    DAG_EXECUTIONS_COLLECTION,
                    &execution.id.to_string(),
                    &execution,
                )
                .await?;
        }

        Ok(work_done)
    }

    /// Run execution to completion.
    ///
    /// Calls `tick()` in a loop until the DAG completes or fails.
    /// Handles DAG-level retries and rollback coordination.
    ///
    /// # Returns
    ///
    /// The final `DagExecution` state (Completed, Failed, or RolledBack).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let execution_id = scheduler.schedule(&dag).await?;
    /// let result = scheduler.run_to_completion(&execution_id).await?;
    /// match result.status {
    ///     DagStatus::Completed => println!("Success!"),
    ///     DagStatus::Failed => println!("Failed after {} attempts", result.attempt),
    ///     _ => {}
    /// }
    /// ```
    pub async fn run_to_completion(&self, execution_id: &ExecutionId) -> DagResult<DagExecution> {
        loop {
            let work_done = self.tick(execution_id).await?;

            // Check execution status
            if let Some(execution) = self.get_execution(execution_id).await? {
                if execution.status.is_terminal() {
                    return Ok(execution);
                }
            } else {
                return Err(SchedulerError::ExecutionNotFound(*execution_id));
            }

            // If no work was done but not terminal, we're blocked
            // This shouldn't happen with a valid DAG, but prevent infinite loop
            if !work_done {
                if let Some(execution) = self.get_execution(execution_id).await? {
                    if !execution.status.is_terminal() {
                        // DAG is stuck - this indicates a bug
                        return Err(SchedulerError::ExecutionStuck(*execution_id));
                    }
                    return Ok(execution);
                }
            }
        }
    }

    /// Run a DAG to completion (convenience method).
    ///
    /// Equivalent to `schedule()` followed by `run_to_completion()`.
    /// Use this for simple one-shot DAG execution.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let result = scheduler.run(&dag).await?;
    /// println!("DAG {} completed with status: {}", result.dag_name, result.status);
    /// ```
    pub async fn run(&self, dag: &crate::dag::Dag) -> DagResult<DagExecution> {
        let execution_id = self.schedule(dag).await?;
        self.run_to_completion(&execution_id).await
    }

    // ========================================================================
    // Recovery Methods
    // ========================================================================

    /// Find all incomplete DAG executions.
    ///
    /// Returns executions with status `Running` that need to be resumed
    /// after a crash or restart. These are executions that were in progress
    /// when the scheduler stopped.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // On startup, resume any incomplete executions
    /// for execution in scheduler.find_incomplete().await? {
    ///     tracing::info!("Resuming execution {}", execution.id);
    ///     scheduler.resume(&execution.id).await?;
    /// }
    /// ```
    pub async fn find_incomplete(&self) -> DagResult<Vec<DagExecution>> {
        use crate::storage::Filter;

        let filter = Filter::eq("status", "running");
        let executions: Vec<DagExecution> = self
            .backend
            .query(DAG_EXECUTIONS_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        Ok(executions)
    }

    /// Resume an incomplete DAG execution.
    ///
    /// This method is used for crash recovery. It:
    /// 1. Loads the execution state from storage
    /// 2. Resets any tasks that were `Running` back to `Pending`
    ///    (they may have been interrupted mid-execution)
    /// 3. Continues execution from where it left off
    ///
    /// Completed tasks are preserved - only interrupted tasks are re-run.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - The ID of the execution to resume
    ///
    /// # Returns
    ///
    /// The final `DagExecution` state after completion.
    ///
    /// # Errors
    ///
    /// * `ExecutionNotFound` - If the execution ID doesn't exist
    /// * `Storage` - If there's a storage backend error
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Resume a specific execution
    /// let result = scheduler.resume(&execution_id).await?;
    /// match result.status {
    ///     DagStatus::Completed => println!("Resumed and completed!"),
    ///     DagStatus::Failed => println!("Resumed but failed"),
    ///     _ => {}
    /// }
    /// ```
    pub async fn resume(&self, execution_id: &ExecutionId) -> DagResult<DagExecution> {
        // 1. Verify execution exists
        let _ = self
            .get_execution(execution_id)
            .await?
            .ok_or(SchedulerError::ExecutionNotFound(*execution_id))?;

        // 2. Reset interrupted tasks (Running -> Pending) and always_rerun tasks
        self.reset_interrupted_tasks(execution_id).await?;

        // 3. Continue execution
        self.run_to_completion(execution_id).await
    }

    /// Resume an execution with access to the current DAG definition.
    ///
    /// This method is similar to `resume()` but additionally:
    /// - If `dag.rerun_on_schema_mismatch = true`, tasks with schema mismatches
    ///   are reset to Pending and re-run instead of failing validation.
    ///
    /// Use this method when you have the updated DAG definition and want to
    /// leverage `rerun_on_schema_mismatch` behavior.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - The ID of the execution to resume
    /// * `dag` - The current DAG definition (used for schema validation)
    ///
    /// # Example
    ///
    /// ```ignore
    /// let dag = MyDag { ... }.into_dag();
    /// let result = scheduler.resume_with_dag(&execution_id, &dag).await?;
    /// ```
    pub async fn resume_with_dag(
        &self,
        execution_id: &ExecutionId,
        dag: &crate::dag::Dag,
    ) -> DagResult<DagExecution> {
        // 1. Verify execution exists
        let _ = self
            .get_execution(execution_id)
            .await?
            .ok_or(SchedulerError::ExecutionNotFound(*execution_id))?;

        // 2. Reset interrupted tasks (Running -> Pending) and always_rerun tasks
        self.reset_interrupted_tasks(execution_id).await?;

        // 3. If rerun_on_schema_mismatch is enabled, reset tasks with mismatched schemas
        if dag.rerun_on_schema_mismatch {
            let task_states = self.get_task_states(execution_id).await?;
            let mismatched = get_schema_mismatch_tasks(&task_states, dag);
            self.reset_tasks_by_name(execution_id, &mismatched).await?;

            // TODO(DES007-18): Also check input schema mismatches
            // let execution = self.get_execution(execution_id).await?.unwrap();
            // let input_mismatched = get_input_schema_mismatch_tasks(&task_states, dag, &execution);
            // self.reset_upstream_tasks(execution_id, &input_mismatched).await?;
        }

        // TODO(DES007-18): If rerun_on_schema_mismatch is false, validate input schemas
        // let task_states = self.get_task_states(execution_id).await?;
        // let execution = self.get_execution(execution_id).await?.unwrap();
        // validate_input_schemas(&task_states, dag, &execution)?;

        // 4. Continue execution
        self.run_to_completion(execution_id).await
    }

    /// Reset specific tasks by name back to Pending.
    ///
    /// This is used to reset tasks with schema mismatches when
    /// `rerun_on_schema_mismatch = true`.
    async fn reset_tasks_by_name(
        &self,
        execution_id: &ExecutionId,
        task_names: &[String],
    ) -> DagResult<()> {
        if task_names.is_empty() {
            return Ok(());
        }

        use crate::storage::Filter;

        // Find all task states for this execution
        let filter = Filter::eq("dag_execution_id", execution_id.to_string());
        let task_states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        // Reset tasks that match the given names
        for task_state in task_states {
            if task_names.contains(&task_state.task_name) {
                let mut updated = task_state;
                updated.status = TaskStatus::Pending;
                updated.started_at = None;
                updated.completed_at = None;
                updated.result = None;
                updated.error = None;
                updated.current_attempt = 0;
                updated.current_attempt_id = None;

                self.backend
                    .set(TASK_STATES_COLLECTION, &updated.storage_key(), &updated)
                    .await
                    .map_err(SchedulerError::Storage)?;
            }
        }

        Ok(())
    }

    /// Reset tasks that were interrupted or should always re-run back to Pending.
    ///
    /// This is called during resume to handle:
    /// 1. Tasks that were mid-execution (status = Running) when the scheduler crashed
    /// 2. Tasks marked with `always_rerun = true` that completed successfully
    async fn reset_interrupted_tasks(&self, execution_id: &ExecutionId) -> DagResult<()> {
        use crate::storage::Filter;

        // Find all task states for this execution
        let filter = Filter::eq("dag_execution_id", execution_id.to_string());
        let task_states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        // Reset tasks based on their status and always_rerun flag
        for task_state in task_states {
            let should_reset = match task_state.status {
                // Always reset Scheduled tasks (dispatched but never confirmed started)
                TaskStatus::Scheduled => true,
                // Always reset Running tasks (interrupted mid-execution)
                TaskStatus::Running => true,
                // Reset Completed tasks if they have always_rerun = true
                TaskStatus::Completed => task_state.always_rerun,
                // Don't reset other statuses (Pending, Failed, Skipped)
                _ => false,
            };

            if should_reset {
                let mut updated = task_state;
                updated.status = TaskStatus::Pending;
                updated.started_at = None;
                updated.completed_at = None;
                updated.result = None;
                updated.error = None;
                updated.current_attempt = 0;
                updated.current_attempt_id = None;

                self.backend
                    .set(TASK_STATES_COLLECTION, &updated.storage_key(), &updated)
                    .await
                    .map_err(SchedulerError::Storage)?;
            }
        }

        Ok(())
    }

    // ========================================================================
    // Query Methods
    // ========================================================================

    /// Get current state of a DAG execution.
    ///
    /// Returns `None` if the execution ID is not found.
    ///
    /// # Example
    ///
    /// ```ignore
    /// if let Some(exec) = scheduler.get_execution(&execution_id).await? {
    ///     println!("Status: {}, Progress: {}/{}",
    ///         exec.status, exec.tasks_completed, exec.task_count);
    /// }
    /// ```
    pub async fn get_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> DagResult<Option<DagExecution>> {
        let key = execution_id.to_string();
        let execution: Option<DagExecution> = self
            .backend
            .get(DAG_EXECUTIONS_COLLECTION, &key)
            .await
            .map_err(SchedulerError::Storage)?;
        Ok(execution)
    }

    /// Get all task states for an execution.
    ///
    /// Returns task states sorted by task name for consistent ordering.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let tasks = scheduler.get_task_states(&execution_id).await?;
    /// for task in &tasks {
    ///     println!("  {} - {}", task.task_name, task.status);
    /// }
    /// ```
    pub async fn get_task_states(&self, execution_id: &ExecutionId) -> DagResult<Vec<TaskState>> {
        use crate::storage::Filter;

        let filter = Filter::eq("dag_execution_id", execution_id.to_string());
        let mut states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;
        states.sort_by(|a, b| a.task_name.cmp(&b.task_name));
        Ok(states)
    }

    // ========================================================================
    // Active Execution Protection
    // ========================================================================

    /// List all active DAG executions.
    ///
    /// Returns executions with status `Running` or `RollingBack` (i.e., not in
    /// a terminal state and actively making progress).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let active = scheduler.list_active().await?;
    /// for exec in &active {
    ///     println!("{} v{} - {}% complete",
    ///         exec.dag_name, exec.dag_version, exec.progress_percent);
    /// }
    /// ```
    pub async fn list_active(&self) -> DagResult<Vec<ActiveExecution>> {
        use crate::storage::Filter;

        // Find executions with active statuses (Running or RollingBack)
        let filter = Filter::or(vec![
            Filter::eq("status", "running"),
            Filter::eq("status", "rolling_back"),
        ]);

        let executions: Vec<DagExecution> = self
            .backend
            .query(DAG_EXECUTIONS_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        Ok(executions.into_iter().map(ActiveExecution::from).collect())
    }

    /// Check if a major version of a DAG can be safely removed.
    ///
    /// A version can be removed if there are no active executions using
    /// that major version. This prevents removing code that's still in use.
    ///
    /// # Arguments
    ///
    /// * `dag_name` - Name of the DAG to check
    /// * `major_version` - Major version number to check (e.g., 1 for "1.x")
    ///
    /// # Returns
    ///
    /// * `Ok(true)` - Safe to remove, no active executions
    /// * `Ok(false)` - Cannot remove, active executions exist
    ///
    /// # Example
    ///
    /// ```ignore
    /// if scheduler.can_remove_version("provision", 1).await? {
    ///     println!("Safe to remove provision v1.x");
    /// } else {
    ///     println!("Cannot remove - active executions exist");
    /// }
    /// ```
    pub async fn can_remove_version(&self, dag_name: &str, major_version: u64) -> DagResult<bool> {
        let active = self.list_active().await?;

        // Check if any active execution matches the dag_name and major version
        let has_active = active
            .iter()
            .any(|exec| exec.dag_name == dag_name && exec.major_version() == Some(major_version));

        Ok(!has_active)
    }

    /// Force an execution to the Failed state.
    ///
    /// This is used to unstick executions that are stuck in an active state
    /// (e.g., after a crash where the execution wasn't properly cleaned up).
    ///
    /// # Arguments
    ///
    /// * `execution_id` - The ID of the execution to force-fail
    ///
    /// # Returns
    ///
    /// The updated `DagExecution` with status set to `Failed`.
    ///
    /// # Errors
    ///
    /// * `ExecutionNotFound` - If the execution ID doesn't exist
    /// * `Storage` - If there's a storage backend error
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Force-fail a stuck execution
    /// let exec = scheduler.force_fail(&execution_id).await?;
    /// assert_eq!(exec.status, DagStatus::Failed);
    /// ```
    pub async fn force_fail(&self, execution_id: &ExecutionId) -> DagResult<DagExecution> {
        let mut execution = self
            .get_execution(execution_id)
            .await?
            .ok_or(SchedulerError::ExecutionNotFound(*execution_id))?;

        // Update status to Failed
        execution.status = DagStatus::Failed;
        execution.completed_at = Some(chrono::Utc::now());

        // Persist the update
        self.backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .map_err(SchedulerError::Storage)?;

        Ok(execution)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::InMemoryBackend;
    use crate::test_utils::{create_simple_dag, create_test_executor};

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

    // ========================================================================
    // Message Emission Tests
    // ========================================================================

    #[tokio::test]
    async fn test_send_task_message_no_sender() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let event = Event::TaskMessage {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "test".to_string(),
            attempt_id: Uuid::now_v7(),
            message_type: "progress".to_string(),
            payload: serde_json::json!({}),
            timestamp: chrono::Utc::now(),
        };

        // Without a message sender, should return false (no-op)
        assert!(!scheduler.send_task_message(event));
    }

    #[tokio::test]
    async fn test_send_task_message_success() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let (tx, mut rx) = mpsc::channel(10);
        let scheduler =
            Scheduler::new(backend, executor, SchedulerConfig::default()).with_message_sender(tx);

        let event = Event::TaskMessage {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "test".to_string(),
            attempt_id: Uuid::now_v7(),
            message_type: "progress".to_string(),
            payload: serde_json::json!({"percent": 50}),
            timestamp: chrono::Utc::now(),
        };

        assert!(scheduler.send_task_message(event));

        // Verify message was received
        let received = rx.try_recv().unwrap();
        match received {
            Event::TaskMessage { message_type, .. } => {
                assert_eq!(message_type, "progress");
            }
            _ => panic!("Expected TaskMessage"),
        }
    }

    #[tokio::test]
    async fn test_send_task_message_channel_closed() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let (tx, rx) = mpsc::channel(10);
        let scheduler =
            Scheduler::new(backend, executor, SchedulerConfig::default()).with_message_sender(tx);

        // Drop the receiver to close the channel
        drop(rx);

        let event = Event::TaskMessage {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "test".to_string(),
            attempt_id: Uuid::now_v7(),
            message_type: "progress".to_string(),
            payload: serde_json::json!({}),
            timestamp: chrono::Utc::now(),
        };

        // Should return false (channel closed)
        assert!(!scheduler.send_task_message(event));
    }

    #[tokio::test]
    async fn test_send_task_message_channel_full() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        // Create a channel with capacity 1
        let (tx, _rx) = mpsc::channel(1);
        let scheduler =
            Scheduler::new(backend, executor, SchedulerConfig::default()).with_message_sender(tx);

        let create_event = || Event::TaskMessage {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "test".to_string(),
            attempt_id: Uuid::now_v7(),
            message_type: "progress".to_string(),
            payload: serde_json::json!({}),
            timestamp: chrono::Utc::now(),
        };

        // First message should succeed
        assert!(scheduler.send_task_message(create_event()));

        // Second message should fail (channel full)
        assert!(!scheduler.send_task_message(create_event()));
    }

    #[tokio::test]
    async fn test_create_task_message() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let execution_id = Uuid::now_v7();
        let task_id = Uuid::now_v7();
        let attempt_id = Uuid::now_v7();

        let event = scheduler.create_task_message(
            execution_id,
            "my_dag",
            task_id,
            "my_task",
            attempt_id,
            "checkpoint",
            serde_json::json!({"step": 3}),
        );

        match event {
            Event::TaskMessage {
                execution_id: eid,
                dag_name,
                task_id: tid,
                task_name,
                message_type,
                payload,
                ..
            } => {
                assert_eq!(eid, execution_id);
                assert_eq!(dag_name, "my_dag");
                assert_eq!(tid, task_id);
                assert_eq!(task_name, "my_task");
                assert_eq!(message_type, "checkpoint");
                assert_eq!(payload, serde_json::json!({"step": 3}));
            }
            _ => panic!("Expected TaskMessage"),
        }
    }

    #[tokio::test]
    async fn test_emit_task_message() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let (tx, mut rx) = mpsc::channel(10);
        let scheduler =
            Scheduler::new(backend, executor, SchedulerConfig::default()).with_message_sender(tx);

        let execution_id = Uuid::now_v7();
        let task_id = Uuid::now_v7();
        let attempt_id = Uuid::now_v7();

        let sent = scheduler.emit_task_message(
            execution_id,
            "worker_dag",
            task_id,
            "worker_task",
            attempt_id,
            "status",
            serde_json::json!({"status": "running"}),
        );

        assert!(sent);

        // Verify the message was received correctly
        let received = rx.try_recv().unwrap();
        match received {
            Event::TaskMessage {
                dag_name,
                task_name,
                message_type,
                payload,
                ..
            } => {
                assert_eq!(dag_name, "worker_dag");
                assert_eq!(task_name, "worker_task");
                assert_eq!(message_type, "status");
                assert_eq!(payload, serde_json::json!({"status": "running"}));
            }
            _ => panic!("Expected TaskMessage"),
        }
    }

    #[tokio::test]
    async fn test_emit_task_message_no_sender() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let sent = scheduler.emit_task_message(
            Uuid::now_v7(),
            "test_dag",
            Uuid::now_v7(),
            "task",
            Uuid::now_v7(),
            "progress",
            serde_json::json!({}),
        );

        assert!(!sent);
    }

    // ========================================================================
    // Async Tests - Execution Methods
    // ========================================================================

    #[tokio::test]
    async fn test_schedule_creates_execution() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Verify execution was created
        let execution = scheduler.get_execution(&execution_id).await.unwrap();
        assert!(execution.is_some());

        let exec = execution.unwrap();
        assert_eq!(exec.dag_name, "simple");
        assert_eq!(exec.task_count, 3); // simple DAG has 3 tasks
        assert_eq!(exec.status, DagStatus::Pending);
    }

    #[tokio::test]
    async fn test_schedule_creates_task_states() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Verify task states were created
        let tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        assert_eq!(tasks.len(), 3); // simple DAG has A, B, C

        // All tasks should be pending
        for task in &tasks {
            assert_eq!(task.status, TaskStatus::Pending);
            assert_eq!(task.dag_execution_id, execution_id);
        }

        // Tasks should be sorted by name
        let names: Vec<_> = tasks.iter().map(|t| t.task_name.as_str()).collect();
        assert_eq!(names, vec!["A", "B", "C"]);
    }

    #[tokio::test]
    async fn test_get_execution_not_found() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let fake_id = Uuid::now_v7();
        let result = scheduler.get_execution(&fake_id).await.unwrap();

        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_get_task_states_empty_for_unknown_execution() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let fake_id = Uuid::now_v7();
        let tasks = scheduler.get_task_states(&fake_id).await.unwrap();

        assert!(tasks.is_empty());
    }

    // ========================================================================
    // Async Tests - Recovery Methods
    // ========================================================================

    #[tokio::test]
    async fn test_find_incomplete_empty() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert!(incomplete.is_empty());
    }

    #[tokio::test]
    async fn test_find_incomplete_finds_running() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule and manually set status to Running
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Update execution to Running status
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert_eq!(incomplete.len(), 1);
        assert_eq!(incomplete[0].id, execution_id);
    }

    #[tokio::test]
    async fn test_find_incomplete_ignores_pending() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule creates with Pending status
        let _execution_id = scheduler.schedule(&dag).await.unwrap();

        // Pending executions should not be found
        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert!(incomplete.is_empty());
    }

    #[tokio::test]
    async fn test_find_incomplete_ignores_completed() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule and manually set status to Completed
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Completed;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert!(incomplete.is_empty());
    }

    #[tokio::test]
    async fn test_find_incomplete_ignores_failed() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule and manually set status to Failed
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Failed;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert!(incomplete.is_empty());
    }

    #[tokio::test]
    async fn test_find_incomplete_multiple() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Create multiple executions with different states
        let id1 = scheduler.schedule(&dag).await.unwrap();
        let id2 = scheduler.schedule(&dag).await.unwrap();
        let id3 = scheduler.schedule(&dag).await.unwrap();

        // Set id1 and id3 to Running, id2 to Completed
        for (id, status) in [
            (id1, DagStatus::Running),
            (id2, DagStatus::Completed),
            (id3, DagStatus::Running),
        ] {
            let mut execution = scheduler.get_execution(&id).await.unwrap().unwrap();
            execution.status = status;
            scheduler
                .backend
                .set(
                    DAG_EXECUTIONS_COLLECTION,
                    &execution.id.to_string(),
                    &execution,
                )
                .await
                .unwrap();
        }

        let incomplete = scheduler.find_incomplete().await.unwrap();
        assert_eq!(incomplete.len(), 2);

        let ids: Vec<_> = incomplete.iter().map(|e| e.id).collect();
        assert!(ids.contains(&id1));
        assert!(ids.contains(&id3));
        assert!(!ids.contains(&id2));
    }

    #[tokio::test]
    async fn test_resume_not_found() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let fake_id = Uuid::now_v7();
        let result = scheduler.resume(&fake_id).await;

        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            SchedulerError::ExecutionNotFound(_)
        ));
    }

    #[tokio::test]
    async fn test_reset_interrupted_tasks() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Manually set one task to Running (simulating interrupted state)
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        tasks[0].status = TaskStatus::Running;
        tasks[0].started_at = Some(chrono::Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &tasks[0].storage_key(), &tasks[0])
            .await
            .unwrap();

        // Reset interrupted tasks
        scheduler
            .reset_interrupted_tasks(&execution_id)
            .await
            .unwrap();

        // Verify the task is now Pending
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let reset_task = tasks_after
            .iter()
            .find(|t| t.task_name == tasks[0].task_name)
            .unwrap();
        assert_eq!(reset_task.status, TaskStatus::Pending);
        assert!(reset_task.started_at.is_none());
    }

    #[tokio::test]
    async fn test_reset_interrupted_tasks_preserves_completed() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set one task to Completed, one to Running
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();

        // First task: Completed
        tasks[0].status = TaskStatus::Completed;
        tasks[0].result = Some(serde_json::json!({"done": true}));
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &tasks[0].storage_key(), &tasks[0])
            .await
            .unwrap();

        // Second task: Running (interrupted)
        tasks[1].status = TaskStatus::Running;
        tasks[1].started_at = Some(chrono::Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &tasks[1].storage_key(), &tasks[1])
            .await
            .unwrap();

        // Reset interrupted tasks
        scheduler
            .reset_interrupted_tasks(&execution_id)
            .await
            .unwrap();

        // Verify Completed task is preserved
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();

        let completed_task = tasks_after
            .iter()
            .find(|t| t.task_name == tasks[0].task_name)
            .unwrap();
        assert_eq!(completed_task.status, TaskStatus::Completed);
        assert!(completed_task.result.is_some());

        // Verify Running task is reset
        let reset_task = tasks_after
            .iter()
            .find(|t| t.task_name == tasks[1].task_name)
            .unwrap();
        assert_eq!(reset_task.status, TaskStatus::Pending);
    }

    #[tokio::test]
    async fn test_reset_interrupted_tasks_preserves_failed() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set one task to Failed
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        tasks[0].status = TaskStatus::Failed;
        tasks[0].error = Some("Connection refused".to_string());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &tasks[0].storage_key(), &tasks[0])
            .await
            .unwrap();

        // Reset interrupted tasks
        scheduler
            .reset_interrupted_tasks(&execution_id)
            .await
            .unwrap();

        // Verify Failed task is preserved (not reset)
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let failed_task = tasks_after
            .iter()
            .find(|t| t.task_name == tasks[0].task_name)
            .unwrap();
        assert_eq!(failed_task.status, TaskStatus::Failed);
        assert!(failed_task.error.is_some());
    }

    // ========================================================================
    // Active Execution Protection Tests
    // ========================================================================

    #[tokio::test]
    async fn test_list_active_empty() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let active = scheduler.list_active().await.unwrap();
        assert!(active.is_empty());
    }

    #[tokio::test]
    async fn test_list_active_finds_running() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set status to Running
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let active = scheduler.list_active().await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].id, execution_id);
        assert_eq!(active[0].status, DagStatus::Running);
    }

    #[tokio::test]
    async fn test_list_active_finds_rolling_back() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set status to RollingBack
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::RollingBack;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let active = scheduler.list_active().await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].status, DagStatus::RollingBack);
    }

    #[tokio::test]
    async fn test_list_active_ignores_terminal_states() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Create executions with various statuses
        let id1 = scheduler.schedule(&dag).await.unwrap();
        let id2 = scheduler.schedule(&dag).await.unwrap();
        let id3 = scheduler.schedule(&dag).await.unwrap();

        // Set id1 to Completed, id2 to Failed, id3 to RolledBack
        for (id, status) in [
            (id1, DagStatus::Completed),
            (id2, DagStatus::Failed),
            (id3, DagStatus::RolledBack),
        ] {
            let mut execution = scheduler.get_execution(&id).await.unwrap().unwrap();
            execution.status = status;
            scheduler
                .backend
                .set(
                    DAG_EXECUTIONS_COLLECTION,
                    &execution.id.to_string(),
                    &execution,
                )
                .await
                .unwrap();
        }

        let active = scheduler.list_active().await.unwrap();
        assert!(active.is_empty());
    }

    #[tokio::test]
    async fn test_list_active_ignores_pending() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Pending executions should not be listed as active
        let _execution_id = scheduler.schedule(&dag).await.unwrap();

        let active = scheduler.list_active().await.unwrap();
        assert!(active.is_empty());
    }

    #[tokio::test]
    async fn test_can_remove_version_no_active_executions() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        // No active executions, should be safe to remove
        let can_remove = scheduler.can_remove_version("provision", 1).await.unwrap();
        assert!(can_remove);
    }

    #[tokio::test]
    async fn test_can_remove_version_with_active_execution() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag(); // version is "1.0"

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set status to Running
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Cannot remove version 1 for "simple" dag (active execution exists)
        let can_remove = scheduler.can_remove_version("simple", 1).await.unwrap();
        assert!(!can_remove);
    }

    #[tokio::test]
    async fn test_can_remove_version_different_dag() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag(); // dag_name is "simple"

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set status to Running
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Can remove "provision" dag - no active executions for that dag
        let can_remove = scheduler.can_remove_version("provision", 1).await.unwrap();
        assert!(can_remove);
    }

    #[tokio::test]
    async fn test_can_remove_version_different_major_version() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag(); // version is "1.0"

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set status to Running
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Can remove version 2 for "simple" - no active executions for that version
        let can_remove = scheduler.can_remove_version("simple", 2).await.unwrap();
        assert!(can_remove);
    }

    #[tokio::test]
    async fn test_force_fail_success() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set to Running first
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Force fail
        let result = scheduler.force_fail(&execution_id).await.unwrap();
        assert_eq!(result.status, DagStatus::Failed);
        assert!(result.completed_at.is_some());

        // Verify persisted
        let persisted = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.status, DagStatus::Failed);
    }

    #[tokio::test]
    async fn test_force_fail_not_found() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let fake_id = Uuid::now_v7();
        let result = scheduler.force_fail(&fake_id).await;

        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            SchedulerError::ExecutionNotFound(_)
        ));
    }

    #[tokio::test]
    async fn test_force_fail_removes_from_active() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set to Running
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Verify it's active
        let active = scheduler.list_active().await.unwrap();
        assert_eq!(active.len(), 1);

        // Force fail
        scheduler.force_fail(&execution_id).await.unwrap();

        // Verify it's no longer active
        let active = scheduler.list_active().await.unwrap();
        assert!(active.is_empty());
    }

    // ========================================================================
    // Event Processing Tests
    // ========================================================================

    #[tokio::test]
    async fn test_handle_task_completed_updates_state() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule DAG to create task states
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set task A to Running (simulating it was started)
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();
        task_a.status = TaskStatus::Running;
        task_a.started_at = Some(chrono::Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Simulate receiving a TaskCompleted event
        let result = serde_json::json!({"output": "success"});
        scheduler
            .handle_task_completed(execution_id, "A", result.clone())
            .await
            .unwrap();

        // Verify task state is now Completed
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a_after = tasks_after.iter().find(|t| t.task_name == "A").unwrap();
        assert_eq!(task_a_after.status, TaskStatus::Completed);
        assert_eq!(task_a_after.result, Some(result));
        assert!(task_a_after.completed_at.is_some());
    }

    #[tokio::test]
    async fn test_handle_task_failed_updates_state() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Schedule DAG to create task states
        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set task A to Running (simulating it was started)
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();
        task_a.status = TaskStatus::Running;
        task_a.started_at = Some(chrono::Utc::now());
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Simulate receiving a TaskFailed event (final failure after 3 attempts)
        scheduler
            .handle_task_failed(execution_id, "A", "connection refused".to_string(), 3)
            .await
            .unwrap();

        // Verify task state is now Failed
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a_after = tasks_after.iter().find(|t| t.task_name == "A").unwrap();
        assert_eq!(task_a_after.status, TaskStatus::Failed);
        assert_eq!(task_a_after.error, Some("connection refused".to_string()));
        assert_eq!(task_a_after.current_attempt, 3);
        assert!(task_a_after.completed_at.is_some());
    }

    #[tokio::test]
    async fn test_handle_task_completed_nonexistent_task() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Handle completion for a task that doesn't exist - should not error
        let result = scheduler
            .handle_task_completed(execution_id, "NonExistent", serde_json::json!({}))
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_process_events_returns_zero_when_empty() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        // Process events with no events in queue
        let count = scheduler.process_events().await.unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn test_handle_task_completed_preserves_other_tasks() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag(); // Has tasks A, B, C

        let execution_id = scheduler.schedule(&dag).await.unwrap();

        // Set task A to Running
        let mut tasks = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_a = tasks.iter_mut().find(|t| t.task_name == "A").unwrap();
        task_a.status = TaskStatus::Running;
        scheduler
            .backend
            .set(TASK_STATES_COLLECTION, &task_a.storage_key(), task_a)
            .await
            .unwrap();

        // Complete task A
        scheduler
            .handle_task_completed(execution_id, "A", serde_json::json!({}))
            .await
            .unwrap();

        // Verify B and C are still Pending
        let tasks_after = scheduler.get_task_states(&execution_id).await.unwrap();
        let task_b = tasks_after.iter().find(|t| t.task_name == "B").unwrap();
        let task_c = tasks_after.iter().find(|t| t.task_name == "C").unwrap();
        assert_eq!(task_b.status, TaskStatus::Pending);
        assert_eq!(task_c.status, TaskStatus::Pending);
    }
}
