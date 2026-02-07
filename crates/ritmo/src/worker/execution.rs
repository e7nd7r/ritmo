//! Worker abstraction for task execution.
//!
//! The Worker struct encapsulates task execution logic. It's used by both
//! LocalExecutor (in-process) and K8sExecutor (in K8s Jobs).
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │                    Worker<T: ClientTransport>                │
//! │  ┌─────────────────────────────────────────────────────────┐│
//! │  │  transport: T (ClientTransport)                         ││
//! │  │  registry: Arc<DagRegistry>                             ││
//! │  └─────────────────────────────────────────────────────────┘│
//! │                           │                                  │
//! │                     run_once()                               │
//! │                           │                                  │
//! │           ┌───────────────┼───────────────┐                  │
//! │           ▼               ▼               ▼                  │
//! │      Look up task    Execute task    Send result             │
//! │      in registry     with payload    via transport           │
//! └─────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::worker::Worker;
//! use pergamini_orchestrator::transport::WebSocketClientTransport;
//! use pergamini_orchestrator::registry::DagRegistry;
//!
//! let transport = WebSocketClientTransport::connect("ws://executor:8080", worker_id).await?;
//! let registry = Arc::new(DagRegistry::new());
//! let worker = Worker::new(transport, registry);
//!
//! // One-shot execution (K8s Jobs)
//! let result = worker.run_once("my_dag", "task_name", task_id, execution_id, payload).await?;
//!
//! // Continuous mode (long-running workers)
//! worker.run().await?;
//! ```

use std::sync::Arc;

use chrono::Utc;
use futures::StreamExt;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn, Instrument};
use uuid::Uuid;

use super::state::{WorkerConfig, WorkerMode, WorkerState, WorkerStateError, WorkerTaskContext};
use crate::events::{AckError, AcknowledgedEvent, Event, EventSender};
use crate::registry::DagRegistry;
use crate::transport::{ClientTransport, EventStream};
use crate::ExecutionContext;

/// Errors that can occur during worker operations.
#[derive(Debug, Error)]
pub enum WorkerError {
    /// The specified DAG was not found in the registry.
    #[error("DAG not found: {dag_name}")]
    DagNotFound { dag_name: String },

    /// The specified task was not found in the DAG.
    #[error("task not found: {task_name} in DAG {dag_name}")]
    TaskNotFound { dag_name: String, task_name: String },

    /// Failed to build the DAG from the payload.
    #[error("failed to build DAG: {0}")]
    DagBuildFailed(String),

    /// The task execution failed.
    #[error("task execution failed: {0}")]
    TaskFailed(String),

    /// Failed to send event via transport.
    #[error("transport error: {0}")]
    TransportError(String),

    /// Acknowledgment failed after retries.
    #[error("ack failed: {0}")]
    AckFailed(AckError),

    /// Acknowledgment timed out after retries.
    #[error("ack timed out after {retries} retries")]
    AckTimeout { retries: u32 },
}

impl From<WorkerStateError> for WorkerError {
    fn from(error: WorkerStateError) -> Self {
        match error {
            WorkerStateError::TaskNotFound {
                dag_name,
                task_name,
            } => WorkerError::TaskNotFound {
                dag_name,
                task_name,
            },
            WorkerStateError::TransportError(msg) => WorkerError::TransportError(msg),
            WorkerStateError::AckFailed(e) => WorkerError::AckFailed(e),
            WorkerStateError::AckTimeout => WorkerError::AckTimeout { retries: 0 },
            WorkerStateError::TaskExecutionFailed(msg) => WorkerError::TaskFailed(msg),
        }
    }
}

/// Worker executes tasks and reports results via transport.
///
/// The Worker is generic over the transport type, allowing it to work
/// with different communication backends (WebSocket, channels, etc.).
///
/// # Type Parameters
///
/// * `T` - The transport type implementing `ClientTransport`
/// * `S` - The worker state type for `Dep<T>` extraction (defaults to `()`)
///
/// # Usage Modes
///
/// - **One-shot mode**: Use `run_once()` for K8s Jobs that execute a single task
/// - **Continuous mode**: Use `run()` for long-running workers that process multiple tasks
///
/// # Acknowledgment Flow
///
/// When `config.ack_timeout` is set, the Worker waits for acknowledgment from the
/// Scheduler after sending lifecycle events (TaskStarted, TaskCompleted, TaskFailed).
/// This ensures the Scheduler has persisted the event before the Worker proceeds.
///
/// # Worker State
///
/// Workers can optionally carry infrastructure state (database pools, cloud providers, etc.)
/// that tasks can access via `Dep<T>` extractors. Use `Worker::with_state()` to create
/// a worker with state.
pub struct Worker<T: ClientTransport, S = ()> {
    /// Transport for communicating with the Executor.
    transport: T,

    /// Registry containing task definitions for lookup.
    registry: Arc<DagRegistry>,

    /// Configuration for ack waiting and retries.
    config: WorkerConfig,

    /// Infrastructure state for `Dep<T>` extraction.
    ///
    /// When present, this state is passed to task factories via `ExecutionContext`,
    /// allowing tasks to extract dependencies using `Dep<T>` parameters.
    state: Option<Arc<S>>,
}

impl<T: ClientTransport> Worker<T, ()> {
    /// Create a new Worker with the given transport and registry.
    ///
    /// Uses default WorkerConfig (no ack waiting) and no worker state.
    ///
    /// # Arguments
    ///
    /// * `transport` - The transport for communicating with the Executor
    /// * `registry` - The registry containing task definitions
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Basic worker
    /// let worker = Worker::new(transport, Arc::new(registry));
    ///
    /// // With config
    /// let worker = Worker::new(transport, Arc::new(registry))
    ///     .with_config(config);
    ///
    /// // With state for Dep<T> extraction
    /// let worker = Worker::new(transport, Arc::new(registry))
    ///     .with_state(my_state);
    ///
    /// // With both
    /// let worker = Worker::new(transport, Arc::new(registry))
    ///     .with_config(config)
    ///     .with_state(my_state);
    /// ```
    pub fn new(transport: T, registry: Arc<DagRegistry>) -> Self {
        Self {
            transport,
            registry,
            config: WorkerConfig::default(),
            state: None,
        }
    }

    /// Add infrastructure state for `Dep<T>` extraction.
    ///
    /// The state is made available to task factories via `ExecutionContext.worker_state`,
    /// allowing tasks to extract dependencies using `Dep<T>` parameters.
    ///
    /// # Arguments
    ///
    /// * `state` - Infrastructure state (e.g., database pools, cloud providers)
    ///
    /// # Example
    ///
    /// ```ignore
    /// #[derive(Clone)]
    /// struct MyWorkerState {
    ///     db: DbPool,
    ///     cloud: CloudProvider,
    /// }
    ///
    /// let state = MyWorkerState { db, cloud };
    /// let worker = Worker::new(transport, registry)
    ///     .with_state(state);
    /// ```
    pub fn with_state<S: Send + Sync + 'static>(self, state: S) -> Worker<T, S> {
        Worker {
            transport: self.transport,
            registry: self.registry,
            config: self.config,
            state: Some(Arc::new(state)),
        }
    }
}

impl<T: ClientTransport, S: Send + Sync + 'static> Worker<T, S> {
    /// Set custom configuration for ack waiting and retries.
    ///
    /// # Arguments
    ///
    /// * `config` - Configuration for ack waiting and retries
    ///
    /// # Example
    ///
    /// ```ignore
    /// use std::time::Duration;
    /// let config = WorkerConfig::default()
    ///     .with_ack_timeout(Duration::from_secs(10));
    /// let worker = Worker::new(transport, registry)
    ///     .with_config(config);
    /// ```
    pub fn with_config(mut self, config: WorkerConfig) -> Self {
        self.config = config;
        self
    }

    /// Get a reference to the transport.
    pub fn transport(&self) -> &T {
        &self.transport
    }

    /// Get a reference to the registry.
    pub fn registry(&self) -> &DagRegistry {
        &self.registry
    }

    /// Get a reference to the worker configuration.
    pub fn config(&self) -> &WorkerConfig {
        &self.config
    }

    /// Wait for acknowledgment of an event with retry and timeout.
    ///
    /// This method implements the ack waiting logic with exponential backoff.
    /// It waits for an EventAck with a matching request_id from the transport.
    ///
    /// # Arguments
    ///
    /// * `request_id` - The request_id to wait for
    /// * `event_stream` - The event stream to receive acks from
    ///
    /// # Returns
    ///
    /// * `Ok(())` - Ack received successfully
    /// * `Err(WorkerError::AckFailed)` - Ack received but with error
    /// * `Err(WorkerError::AckTimeout)` - Timed out waiting for ack
    ///
    /// # Note
    ///
    /// This requires the Executor and Scheduler to be configured to send acks.
    /// Without that setup, this method will timeout.
    #[allow(dead_code)]
    async fn wait_for_ack(
        &self,
        request_id: Uuid,
        event_stream: &mut (dyn futures::Stream<Item = Result<Event, crate::transport::TransportError>>
                  + Send
                  + Unpin),
    ) -> Result<(), WorkerError> {
        let max_retries = self.config.ack_max_retries;

        for retry in 0..=max_retries {
            let timeout = self.config.ack_timeout;

            tokio::select! {
                // Wait for ack event from transport
                maybe_event = event_stream.next() => {
                    match maybe_event {
                        Some(Ok(Event::EventAck { request_id: ack_id, result, .. }))
                            if ack_id == request_id =>
                        {
                            return result.map_err(WorkerError::AckFailed);
                        }
                        Some(Ok(_)) => {
                            // Other event, keep waiting (recursive call or loop)
                            continue;
                        }
                        Some(Err(e)) => {
                            return Err(WorkerError::TransportError(e.to_string()));
                        }
                        None => {
                            return Err(WorkerError::TransportError("event stream ended".to_string()));
                        }
                    }
                }

                // Timeout - apply backoff and retry
                _ = tokio::time::sleep(timeout) => {
                    if retry < max_retries {
                        let backoff = self.config.calculate_backoff(retry);
                        tokio::time::sleep(backoff).await;
                        // Continue to next retry iteration
                    }
                }
            }
        }

        Err(WorkerError::AckTimeout {
            retries: max_retries,
        })
    }

    /// Execute a single task and return its result.
    ///
    /// This method is designed for one-shot execution mode, typically used
    /// by K8s Jobs that execute a single task and exit.
    ///
    /// # Arguments
    ///
    /// * `dag_name` - Name of the DAG containing the task
    /// * `task_name` - Name of the task to execute
    /// * `task_id` - Unique ID for this task execution
    /// * `execution_id` - ID of the overall DAG execution
    /// * `payload` - Input payload for the task
    ///
    /// # Returns
    ///
    /// Returns the task result on success, or a `WorkerError` on failure.
    ///
    /// # Events
    ///
    /// Emits the following events via the transport:
    /// - `TaskStarted` before execution begins
    /// - `TaskCompleted` on success
    /// - `TaskFailed` on failure
    ///
    /// # Example
    ///
    /// ```ignore
    /// let result = worker.run_once(
    ///     "provision",
    ///     "create_database",
    ///     task_id,
    ///     execution_id,
    ///     json!({"tenant_id": "123"}),
    /// ).await?;
    /// ```
    #[allow(clippy::too_many_arguments)]
    pub async fn run_once(
        &self,
        dag_name: &str,
        task_name: &str,
        task_id: Uuid,
        execution_id: Uuid,
        attempt_id: Uuid,
        attempt: u32,
        max_attempts: u32,
        timeout_secs: u64,
        payload: serde_json::Value,
    ) -> Result<serde_json::Value, WorkerError> {
        // Delegate to shared implementation
        // The attempt_id, attempt, and max_attempts are passed from the Scheduler
        // via the Executor to ensure consistency across the execution chain
        self.execute_assigned_task(
            dag_name,
            task_name,
            task_id,
            execution_id,
            attempt_id,
            attempt,
            max_attempts,
            timeout_secs,
            payload,
        )
        .await
    }

    /// Run the worker using a state machine pattern.
    ///
    /// This method processes tasks through explicit state transitions:
    /// `Idle → Resolving → SendingStarted → AwaitingStartedAck → Executing →
    /// SendingCompleted/Failed → AwaitingResultAck → Done`
    ///
    /// # Modes
    ///
    /// - **Continuous**: After `Done`, returns to `Idle` for next task
    /// - **OneShot**: After `Done`, terminates
    ///
    /// # Acknowledgment Flow
    ///
    /// The worker waits for acks from the Scheduler after sending events.
    /// If ack times out, it retries sending with exponential backoff.
    ///
    /// # Returns
    ///
    /// Returns `Ok(())` when:
    /// - Transport connection closes (Continuous mode)
    /// - Task completes (OneShot mode)
    ///
    /// Returns `Err(WorkerError)` on unrecoverable errors.
    pub async fn run(&self) -> Result<(), WorkerError> {
        let mut stream = self
            .transport
            .recv()
            .await
            .map_err(|e| WorkerError::TransportError(e.to_string()))?;

        let mut state = WorkerState::Idle;

        loop {
            state = match state {
                WorkerState::Idle => self.handle_idle(&mut stream).await?,

                WorkerState::Resolving { context } => self.handle_resolving(context)?,

                WorkerState::SendingStarted {
                    context,
                    send_retry_count,
                } => {
                    self.handle_sending_started(context, send_retry_count)
                        .await?
                }

                WorkerState::AwaitingStartedAck {
                    context,
                    send_retry_count,
                } => {
                    self.handle_awaiting_started_ack(&mut stream, context, send_retry_count)
                        .await?
                }

                WorkerState::Executing { context } => {
                    self.handle_executing(context, &mut stream).await
                }

                WorkerState::SendingCompleted {
                    context,
                    result,
                    send_retry_count,
                } => {
                    self.handle_sending_completed(context, result, send_retry_count)
                        .await?
                }

                WorkerState::SendingFailed {
                    context,
                    error,
                    send_retry_count,
                } => {
                    self.handle_sending_failed(context, error, send_retry_count)
                        .await?
                }

                WorkerState::SendingTimedOut {
                    context,
                    timeout_secs,
                    send_retry_count,
                } => {
                    self.handle_sending_timed_out(context, timeout_secs, send_retry_count)
                        .await?
                }

                WorkerState::AwaitingResultAck {
                    context,
                    send_retry_count,
                } => {
                    self.handle_awaiting_result_ack(&mut stream, context, send_retry_count)
                        .await?
                }

                WorkerState::Done => {
                    if self.config.mode == WorkerMode::OneShot {
                        return Ok(());
                    }
                    // Continuous mode: go back to Idle for next task
                    WorkerState::Idle
                }

                WorkerState::Terminated => {
                    return Ok(());
                }

                WorkerState::Error { error } => {
                    return Err(error.into());
                }
            };
        }
    }

    // ========================================================================
    // State Handlers
    // ========================================================================

    /// Handle Idle state: wait for TaskAssignment event.
    async fn handle_idle(&self, stream: &mut EventStream) -> Result<WorkerState, WorkerError> {
        while let Some(result) = stream.next().await {
            match result {
                Ok(Event::TaskAssignment {
                    execution_id,
                    dag_name,
                    task_id,
                    task_name,
                    attempt_id,
                    attempt,
                    max_attempts,
                    timeout_secs,
                    payload,
                    ..
                }) => {
                    let context = WorkerTaskContext {
                        execution_id,
                        dag_name,
                        task_id,
                        task_name,
                        attempt_id,
                        attempt,
                        max_attempts,
                        timeout_secs,
                        payload,
                        current_request_id: Uuid::now_v7(),
                    };
                    return Ok(WorkerState::Resolving { context });
                }
                Ok(_) => {
                    // Ignore non-assignment events in Idle state
                    continue;
                }
                Err(e) => {
                    // Log but continue - stream may recover
                    warn!(error = %e, "worker transport error in idle");
                    continue;
                }
            }
        }

        // Stream ended - transport closed
        Ok(WorkerState::Terminated)
    }

    /// Handle Resolving state: look up task in registry.
    fn handle_resolving(&self, context: WorkerTaskContext) -> Result<WorkerState, WorkerError> {
        // Verify DAG exists in registry
        let dag_def = self.registry.get_latest(&context.dag_name);

        if dag_def.is_none() {
            return Ok(WorkerState::Error {
                error: WorkerStateError::TaskNotFound {
                    dag_name: context.dag_name.clone(),
                    task_name: context.task_name.clone(),
                },
            });
        }

        // Move to sending TaskStarted
        Ok(WorkerState::SendingStarted {
            context,
            send_retry_count: 0,
        })
    }

    /// Handle SendingStarted state: send TaskStarted event.
    async fn handle_sending_started(
        &self,
        mut context: WorkerTaskContext,
        send_retry_count: u32,
    ) -> Result<WorkerState, WorkerError> {
        // Generate new request_id for this send attempt
        context.current_request_id = Uuid::now_v7();

        let event = Event::TaskStarted {
            execution_id: context.execution_id,
            dag_name: context.dag_name.clone(),
            task_id: context.task_id,
            task_name: context.task_name.clone(),
            attempt_id: context.attempt_id,
            request_id: context.current_request_id,
            attempt: context.attempt,
            max_attempts: context.max_attempts,
            payload: context.payload.clone(),
            timestamp: Utc::now(),
        };

        match self.transport.send(event).await {
            Ok(()) => Ok(WorkerState::AwaitingStartedAck {
                context,
                send_retry_count,
            }),
            Err(e) => {
                if send_retry_count < self.config.ack_max_retries {
                    // Retry after backoff
                    let backoff = self.config.calculate_backoff(send_retry_count);
                    tokio::time::sleep(backoff).await;
                    Ok(WorkerState::SendingStarted {
                        context,
                        send_retry_count: send_retry_count + 1,
                    })
                } else {
                    Ok(WorkerState::Error {
                        error: WorkerStateError::TransportError(e.to_string()),
                    })
                }
            }
        }
    }

    /// Handle AwaitingStartedAck state: wait for ack with timeout.
    async fn handle_awaiting_started_ack(
        &self,
        stream: &mut EventStream,
        context: WorkerTaskContext,
        send_retry_count: u32,
    ) -> Result<WorkerState, WorkerError> {
        let timeout = self.config.ack_timeout;

        tokio::select! {
            maybe_event = stream.next() => {
                match maybe_event {
                    Some(Ok(Event::EventAck { request_id, result, .. }))
                        if request_id == context.current_request_id =>
                    {
                        match result {
                            Ok(()) => Ok(WorkerState::Executing { context }),
                            Err(e) => Ok(WorkerState::Error {
                                error: WorkerStateError::AckFailed(e),
                            }),
                        }
                    }
                    Some(Ok(_)) => {
                        // Other event - keep waiting (re-enter this state)
                        Ok(WorkerState::AwaitingStartedAck { context, send_retry_count })
                    }
                    Some(Err(e)) => {
                        Ok(WorkerState::Error {
                            error: WorkerStateError::TransportError(e.to_string()),
                        })
                    }
                    None => {
                        // Stream ended
                        Ok(WorkerState::Terminated)
                    }
                }
            }
            _ = tokio::time::sleep(timeout) => {
                // Timeout - retry sending
                if send_retry_count < self.config.ack_max_retries {
                    let backoff = self.config.calculate_backoff(send_retry_count);
                    tokio::time::sleep(backoff).await;
                    Ok(WorkerState::SendingStarted {
                        context,
                        send_retry_count: send_retry_count + 1,
                    })
                } else {
                    Ok(WorkerState::Error {
                        error: WorkerStateError::AckTimeout,
                    })
                }
            }
        }
    }

    /// Handle Executing state: run the task with cancellation support.
    ///
    /// Uses `tokio::select!` to race task execution against cancellation events
    /// from the transport. If a `TaskCancel` event is received, the internal
    /// `CancellationToken` is signalled, which the task can check via
    /// `TaskContext::is_cancelled()`.
    async fn handle_executing(
        &self,
        context: WorkerTaskContext,
        stream: &mut EventStream,
    ) -> WorkerState {
        // Build DAG and find task definition
        let dag_def = match self.registry.get_latest(&context.dag_name) {
            Some(def) => def,
            None => {
                return WorkerState::Error {
                    error: WorkerStateError::TaskNotFound {
                        dag_name: context.dag_name.clone(),
                        task_name: context.task_name.clone(),
                    },
                }
            }
        };

        let dag = match dag_def.builder.build(&context.payload) {
            Ok(dag) => dag,
            Err(e) => {
                return WorkerState::SendingFailed {
                    context,
                    error: format!("Failed to build DAG: {}", e),
                    send_retry_count: 0,
                }
            }
        };

        let task_def = match dag.task_by_name(&context.task_name) {
            Some(task_def) => task_def,
            None => {
                return WorkerState::Error {
                    error: WorkerStateError::TaskNotFound {
                        dag_name: context.dag_name.clone(),
                        task_name: context.task_name.clone(),
                    },
                }
            }
        };

        // Create cancellation token for cooperative cancellation
        let cancellation_token = CancellationToken::new();

        // Create event sender for task messages
        let (tx, mut _rx) = mpsc::channel::<AcknowledgedEvent>(16);
        let event_sender = EventSender::new(
            context.execution_id,
            &context.dag_name,
            context.task_id,
            &context.task_name,
            context.attempt_id,
            context.payload.clone(),
            tx,
        );

        // Create ExecutionContext with all runtime information
        let execution_ctx = ExecutionContext {
            execution_id: context.execution_id,
            dag_name: context.dag_name.clone(),
            dag_version: dag.version.clone(),
            task_name: context.task_name.clone(),
            attempt: context.attempt,
            max_attempts: context.max_attempts,
            events: event_sender,
            input: context.payload.clone(),
            cancellation_token: cancellation_token.clone(),
            worker_state: self
                .state
                .clone()
                .map(|s| s as std::sync::Arc<dyn std::any::Any + Send + Sync>),
        };

        // Get timeout duration from context (already resolved by Scheduler)
        let timeout_secs = context.timeout_secs;
        let timeout_duration = std::time::Duration::from_secs(timeout_secs);

        // Execute the task, racing against timeout and cancellation events from transport
        tokio::select! {
            // Task execution with timeout
            result = tokio::time::timeout(timeout_duration, task_def.execute(execution_ctx)) => {
                match result {
                    Ok(Ok(output)) => WorkerState::SendingCompleted {
                        context,
                        result: output,
                        send_retry_count: 0,
                    },
                    Ok(Err(e)) => WorkerState::SendingFailed {
                        context,
                        error: e.to_string(),
                        send_retry_count: 0,
                    },
                    Err(_elapsed) => {
                        // Task timed out - signal cooperative cancellation
                        cancellation_token.cancel();
                        WorkerState::SendingTimedOut {
                            context,
                            timeout_secs,
                            send_retry_count: 0,
                        }
                    }
                }
            }

            // Listen for cancellation signal from transport
            maybe_event = stream.next() => {
                match maybe_event {
                    Some(Ok(Event::TaskCancel { task_id, reason, .. }))
                        if task_id == context.task_id =>
                    {
                        // Signal cooperative cancellation
                        cancellation_token.cancel();

                        // Return failure with cancellation reason
                        WorkerState::SendingFailed {
                            context,
                            error: format!("task cancelled: {}", reason),
                            send_retry_count: 0,
                        }
                    }
                    Some(Ok(_other)) => {
                        // Other event received during execution - ignore and continue
                        WorkerState::Executing { context }
                    }
                    Some(Err(e)) => {
                        // Transport error
                        WorkerState::Error {
                            error: WorkerStateError::TransportError(e.to_string()),
                        }
                    }
                    None => {
                        // Stream closed during execution
                        WorkerState::Terminated
                    }
                }
            }
        }
    }

    /// Handle SendingCompleted state: send TaskCompleted event.
    async fn handle_sending_completed(
        &self,
        mut context: WorkerTaskContext,
        result: serde_json::Value,
        send_retry_count: u32,
    ) -> Result<WorkerState, WorkerError> {
        context.current_request_id = Uuid::now_v7();

        let event = Event::TaskCompleted {
            execution_id: context.execution_id,
            dag_name: context.dag_name.clone(),
            task_id: context.task_id,
            task_name: context.task_name.clone(),
            attempt_id: context.attempt_id,
            request_id: context.current_request_id,
            attempt: context.attempt,
            result: result.clone(),
            payload: context.payload.clone(),
            timestamp: Utc::now(),
        };

        match self.transport.send(event).await {
            Ok(()) => Ok(WorkerState::AwaitingResultAck {
                context,
                send_retry_count,
            }),
            Err(e) => {
                if send_retry_count < self.config.ack_max_retries {
                    let backoff = self.config.calculate_backoff(send_retry_count);
                    tokio::time::sleep(backoff).await;
                    Ok(WorkerState::SendingCompleted {
                        context,
                        result,
                        send_retry_count: send_retry_count + 1,
                    })
                } else {
                    Ok(WorkerState::Error {
                        error: WorkerStateError::TransportError(e.to_string()),
                    })
                }
            }
        }
    }

    /// Handle SendingFailed state: send TaskFailed event.
    async fn handle_sending_failed(
        &self,
        mut context: WorkerTaskContext,
        error: String,
        send_retry_count: u32,
    ) -> Result<WorkerState, WorkerError> {
        context.current_request_id = Uuid::now_v7();

        let event = Event::TaskFailed {
            execution_id: context.execution_id,
            dag_name: context.dag_name.clone(),
            task_id: context.task_id,
            task_name: context.task_name.clone(),
            attempt_id: context.attempt_id,
            request_id: context.current_request_id,
            error: error.clone(),
            attempt: context.attempt,
            max_attempts: context.max_attempts,
            payload: context.payload.clone(),
            timestamp: Utc::now(),
        };

        match self.transport.send(event).await {
            Ok(()) => Ok(WorkerState::AwaitingResultAck {
                context,
                send_retry_count,
            }),
            Err(e) => {
                if send_retry_count < self.config.ack_max_retries {
                    let backoff = self.config.calculate_backoff(send_retry_count);
                    tokio::time::sleep(backoff).await;
                    Ok(WorkerState::SendingFailed {
                        context,
                        error,
                        send_retry_count: send_retry_count + 1,
                    })
                } else {
                    Ok(WorkerState::Error {
                        error: WorkerStateError::TransportError(e.to_string()),
                    })
                }
            }
        }
    }

    /// Handle SendingTimedOut state: send TaskTimedOut event.
    async fn handle_sending_timed_out(
        &self,
        mut context: WorkerTaskContext,
        timeout_secs: u64,
        send_retry_count: u32,
    ) -> Result<WorkerState, WorkerError> {
        context.current_request_id = Uuid::now_v7();

        let event = Event::TaskTimedOut {
            execution_id: context.execution_id,
            dag_name: context.dag_name.clone(),
            task_id: context.task_id,
            task_name: context.task_name.clone(),
            attempt_id: context.attempt_id,
            request_id: context.current_request_id,
            timeout_secs,
            attempt: context.attempt,
            max_attempts: context.max_attempts,
            payload: context.payload.clone(),
            timestamp: Utc::now(),
        };

        match self.transport.send(event).await {
            Ok(()) => Ok(WorkerState::AwaitingResultAck {
                context,
                send_retry_count,
            }),
            Err(e) => {
                if send_retry_count < self.config.ack_max_retries {
                    let backoff = self.config.calculate_backoff(send_retry_count);
                    tokio::time::sleep(backoff).await;
                    Ok(WorkerState::SendingTimedOut {
                        context,
                        timeout_secs,
                        send_retry_count: send_retry_count + 1,
                    })
                } else {
                    Ok(WorkerState::Error {
                        error: WorkerStateError::TransportError(e.to_string()),
                    })
                }
            }
        }
    }

    /// Handle AwaitingResultAck state: wait for ack of completed/failed/timed out event.
    async fn handle_awaiting_result_ack(
        &self,
        stream: &mut EventStream,
        context: WorkerTaskContext,
        send_retry_count: u32,
    ) -> Result<WorkerState, WorkerError> {
        let timeout = self.config.ack_timeout;

        tokio::select! {
            maybe_event = stream.next() => {
                match maybe_event {
                    Some(Ok(Event::EventAck { request_id, result, .. }))
                        if request_id == context.current_request_id =>
                    {
                        match result {
                            Ok(()) => Ok(WorkerState::Done),
                            Err(e) => Ok(WorkerState::Error {
                                error: WorkerStateError::AckFailed(e),
                            }),
                        }
                    }
                    Some(Ok(_)) => {
                        // Other event - keep waiting
                        Ok(WorkerState::AwaitingResultAck { context, send_retry_count })
                    }
                    Some(Err(e)) => {
                        Ok(WorkerState::Error {
                            error: WorkerStateError::TransportError(e.to_string()),
                        })
                    }
                    None => {
                        // Stream ended
                        Ok(WorkerState::Terminated)
                    }
                }
            }
            _ = tokio::time::sleep(timeout) => {
                // Timeout - we don't re-send result events, just error out
                // (The Scheduler already received it, just ack failed)
                if send_retry_count < self.config.ack_max_retries {
                    // Re-enter awaiting state with incremented retry count
                    Ok(WorkerState::AwaitingResultAck {
                        context,
                        send_retry_count: send_retry_count + 1,
                    })
                } else {
                    Ok(WorkerState::Error {
                        error: WorkerStateError::AckTimeout,
                    })
                }
            }
        }
    }

    /// Execute an assigned task and emit appropriate events.
    ///
    /// This is the internal implementation shared between `run_once` and `run`.
    #[allow(clippy::too_many_arguments)]
    async fn execute_assigned_task(
        &self,
        dag_name: &str,
        task_name: &str,
        task_id: Uuid,
        execution_id: Uuid,
        attempt_id: Uuid,
        attempt: u32,
        max_attempts: u32,
        timeout_secs: u64,
        payload: serde_json::Value,
    ) -> Result<serde_json::Value, WorkerError> {
        let span = tracing::info_span!(
            "worker::execute_task",
            %execution_id,
            %dag_name,
            %task_name,
            attempt,
            max_attempts,
        );

        async {
            debug!("executing assigned task");

            // Look up DAG in registry
            let dag_def =
                self.registry
                    .get_latest(dag_name)
                    .ok_or_else(|| WorkerError::DagNotFound {
                        dag_name: dag_name.to_string(),
                    })?;

            // Build the DAG from the payload
            let dag = dag_def
                .builder
                .build(&payload)
                .map_err(|e| WorkerError::DagBuildFailed(e.to_string()))?;

            // Find the task definition in the DAG
            let task_def =
                dag.task_by_name(task_name)
                    .ok_or_else(|| WorkerError::TaskNotFound {
                        dag_name: dag_name.to_string(),
                        task_name: task_name.to_string(),
                    })?;

            // Emit TaskStarted event
            let started_request_id = Uuid::now_v7();
            let started_event = Event::TaskStarted {
                execution_id,
                dag_name: dag_name.to_string(),
                task_id,
                task_name: task_name.to_string(),
                attempt_id,
                request_id: started_request_id,
                attempt,
                max_attempts,
                payload: payload.clone(),
                timestamp: Utc::now(),
            };

            self.transport
                .send(started_event)
                .await
                .map_err(|e| WorkerError::TransportError(e.to_string()))?;

            // TODO: Wait for ack from Scheduler (DES009-P2 state machine implementation)

            // Create cancellation token for cooperative cancellation
            let cancellation_token = CancellationToken::new();

            // Create event sender for task execution
            let (tx, mut _rx) = mpsc::channel::<AcknowledgedEvent>(16);
            let event_sender = EventSender::new(
                execution_id,
                dag_name,
                task_id,
                task_name,
                attempt_id,
                payload.clone(),
                tx,
            );

            // Create ExecutionContext with all runtime information
            let execution_ctx = ExecutionContext {
                execution_id,
                dag_name: dag_name.to_string(),
                dag_version: dag.version.clone(),
                task_name: task_name.to_string(),
                attempt,
                max_attempts,
                events: event_sender,
                input: payload.clone(),
                cancellation_token: cancellation_token.clone(),
                worker_state: self
                    .state
                    .clone()
                    .map(|s| s as std::sync::Arc<dyn std::any::Any + Send + Sync>),
            };

            // Execute the task with timeout enforcement.
            // Timeout is already resolved by the Scheduler from task/DAG definition.
            let timeout_duration = std::time::Duration::from_secs(timeout_secs);

            // task_def.execute() returns a Future<Output = Result<Value, TaskError>>
            // timeout() wraps it, returning Result<Result<Value, TaskError>, Elapsed>
            // We handle timeout first, then the task result separately.
            let timeout_result =
                tokio::time::timeout(timeout_duration, task_def.execute(execution_ctx)).await;

            // Handle timeout - if Elapsed, send TaskTimedOut event and return error
            let task_result = match timeout_result {
                Ok(inner) => inner,
                Err(_elapsed) => {
                    // Task exceeded timeout - signal cancellation for cleanup
                    cancellation_token.cancel();

                    // Emit TaskTimedOut event
                    let timed_out_request_id = Uuid::now_v7();
                    let timed_out_event = Event::TaskTimedOut {
                        execution_id,
                        dag_name: dag_name.to_string(),
                        task_id,
                        task_name: task_name.to_string(),
                        attempt_id,
                        request_id: timed_out_request_id,
                        timeout_secs,
                        attempt,
                        max_attempts,
                        payload,
                        timestamp: Utc::now(),
                    };

                    self.transport
                        .send(timed_out_event)
                        .await
                        .map_err(|e| WorkerError::TransportError(e.to_string()))?;

                    return Err(WorkerError::TaskFailed(format!(
                        "task timed out after {} seconds",
                        timeout_secs
                    )));
                }
            };

            // Handle task result (success or failure)
            match task_result {
                Ok(output) => {
                    // Emit TaskCompleted event
                    let completed_request_id = Uuid::now_v7();
                    let completed_event = Event::TaskCompleted {
                        execution_id,
                        dag_name: dag_name.to_string(),
                        task_id,
                        task_name: task_name.to_string(),
                        attempt_id,
                        request_id: completed_request_id,
                        attempt,
                        result: output.clone(),
                        payload,
                        timestamp: Utc::now(),
                    };

                    self.transport
                        .send(completed_event)
                        .await
                        .map_err(|e| WorkerError::TransportError(e.to_string()))?;

                    // TODO: Wait for ack from Scheduler (DES009-P2 state machine implementation)

                    info!("task completed successfully");
                    Ok(output)
                }
                Err(task_error) => {
                    let error_message = task_error.to_string();

                    // Emit TaskFailed event - Scheduler decides on retries
                    let failed_request_id = Uuid::now_v7();
                    let failed_event = Event::TaskFailed {
                        execution_id,
                        dag_name: dag_name.to_string(),
                        task_id,
                        task_name: task_name.to_string(),
                        attempt_id,
                        request_id: failed_request_id,
                        error: error_message.clone(),
                        attempt,
                        max_attempts,
                        payload,
                        timestamp: Utc::now(),
                    };

                    self.transport
                        .send(failed_event)
                        .await
                        .map_err(|e| WorkerError::TransportError(e.to_string()))?;

                    // TODO: Wait for ack from Scheduler (DES009-P2 state machine implementation)

                    error!(error = %error_message, "task failed");
                    Err(WorkerError::TaskFailed(error_message))
                }
            }
        }
        .instrument(span)
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::Event;
    use crate::registry::{DagBuilder, DagDefinition, Version};
    use crate::transport::{EventStream, TransportError};
    use crate::{Dag, RetryConfig};
    use async_trait::async_trait;
    use parking_lot::Mutex;
    use serde_json::json;

    /// Mock transport that records sent events.
    #[derive(Clone, Default)]
    struct MockTransport {
        events: Arc<Mutex<Vec<Event>>>,
    }

    impl MockTransport {
        fn new() -> Self {
            Self::default()
        }

        fn events(&self) -> Vec<Event> {
            self.events.lock().clone()
        }
    }

    #[async_trait]
    impl ClientTransport for MockTransport {
        async fn send(&self, event: Event) -> Result<(), TransportError> {
            self.events.lock().push(event);
            Ok(())
        }

        async fn recv(&self) -> Result<EventStream, TransportError> {
            unimplemented!("not needed for this test")
        }
    }

    /// Test DAG context (empty for tests).
    #[derive(Clone)]
    struct TestDagContext;

    /// Test DAG builder for worker tests.
    struct TestDagBuilder;

    impl DagBuilder for TestDagBuilder {
        fn build(
            &self,
            _payload: &serde_json::Value,
        ) -> Result<Dag, crate::registry::DagBuildError> {
            Ok(self.build_empty())
        }

        fn build_empty(&self) -> Dag {
            use crate::dag::TaskDefinition;
            use std::any::Any;

            let mut dag = Dag::new("test_dag").with_version("1.0");

            let dag_ctx: Arc<dyn Any + Send + Sync> = Arc::new(TestDagContext);

            // Factory for success task
            fn success_factory(
                _ctx: crate::ExecutionContext,
                _dag: Arc<dyn Any + Send + Sync>,
            ) -> futures::future::BoxFuture<'static, crate::TaskResult<serde_json::Value>>
            {
                Box::pin(async { Ok(json!({"result": "success"})) })
            }

            // Factory for fail task
            fn fail_factory(
                _ctx: crate::ExecutionContext,
                _dag: Arc<dyn Any + Send + Sync>,
            ) -> futures::future::BoxFuture<'static, crate::TaskResult<serde_json::Value>>
            {
                Box::pin(async { Err(crate::error::TaskError::fatal("task failed")) })
            }

            // Factory for slow task (used for timeout testing)
            fn slow_factory(
                _ctx: crate::ExecutionContext,
                _dag: Arc<dyn Any + Send + Sync>,
            ) -> futures::future::BoxFuture<'static, crate::TaskResult<serde_json::Value>>
            {
                Box::pin(async {
                    // Sleep for 2 seconds - this will exceed a 1 second timeout
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    Ok(json!({"result": "slow"}))
                })
            }

            // Add a simple task that returns success
            let success_task = TaskDefinition::new(
                "success_task",
                dag_ctx.clone(),
                json!({}),
                RetryConfig::default(),
                None,
                success_factory,
            )
            .with_idempotent(true);

            // Add a task that fails
            let fail_task = TaskDefinition::new(
                "fail_task",
                dag_ctx.clone(),
                json!({}),
                RetryConfig::default(),
                None,
                fail_factory,
            )
            .with_idempotent(true);

            // Add a slow task for timeout testing
            let slow_task = TaskDefinition::new(
                "slow_task",
                dag_ctx,
                json!({}),
                RetryConfig::default(),
                None,
                slow_factory,
            )
            .with_idempotent(true);

            dag.add_task(success_task);
            dag.add_task(fail_task);
            dag.add_task(slow_task);

            dag
        }
    }

    #[test]
    fn test_worker_new() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());
        let worker = Worker::new(transport, registry);

        // Verify we can access transport and registry
        let _t = worker.transport();
        let _r = worker.registry();

        // Verify registry is empty (new registry)
        assert_eq!(worker.registry().dag_count(), 0);
    }

    #[tokio::test]
    async fn test_run_once_dag_not_found() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());
        let worker = Worker::new(transport, registry);

        let result = worker
            .run_once(
                "nonexistent_dag",
                "some_task",
                Uuid::now_v7(),
                Uuid::now_v7(),
                Uuid::now_v7(),
                1,
                3,
                300, // timeout_secs
                json!({}),
            )
            .await;

        assert!(matches!(result, Err(WorkerError::DagNotFound { .. })));
    }

    #[tokio::test]
    async fn test_run_once_task_not_found() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());

        // Register the test DAG
        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport, registry);

        let result = worker
            .run_once(
                "test_dag",
                "nonexistent_task",
                Uuid::now_v7(),
                Uuid::now_v7(),
                Uuid::now_v7(),
                1,
                3,
                300, // timeout_secs
                json!({}),
            )
            .await;

        assert!(matches!(result, Err(WorkerError::TaskNotFound { .. })));
    }

    #[tokio::test]
    async fn test_run_once_success() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());

        // Register the test DAG
        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);

        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();

        let attempt_id = Uuid::now_v7();
        let result = worker
            .run_once(
                "test_dag",
                "success_task",
                task_id,
                execution_id,
                attempt_id,
                1,
                3,
                300, // timeout_secs
                json!({}),
            )
            .await;

        // Verify success
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), json!({"result": "success"}));

        // Verify events were sent
        let events = transport.events();
        assert_eq!(events.len(), 2);

        // First event should be TaskStarted
        assert!(matches!(&events[0], Event::TaskStarted { .. }));

        // Second event should be TaskCompleted
        assert!(matches!(&events[1], Event::TaskCompleted { .. }));
    }

    #[tokio::test]
    async fn test_run_once_failure() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());

        // Register the test DAG
        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);

        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();

        let attempt_id = Uuid::now_v7();
        let result = worker
            .run_once(
                "test_dag",
                "fail_task",
                task_id,
                execution_id,
                attempt_id,
                1,
                3,
                300, // timeout_secs
                json!({}),
            )
            .await;

        // Verify failure
        assert!(matches!(result, Err(WorkerError::TaskFailed(_))));

        // Verify events were sent
        let events = transport.events();
        assert_eq!(events.len(), 2);

        // First event should be TaskStarted
        assert!(matches!(&events[0], Event::TaskStarted { .. }));

        // Second event should be TaskFailed
        assert!(matches!(&events[1], Event::TaskFailed { .. }));
    }

    #[tokio::test]
    async fn test_run_once_event_contents() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);

        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();
        let attempt_id = Uuid::now_v7();
        let payload = json!({"tenant_id": "test-123"});

        let _ = worker
            .run_once(
                "test_dag",
                "success_task",
                task_id,
                execution_id,
                attempt_id,
                1,
                3,
                300, // timeout_secs
                payload.clone(),
            )
            .await;

        let events = transport.events();

        // Verify TaskStarted event contents
        if let Event::TaskStarted {
            execution_id: eid,
            dag_name,
            task_id: tid,
            task_name,
            attempt,
            payload: p,
            ..
        } = &events[0]
        {
            assert_eq!(*eid, execution_id);
            assert_eq!(dag_name, "test_dag");
            assert_eq!(*tid, task_id);
            assert_eq!(task_name, "success_task");
            assert_eq!(*attempt, 1);
            assert_eq!(*p, payload);
        } else {
            panic!("Expected TaskStarted event");
        }

        // Verify TaskCompleted event contents
        if let Event::TaskCompleted {
            execution_id: eid,
            dag_name,
            task_id: tid,
            task_name,
            attempt,
            result,
            ..
        } = &events[1]
        {
            assert_eq!(*eid, execution_id);
            assert_eq!(dag_name, "test_dag");
            assert_eq!(*tid, task_id);
            assert_eq!(task_name, "success_task");
            assert_eq!(*attempt, 1);
            assert_eq!(*result, json!({"result": "success"}));
        } else {
            panic!("Expected TaskCompleted event");
        }
    }

    #[test]
    fn test_worker_error_display() {
        let err1 = WorkerError::DagNotFound {
            dag_name: "test".to_string(),
        };
        assert_eq!(format!("{}", err1), "DAG not found: test");

        let err2 = WorkerError::TaskNotFound {
            dag_name: "dag".to_string(),
            task_name: "task".to_string(),
        };
        assert_eq!(format!("{}", err2), "task not found: task in DAG dag");

        let err3 = WorkerError::DagBuildFailed("build error".to_string());
        assert_eq!(format!("{}", err3), "failed to build DAG: build error");

        let err4 = WorkerError::TaskFailed("exec error".to_string());
        assert_eq!(format!("{}", err4), "task execution failed: exec error");

        let err5 = WorkerError::TransportError("send failed".to_string());
        assert_eq!(format!("{}", err5), "transport error: send failed");
    }

    // Tests for run() method

    /// Mock transport that provides events via recv() and auto-responds with acks.
    /// Uses a shared state for bidirectional communication to support the state machine.
    /// The stream closes after all initial events are consumed and all acks are sent.
    #[derive(Clone)]
    struct AckingMockTransport {
        /// Events sent by the worker.
        sent_events: Arc<Mutex<Vec<Event>>>,
        /// Shared queue of pending events (initial + acks).
        pending_events: Arc<std::sync::Mutex<Vec<Event>>>,
        /// Number of tasks to expect (for knowing when to close).
        expected_tasks: usize,
        /// Number of completed tasks (TaskCompleted/TaskFailed sent).
        completed_tasks: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl AckingMockTransport {
        fn new(initial_events: Vec<Event>) -> Self {
            // Count TaskAssignment events to know how many tasks to expect
            let expected_tasks = initial_events
                .iter()
                .filter(|e| matches!(e, Event::TaskAssignment { .. }))
                .count();

            Self {
                sent_events: Arc::new(Mutex::new(Vec::new())),
                pending_events: Arc::new(std::sync::Mutex::new(initial_events)),
                expected_tasks,
                completed_tasks: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }
        }

        fn sent_events(&self) -> Vec<Event> {
            self.sent_events.lock().clone()
        }
    }

    #[async_trait]
    impl ClientTransport for AckingMockTransport {
        async fn send(&self, event: Event) -> Result<(), TransportError> {
            // Store the sent event
            self.sent_events.lock().push(event.clone());

            // Auto-respond with ack if the event has a request_id
            if let Some(request_id) = event.request_id() {
                let ack = Event::EventAck {
                    request_id,
                    result: Ok(()),
                    timestamp: Utc::now(),
                };
                self.pending_events.lock().unwrap().push(ack);
            }

            // Track completed tasks
            if matches!(
                event,
                Event::TaskCompleted { .. } | Event::TaskFailed { .. }
            ) {
                self.completed_tasks
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }

            Ok(())
        }

        async fn recv(&self) -> Result<EventStream, TransportError> {
            let pending = self.pending_events.clone();
            let expected = self.expected_tasks;
            let completed = self.completed_tasks.clone();

            let stream = futures::stream::poll_fn(move |cx| {
                // Try to get next pending event
                {
                    let mut events = pending.lock().unwrap();
                    if !events.is_empty() {
                        let event = events.remove(0);
                        return std::task::Poll::Ready(Some(Ok(event)));
                    }
                }

                // Check if we're done (all expected tasks completed and their acks sent)
                let completed_count = completed.load(std::sync::atomic::Ordering::SeqCst);
                if completed_count >= expected {
                    // Check no more pending events
                    if pending.lock().unwrap().is_empty() {
                        return std::task::Poll::Ready(None); // Stream closed
                    }
                }

                // Otherwise, wake soon to check again
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            });

            Ok(Box::pin(stream))
        }
    }

    #[tokio::test]
    async fn test_run_empty_stream() {
        let transport = AckingMockTransport::new(vec![]);
        let registry = Arc::new(DagRegistry::new());
        let worker = Worker::new(transport, registry);

        // Empty stream should complete immediately (Terminated state)
        let result = worker.run().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_run_processes_task_assignment() {
        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();

        let assignment = Event::TaskAssignment {
            execution_id,
            dag_name: "test_dag".to_string(),
            task_id,
            task_name: "success_task".to_string(),
            attempt_id: Uuid::now_v7(),
            attempt: 1,
            max_attempts: 3,
            timeout_secs: 300,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let transport = AckingMockTransport::new(vec![assignment]);
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        // Use OneShot mode so worker exits after task completes
        let config = WorkerConfig::new().with_mode(WorkerMode::OneShot);
        let worker = Worker::new(transport.clone(), registry).with_config(config);

        let result = worker.run().await;
        assert!(result.is_ok());

        // Verify TaskStarted and TaskCompleted were sent
        let events = transport.sent_events();
        assert_eq!(events.len(), 2);
        assert!(matches!(&events[0], Event::TaskStarted { .. }));
        assert!(matches!(&events[1], Event::TaskCompleted { .. }));
    }

    #[tokio::test]
    async fn test_run_continuous_mode_terminates_on_stream_close() {
        // Test that Continuous mode processes task and terminates when stream closes
        let assignment = Event::TaskAssignment {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "success_task".to_string(),
            attempt_id: Uuid::now_v7(),
            attempt: 1,
            max_attempts: 3,
            timeout_secs: 300,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let transport = AckingMockTransport::new(vec![assignment]);
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        // Default is Continuous mode - should process task then return to Idle,
        // then terminate when stream closes
        let worker = Worker::new(transport.clone(), registry);

        let result = worker.run().await;
        assert!(result.is_ok());

        // Verify task was processed
        let events = transport.sent_events();
        assert_eq!(events.len(), 2);
        assert!(matches!(&events[0], Event::TaskStarted { .. }));
        assert!(matches!(&events[1], Event::TaskCompleted { .. }));
    }

    #[tokio::test]
    async fn test_run_handles_task_failure() {
        let assignment = Event::TaskAssignment {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "fail_task".to_string(),
            attempt_id: Uuid::now_v7(),
            attempt: 1,
            max_attempts: 3,
            timeout_secs: 300,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let transport = AckingMockTransport::new(vec![assignment]);
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        // OneShot mode so worker exits after task
        let config = WorkerConfig::new().with_mode(WorkerMode::OneShot);
        let worker = Worker::new(transport.clone(), registry).with_config(config);

        // Worker should complete even if task fails
        let result = worker.run().await;
        assert!(result.is_ok());

        // Verify TaskStarted and TaskFailed were sent
        let events = transport.sent_events();
        assert_eq!(events.len(), 2);
        assert!(matches!(&events[0], Event::TaskStarted { .. }));
        assert!(matches!(&events[1], Event::TaskFailed { .. }));
    }

    #[tokio::test]
    async fn test_run_ignores_non_assignment_events() {
        // Send a DagStarted event instead of TaskAssignment
        let other_event = Event::DagStarted {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            dag_version: "1.0".to_string(),
            task_count: 1,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let transport = AckingMockTransport::new(vec![other_event]);
        let registry = Arc::new(DagRegistry::new());
        let worker = Worker::new(transport.clone(), registry);

        let result = worker.run().await;
        assert!(result.is_ok());

        // No events should be sent since DagStarted is ignored
        let events = transport.sent_events();
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn test_run_with_retry_metadata() {
        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();

        // Simulate a retry (attempt 2 of 3)
        let assignment = Event::TaskAssignment {
            execution_id,
            dag_name: "test_dag".to_string(),
            task_id,
            task_name: "fail_task".to_string(),
            attempt_id: Uuid::now_v7(),
            attempt: 2,
            max_attempts: 3,
            timeout_secs: 300,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let transport = AckingMockTransport::new(vec![assignment]);
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        // OneShot mode so worker exits after task
        let config = WorkerConfig::new().with_mode(WorkerMode::OneShot);
        let worker = Worker::new(transport.clone(), registry).with_config(config);
        let _ = worker.run().await;

        let events = transport.sent_events();

        // Verify TaskFailed has correct attempt info (Scheduler decides on retries)
        if let Event::TaskFailed {
            attempt,
            max_attempts,
            ..
        } = &events[1]
        {
            assert_eq!(*attempt, 2);
            assert_eq!(*max_attempts, 3);
            // Note: will_retry removed - Scheduler owns retry decisions
        } else {
            panic!("Expected TaskFailed event");
        }
    }

    #[tokio::test]
    async fn test_run_once_timeout() {
        // Test that a task that exceeds its timeout sends TaskTimedOut event
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);

        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();
        let attempt_id = Uuid::now_v7();

        // Use 1 second timeout - the slow_task sleeps for 2 seconds
        let result = worker
            .run_once(
                "test_dag",
                "slow_task",
                task_id,
                execution_id,
                attempt_id,
                1,
                3,
                1, // 1 second timeout
                json!({}),
            )
            .await;

        // Verify the task timed out (returns TaskFailed error with timeout message)
        assert!(matches!(result, Err(WorkerError::TaskFailed(msg)) if msg.contains("timed out")));

        // Verify events were sent
        let events = transport.events();
        assert_eq!(events.len(), 2);

        // First event should be TaskStarted
        assert!(matches!(&events[0], Event::TaskStarted { .. }));

        // Second event should be TaskTimedOut
        if let Event::TaskTimedOut {
            execution_id: eid,
            task_id: tid,
            timeout_secs,
            ..
        } = &events[1]
        {
            assert_eq!(*eid, execution_id);
            assert_eq!(*tid, task_id);
            assert_eq!(*timeout_secs, 1);
        } else {
            panic!("Expected TaskTimedOut event, got: {:?}", events[1]);
        }
    }
}
