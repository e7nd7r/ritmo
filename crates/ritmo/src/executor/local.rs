//! LocalExecutor implementation.
//!
//! The LocalExecutor runs tasks via Workers that communicate over a transport.
//! Even for local execution, Workers are spawned and connect back to the
//! executor's server, ensuring consistent event flow.
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────┐
//! │                       LocalExecutor<S, C>                       │
//! │  ┌─────────────────────────────────────────────────────────────┐│
//! │  │  transport: S (ServerTransport - receives events)           ││
//! │  │  connector: C (ClientConnector - creates client transports) ││
//! │  │  registry: Arc<DagRegistry> (for Workers to look up tasks)  ││
//! │  │  event_tx: Sender<Event> (forwards to Scheduler)            ││
//! │  └─────────────────────────────────────────────────────────────┘│
//! │                            │                                     │
//! │                      execute(task, ctx)                          │
//! │                            │                                     │
//! │                            ▼                                     │
//! │           ┌─────────────────────────────────────────┐            │
//! │           │  tokio::spawn Worker                    │            │
//! │           │  → connector.connect() → ClientTransport│            │
//! │           │  → executes task                        │            │
//! │           │  → sends events back                    │            │
//! │           └─────────────────────────────────────────┘            │
//! │                            │                                     │
//! │                            ▼                                     │
//! │           Events forwarded to Scheduler via event_tx             │
//! └─────────────────────────────────────────────────────────────────┘
//! ```

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use futures::StreamExt;
use parking_lot::RwLock;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::error;
use uuid::Uuid;

use super::{EventReceiver, ExecutionContext, Executor, ExecutorConfig, ExecutorError};
use crate::dag::TaskDefinition;
use crate::events::{AckError, Event};
use crate::registry::DagRegistry;
use crate::transport::{ClientConnector, ClientTransport, ServerTransport, WorkerId};
use crate::worker::Worker;

/// Default channel buffer size for event forwarding.
const EVENT_CHANNEL_BUFFER: usize = 1000;

/// A running task tracked by the LocalExecutor.
struct RunningTask {
    /// Handle to the spawned tokio task (Worker).
    handle: JoinHandle<()>,
    /// Token for cooperative cancellation.
    cancellation_token: CancellationToken,
    /// Worker ID for transport routing.
    worker_id: WorkerId,
    /// Execution ID for the DAG execution.
    execution_id: Uuid,
    /// DAG name for event construction.
    dag_name: String,
    /// Task name for event construction.
    task_name: String,
}

/// Executor that runs tasks via Workers over a transport.
///
/// # Type Parameters
///
/// * `S` - Server transport type for receiving events from Workers
/// * `C` - Client connector for creating transports for spawned Workers
/// * `WS` - Worker state type for `Dep<T>` extraction (defaults to `()`)
///
/// # Event Flow
///
/// 1. Scheduler calls `execute()` to start a task
/// 2. LocalExecutor spawns a Worker in a tokio task
/// 3. Worker connects via `connector.connect()` to get a ClientTransport
/// 4. Worker executes task and sends events (TaskStarted, TaskCompleted, etc.)
/// 5. LocalExecutor forwards events to Scheduler via the internal event channel
/// 6. Scheduler calls `executor.events()` to receive events
pub struct LocalExecutor<S, C, WS>
where
    S: ServerTransport,
    C: ClientConnector,
{
    config: ExecutorConfig,
    running_tasks: Arc<RwLock<HashMap<Uuid, RunningTask>>>,
    transport: Arc<S>,
    connector: C,
    registry: Arc<DagRegistry>,
    /// Internal sender for forwarding events from transport to event_rx.
    #[allow(dead_code)]
    event_tx: mpsc::Sender<Event>,
    /// Receiver for task lifecycle events, exposed via `events()`.
    /// Wrapped in Arc for Clone support.
    event_rx: Arc<EventReceiver>,
    /// Maps request_id to worker_id for ack routing.
    /// Populated when events with request_ids are received from workers.
    pending_acks: Arc<RwLock<HashMap<Uuid, WorkerId>>>,
    /// Infrastructure state for `Dep<T>` extraction.
    ///
    /// When present, this state is passed to Workers spawned by this executor,
    /// which then make it available to tasks via `ExecutionContext.worker_state`.
    worker_state: Option<Arc<WS>>,
}

impl<S, C, WS> Clone for LocalExecutor<S, C, WS>
where
    S: ServerTransport,
    C: ClientConnector,
{
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            running_tasks: self.running_tasks.clone(),
            transport: self.transport.clone(),
            connector: self.connector.clone(),
            registry: self.registry.clone(),
            event_tx: self.event_tx.clone(),
            event_rx: self.event_rx.clone(),
            pending_acks: self.pending_acks.clone(),
            worker_state: self.worker_state.clone(),
        }
    }
}

impl<S, C, WS> LocalExecutor<S, C, WS>
where
    S: ServerTransport,
    C: ClientConnector,
    WS: Send + Sync + 'static,
{
    /// Create a new LocalExecutor with the given transport and connector.
    ///
    /// Creates an internal event channel and starts a background task to
    /// forward events from the transport to the event receiver. The Scheduler
    /// can access events via the `events()` method.
    pub async fn new(
        config: ExecutorConfig,
        transport: S,
        connector: C,
        registry: Arc<DagRegistry>,
        worker_state: Option<Arc<WS>>,
    ) -> Result<Self, ExecutorError> {
        let transport = Arc::new(transport);
        let pending_acks = Arc::new(RwLock::new(HashMap::new()));

        // Create internal event channel
        let (event_tx, event_rx) = mpsc::channel(EVENT_CHANNEL_BUFFER);
        let event_rx = Arc::new(EventReceiver::new(event_rx));

        // Get the notifier to signal when events arrive
        let event_notifier = event_rx.notifier();

        // Background task: forward events from transport to event_rx
        // Also track request_id → worker_id for ack routing
        let transport_clone = transport.clone();
        let event_tx_clone = event_tx.clone();
        let pending_acks_clone = pending_acks.clone();
        tokio::spawn(async move {
            if let Ok(mut stream) = transport_clone.recv().await {
                while let Some(result) = stream.next().await {
                    if let Ok(worker_event) = result {
                        // Track request_id → worker_id for ack routing
                        if let Some(request_id) = worker_event.event.request_id() {
                            pending_acks_clone
                                .write()
                                .insert(request_id, worker_event.worker_id);
                        }
                        let _ = event_tx_clone.send(worker_event.event).await;
                        // Signal that an event is available
                        event_notifier.notify_one();
                    }
                }
            }
        });

        Ok(Self {
            config,
            running_tasks: Arc::new(RwLock::new(HashMap::new())),
            transport,
            connector,
            registry,
            event_tx,
            event_rx,
            pending_acks,
            worker_state,
        })
    }

    /// Get the executor configuration.
    pub fn config(&self) -> &ExecutorConfig {
        &self.config
    }
}

#[async_trait]
impl<S, C, WS> Executor for LocalExecutor<S, C, WS>
where
    S: ServerTransport,
    C: ClientConnector,
    WS: Send + Sync + 'static,
{
    async fn execute(
        &self,
        task: &TaskDefinition,
        ctx: ExecutionContext,
    ) -> Result<(), ExecutorError> {
        if !self.has_capacity() {
            return Err(ExecutorError::SpawnFailed("executor at capacity".into()));
        }

        let task_id = ctx.task_id;
        let cancellation_token = CancellationToken::new();

        // Create worker_id before spawning so we can track it
        let worker_id = WorkerId::new();

        // Data for spawned Worker
        let connector = self.connector.clone();
        let registry = self.registry.clone();
        let dag_name = ctx.dag_name.clone();
        let task_name = task.name.clone();
        let execution_id = ctx.execution_id;
        let attempt_id = ctx.attempt_id;
        let attempt = ctx.attempt;
        let max_attempts = ctx.max_attempts;
        // Use task-specific timeout or default to 5 minutes (300 seconds)
        let timeout_secs = task.timeout_secs.unwrap_or(300);
        let execution_payload = ctx.execution_payload.clone();
        let task_input = ctx.task_input.clone();
        let running_tasks = self.running_tasks.clone();
        let worker_state = self.worker_state.clone();

        // Clone for storage in RunningTask (originals move into async block)
        let dag_name_for_storage = dag_name.clone();
        let task_name_for_storage = task_name.clone();

        let handle = tokio::spawn(async move {
            match connector.connect(worker_id).await {
                Ok(transport) => {
                    let worker = Worker::new(transport, registry, worker_state);
                    if let Err(e) = worker
                        .run_once(
                            &dag_name,
                            &task_name,
                            task_id,
                            execution_id,
                            attempt_id,
                            attempt,
                            max_attempts,
                            timeout_secs,
                            execution_payload,
                            task_input,
                        )
                        .await
                    {
                        // Log the error. If the worker failed before sending any
                        // events (e.g., DagBuildFailed, DagNotFound), send a
                        // TaskFailed event so the scheduler can update task state.
                        error!(
                            error = %e,
                            %execution_id,
                            %task_id,
                            task_name = %task_name,
                            "worker task execution failed"
                        );
                        let failed_event = Event::TaskFailed {
                            execution_id,
                            dag_name: dag_name.to_string(),
                            task_id,
                            task_name: task_name.to_string(),
                            attempt_id,
                            request_id: uuid::Uuid::now_v7(),
                            error: e.to_string(),
                            attempt,
                            max_attempts,
                            payload: serde_json::json!({}),
                            timestamp: chrono::Utc::now(),
                        };
                        if let Err(send_err) = worker.transport().send(failed_event).await {
                            error!(error = %send_err, "failed to send TaskFailed event for worker error");
                        }
                    }
                }
                Err(e) => {
                    error!(error = %e, "worker failed to connect");
                }
            }
            running_tasks.write().remove(&task_id);
        });

        self.running_tasks.write().insert(
            task_id,
            RunningTask {
                handle,
                cancellation_token,
                worker_id,
                execution_id,
                dag_name: dag_name_for_storage,
                task_name: task_name_for_storage,
            },
        );

        Ok(())
    }

    async fn signal_cancellation(
        &self,
        task_id: Uuid,
        reason: &str,
    ) -> Result<bool, ExecutorError> {
        // Get task info without removing it (task is still running)
        let task_info = {
            let running = self.running_tasks.read();
            running.get(&task_id).map(|t| {
                (
                    t.worker_id,
                    t.execution_id,
                    t.dag_name.clone(),
                    t.task_name.clone(),
                )
            })
        };

        if let Some((worker_id, execution_id, dag_name, task_name)) = task_info {
            // Send cancellation event via transport
            let event = Event::TaskCancel {
                execution_id,
                dag_name,
                task_id,
                task_name,
                reason: reason.to_string(),
                timestamp: Utc::now(),
            };

            self.transport
                .send(event, worker_id)
                .await
                .map_err(|e| ExecutorError::Internal(format!("failed to send cancel: {}", e)))?;

            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn cancel_task(&self, task_id: Uuid) -> Result<bool, ExecutorError> {
        match self.running_tasks.write().remove(&task_id) {
            Some(running) => {
                running.cancellation_token.cancel();
                running.handle.abort();
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn max_concurrency(&self) -> usize {
        self.config.max_concurrency
    }

    fn running_count(&self) -> usize {
        self.running_tasks.read().len()
    }

    fn events(&self) -> &EventReceiver {
        &self.event_rx
    }

    async fn send_ack(
        &self,
        request_id: Uuid,
        result: Result<(), AckError>,
    ) -> Result<(), ExecutorError> {
        // Look up and remove the worker_id for this request
        let worker_id = self.pending_acks.write().remove(&request_id);

        if let Some(worker_id) = worker_id {
            let event = Event::EventAck {
                request_id,
                result,
                timestamp: chrono::Utc::now(),
            };

            self.transport
                .send(event, worker_id)
                .await
                .map_err(|e| ExecutorError::Internal(format!("failed to send ack: {}", e)))?;
        }
        // If worker_id not found, the worker may have disconnected - that's OK

        Ok(())
    }
}
