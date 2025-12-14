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
use futures::StreamExt;
use parking_lot::RwLock;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{EventReceiver, ExecutionContext, Executor, ExecutorConfig, ExecutorError};
use crate::dag::Task;
use crate::events::Event;
use crate::registry::DagRegistry;
use crate::transport::{ClientConnector, ServerTransport, WorkerId};
use crate::worker::Worker;

/// Default channel buffer size for event forwarding.
const EVENT_CHANNEL_BUFFER: usize = 1000;

/// A running task tracked by the LocalExecutor.
struct RunningTask {
    /// Handle to the spawned tokio task (Worker).
    handle: JoinHandle<()>,
    /// Token for cooperative cancellation.
    cancellation_token: CancellationToken,
}

/// Executor that runs tasks via Workers over a transport.
///
/// # Type Parameters
///
/// * `S` - Server transport type for receiving events from Workers
/// * `C` - Client connector for creating transports for spawned Workers
///
/// # Event Flow
///
/// 1. Scheduler calls `execute()` to start a task
/// 2. LocalExecutor spawns a Worker in a tokio task
/// 3. Worker connects via `connector.connect()` to get a ClientTransport
/// 4. Worker executes task and sends events (TaskStarted, TaskCompleted, etc.)
/// 5. LocalExecutor forwards events to Scheduler via the internal event channel
/// 6. Scheduler calls `executor.events()` to receive events
pub struct LocalExecutor<S, C>
where
    S: ServerTransport,
    C: ClientConnector,
{
    config: ExecutorConfig,
    running_tasks: Arc<RwLock<HashMap<Uuid, RunningTask>>>,
    #[allow(dead_code)]
    transport: Arc<S>,
    connector: C,
    registry: Arc<DagRegistry>,
    /// Internal sender for forwarding events from transport to event_rx.
    #[allow(dead_code)]
    event_tx: mpsc::Sender<Event>,
    /// Receiver for task lifecycle events, exposed via `events()`.
    /// Wrapped in Arc for Clone support.
    event_rx: Arc<EventReceiver>,
}

impl<S, C> Clone for LocalExecutor<S, C>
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
        }
    }
}

impl<S, C> LocalExecutor<S, C>
where
    S: ServerTransport,
    C: ClientConnector,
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
    ) -> Result<Self, ExecutorError> {
        let transport = Arc::new(transport);

        // Create internal event channel
        let (event_tx, event_rx) = mpsc::channel(EVENT_CHANNEL_BUFFER);
        let event_rx = Arc::new(EventReceiver::new(event_rx));

        // Background task: forward events from transport to event_rx
        let transport_clone = transport.clone();
        let event_tx_clone = event_tx.clone();
        tokio::spawn(async move {
            if let Ok(mut stream) = transport_clone.recv().await {
                while let Some(result) = stream.next().await {
                    if let Ok(worker_event) = result {
                        let _ = event_tx_clone.send(worker_event.event).await;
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
        })
    }

    /// Get the executor configuration.
    pub fn config(&self) -> &ExecutorConfig {
        &self.config
    }
}

#[async_trait]
impl<S, C> Executor for LocalExecutor<S, C>
where
    S: ServerTransport,
    C: ClientConnector,
{
    async fn execute(&self, task: &Task, ctx: ExecutionContext) -> Result<(), ExecutorError> {
        if !self.has_capacity() {
            return Err(ExecutorError::SpawnFailed("executor at capacity".into()));
        }

        let task_id = ctx.task_id;
        let cancellation_token = CancellationToken::new();

        // Data for spawned Worker
        let connector = self.connector.clone();
        let registry = self.registry.clone();
        let dag_name = ctx.dag_name.clone();
        let task_name = task.name.clone();
        let execution_id = ctx.execution_id;
        let execution_payload = ctx.execution_payload.clone();
        let running_tasks = self.running_tasks.clone();

        let handle = tokio::spawn(async move {
            let worker_id = WorkerId::new();
            match connector.connect(worker_id).await {
                Ok(transport) => {
                    let worker = Worker::new(transport, registry);
                    let _ = worker
                        .run_once(
                            &dag_name,
                            &task_name,
                            task_id,
                            execution_id,
                            execution_payload,
                        )
                        .await;
                }
                Err(e) => {
                    eprintln!("Worker failed to connect: {}", e);
                }
            }
            running_tasks.write().remove(&task_id);
        });

        self.running_tasks.write().insert(
            task_id,
            RunningTask {
                handle,
                cancellation_token,
            },
        );

        Ok(())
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
}
