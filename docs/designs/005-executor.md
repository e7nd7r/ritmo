---
title: "DES-005: Executor"
date: 2025-12-10
status: planning
iteration: 1
author: Pergamini Team
tags: [design, pctl, orchestrator, executor, task-execution, retry, timeout]
priority: high
related_adrs: [ADR-003]
related_designs: [DES-003, DES-006]
changelog:
  - 2025-12-12 (v7): Made LocalExecutor generic over transport; added ClientConnector trait; added ChannelTransport for testing; updated execute() to non-blocking
  - 2025-12-11 (v6): Split EventTransport into ServerTransport/ClientTransport traits with internal connection management
  - 2025-12-11 (v5): Replaced ChannelTransport with WebSocketTransport for unified local/distributed transport
  - 2025-12-10 (v4): Added EventTransport trait, Worker struct, ChannelTransport for unified worker abstraction
  - 2025-12-10 (v3): Extracted K8sExecutor to DES-006; focused on trait abstraction + LocalExecutor
  - 2025-12-10 (v2): Added cancel_task() to trait, CancellationToken support, K8sExecutor design
  - 2025-12-10 (v1): Initial design for Executor trait and LocalExecutor
---

# DES-005: Executor

## Overview

This document defines the Executor component for the orchestrator crate. The Executor is responsible for **running tasks** while the Scheduler is responsible for **orchestrating DAGs**.

**Key principle:** The Executor trait is an abstraction that supports different execution backends:
- **LocalExecutor** (this document): Spawns tokio tasks in-process
- **K8sExecutor** ([DES-006](./006-k8s-executor.md)): Launches Kubernetes Jobs via Operator

**Scope:** This document covers the Executor trait abstraction and LocalExecutor implementation.

**Reference:** [ADR-003: Orchestrator](../adr/003-orchestrator.md)

---

## Goals

1. **Backend agnostic**: Support local (tokio), Kubernetes Jobs, and future backends
2. **Task-level retries**: Handle retries with exponential backoff
3. **Timeout enforcement**: Prevent runaway tasks
4. **Lifecycle events**: Emit TaskStarted, TaskCompleted, TaskFailed, TaskRetrying
5. **Concurrency control**: Limit concurrent task execution
6. **Cancellation support**: Allow graceful task cancellation (where supported)

---

## Current Status

### ✅ What's Working

| Component | Status |
|-----------|--------|
| `Executor` trait | Defined with `execute()`, `cancel_task()`, concurrency methods |
| `LocalExecutor<S, C>` | Generic over ServerTransport and ClientConnector |
| `ServerTransport` / `ClientTransport` | Traits defined for event communication |
| `ClientConnector` | Factory trait for creating client transports |
| `WebSocketServerTransport` / `WebSocketClientTransport` | Production transport |
| `ChannelServerTransport` / `ChannelClientFactory` | Testing transport (no network I/O) |
| `Worker` | Executes tasks and emits events via transport |
| `Scheduler<B, E>` | Generic over Executor, calls `execute()` |
| Unit tests | Use channel transport |
| Integration tests | Use WebSocket transport with port availability check |

### 🔴 Critical Gap: Event Flow to Scheduler

The event flow is **partially implemented**:

```
Worker → ClientTransport → ServerTransport → LocalExecutor.event_tx → ???
                                                                      ↑
                                                              Scheduler doesn't
                                                              receive these events
```

**What's missing (DES003-06):**
- Scheduler doesn't hold `event_rx` to receive events from Executor
- Task state transitions (Running → Completed/Failed) not driven by events
- DAG-level events (DagStarted, DagCompleted, DagFailed) not emitted

**Impact:** Tasks start but Scheduler doesn't know when they complete.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      Scheduler<B, E>                        │
│         (DAG orchestration, dependency resolution)          │
│                            │                                │
│              "What task should run next?"                   │
│                            │                                │
│                            ▼                                │
│              ┌───────────────────────┐                      │
│              │   Executor trait      │  ← abstraction       │
│              │   (task execution)    │                      │
│              └───────────────────────┘                      │
│                            │                                │
│              "How do I run this task?"                      │
│                            │                                │
│        ┌───────────────────┼───────────────────┐            │
│        ▼                   ▼                   ▼            │
│  ┌───────────┐       ┌───────────┐       ┌───────────┐     │
│  │   Local   │       │    K8s    │       │  Future   │     │
│  │ Executor  │       │ Executor  │       │ Backends  │     │
│  │ (tokio)   │       │  (Jobs)   │       │           │     │
│  └───────────┘       └───────────┘       └───────────┘     │
└─────────────────────────────────────────────────────────────┘
```

### Responsibility Separation

| Component | Responsibility | Question Answered |
|-----------|---------------|-------------------|
| **Scheduler** | DAG orchestration, dependency resolution, state persistence | "What task should run next?" |
| **Executor** | Task execution, retries, timeouts, lifecycle events | "How do I run this task?" |

**Scheduler owns:**
- Dependency resolution (`find_ready_tasks()`)
- State persistence via StorageBackend
- DAG-level retry/rollback coordination
- DAG events (DagStarted, DagCompleted, DagFailed)

**Executor owns:**
- Task spawning and lifecycle management
- Task-level retries with exponential backoff
- Timeout enforcement
- Task cancellation (cooperative + forceful)
- Lifecycle events (TaskStarted, TaskCompleted, TaskFailed, TaskRetrying)

---

## Executor Trait

```rust
// libs/orchestrator/src/executor/mod.rs

use async_trait::async_trait;
use std::time::Duration;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::dag::Task;
use crate::events::Event;
use crate::types::TaskId;

/// Trait for task execution backends.
///
/// The Executor spawns tasks asynchronously and returns immediately.
/// Task results are delivered via events through the transport layer:
/// - TaskStarted - Before each attempt
/// - TaskRetrying - Before retry delay
/// - TaskCompleted - On success
/// - TaskFailed - On final failure (after all retries)
///
/// Different implementations support different execution environments:
/// - LocalExecutor: tokio tasks in-process
/// - K8sExecutor: Kubernetes Jobs (see DES-006)
#[async_trait]
pub trait Executor: Send + Sync + 'static {
    /// Start a task for execution (non-blocking).
    ///
    /// Spawns the task in the background and returns immediately.
    /// Results are delivered asynchronously via events through the transport.
    ///
    /// The task should check `ctx.cancellation_token.is_cancelled()` for
    /// cooperative cancellation. The executor may also abort execution
    /// forcefully after the grace period.
    ///
    /// # Arguments
    /// * `task` - The task to execute
    /// * `ctx` - Execution context with metadata and cancellation token
    ///
    /// # Returns
    /// * `Ok(())` - Task was successfully started
    /// * `Err(ExecutorError)` - Failed to start task (e.g., at capacity)
    async fn execute(
        &self,
        task: &Task,
        ctx: ExecutionContext,
    ) -> Result<(), ExecutorError>;

    /// Forcefully cancel a running task.
    ///
    /// This is called by the Scheduler when:
    /// 1. The DAG is cancelled
    /// 2. A dependent task failed and rollback is triggered
    /// 3. The task doesn't respond to cooperative cancellation within grace period
    ///
    /// Implementation varies by backend:
    /// - LocalExecutor: Aborts the JoinHandle
    /// - K8sExecutor: Deletes the Kubernetes Job
    ///
    /// # Returns
    /// * `Ok(true)` - Task was found and cancellation initiated
    /// * `Ok(false)` - Task not found (already completed or never started)
    /// * `Err(ExecutorError)` - Failed to cancel
    async fn cancel_task(&self, task_id: Uuid) -> Result<bool, ExecutorError>;

    /// Maximum concurrent tasks this executor supports.
    fn max_concurrency(&self) -> usize;

    /// Current number of running tasks.
    fn running_count(&self) -> usize;

    /// Check if executor has capacity for more tasks.
    fn has_capacity(&self) -> bool {
        self.running_count() < self.max_concurrency()
    }
}
```

**Design Note:** The trait includes `cancel_task()` because the Scheduler needs a uniform way to
cancel tasks across backends. The implementation details differ (abort JoinHandle vs delete K8s Job),
but the interface is consistent

---

## Types

### ExecutionContext

```rust
use tokio_util::sync::CancellationToken;

/// Context provided to executor for task execution.
pub struct ExecutionContext {
    /// Unique identifier for this DAG execution.
    pub execution_id: Uuid,

    /// Name of the DAG being executed.
    pub dag_name: String,

    /// Unique identifier for this task execution.
    /// Used by cancel_task() to identify running tasks.
    pub task_id: Uuid,

    /// Task name (for logging and events).
    pub task_name: String,

    /// Current attempt number (1-indexed).
    pub attempt: u32,

    /// Maximum attempts allowed (from RetryConfig).
    pub max_attempts: u32,

    /// Task timeout override (None = use executor default).
    pub timeout: Option<Duration>,

    /// Channel for emitting lifecycle events.
    pub event_tx: mpsc::Sender<Event>,

    /// Token for cooperative cancellation.
    ///
    /// The Scheduler owns this token and calls `token.cancel()` to request
    /// graceful shutdown. Tasks should check `token.is_cancelled()` periodically.
    /// If the task doesn't respond within the grace period, the Scheduler
    /// calls `executor.cancel_task()` for forceful termination.
    pub cancellation_token: CancellationToken,

    /// The execution's payload for DAG building.
    ///
    /// Workers need this payload to rebuild the DAG from the registry.
    /// The DagBuilder uses this payload to construct the task graph.
    pub execution_payload: serde_json::Value,
}

impl ExecutionContext {
    /// Check if cancellation was requested.
    pub fn is_cancelled(&self) -> bool {
        self.cancellation_token.is_cancelled()
    }
}
```

### TaskOutcome

```rust
/// Result of task execution (after all retries exhausted).
#[derive(Debug, Clone)]
pub enum TaskOutcome {
    /// Task completed successfully.
    Completed(serde_json::Value),

    /// Task failed after exhausting retries.
    Failed {
        error: String,
        final_attempt: u32,
    },

    /// Task timed out.
    TimedOut {
        duration_ms: u64,
    },

    /// Task was cancelled.
    Cancelled,
}

impl TaskOutcome {
    /// Check if the outcome is successful.
    pub fn is_success(&self) -> bool {
        matches!(self, TaskOutcome::Completed(_))
    }

    /// Get the result value if completed.
    pub fn into_result(self) -> Option<serde_json::Value> {
        match self {
            TaskOutcome::Completed(v) => Some(v),
            _ => None,
        }
    }
}
```

### ExecutorError

```rust
/// Executor-level errors (not task failures).
///
/// These represent failures in the executor itself, not in task logic.
/// Task failures are returned as `TaskOutcome::Failed`.
#[derive(Debug, thiserror::Error)]
pub enum ExecutorError {
    /// Failed to spawn task (resource exhaustion, etc.).
    #[error("failed to spawn task: {0}")]
    SpawnFailed(String),

    /// Task panicked during execution.
    #[error("task panicked: {0}")]
    Panic(String),

    /// Internal executor error.
    #[error("executor error: {0}")]
    Internal(String),
}
```

### ExecutorConfig

```rust
/// Configuration for executor behavior.
#[derive(Debug, Clone)]
pub struct ExecutorConfig {
    /// Maximum concurrent tasks.
    pub max_concurrency: usize,

    /// Default task timeout.
    pub default_timeout: Duration,
}

impl Default for ExecutorConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 4,
            default_timeout: Duration::from_secs(300), // 5 minutes
        }
    }
}

impl ExecutorConfig {
    /// Create config with specific max concurrency.
    pub fn with_max_concurrency(mut self, n: usize) -> Self {
        self.max_concurrency = n;
        self
    }

    /// Create config with specific default timeout.
    pub fn with_default_timeout(mut self, timeout: Duration) -> Self {
        self.default_timeout = timeout;
        self
    }
}
```

---

## LocalExecutor Implementation

```rust
// libs/orchestrator/src/executor/local.rs

use std::collections::HashMap;
use std::sync::Arc;
use parking_lot::RwLock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::transport::{ClientConnector, ServerTransport, WorkerId};

/// Handle to a running task, used for cancellation.
struct RunningTask {
    handle: JoinHandle<()>,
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
/// 5. LocalExecutor forwards events to Scheduler via `event_tx`
pub struct LocalExecutor<S, C>
where
    S: ServerTransport,
    C: ClientConnector,
{
    config: ExecutorConfig,
    running_tasks: Arc<RwLock<HashMap<Uuid, RunningTask>>>,
    transport: Arc<S>,
    connector: C,
    registry: Arc<DagRegistry>,
    event_tx: mpsc::Sender<Event>,
}

impl<S, C> LocalExecutor<S, C>
where
    S: ServerTransport,
    C: ClientConnector,
{
    /// Create a new LocalExecutor with the given transport and connector.
    ///
    /// Starts a background task to forward events from transport to `event_tx`.
    pub async fn new(
        config: ExecutorConfig,
        transport: S,
        connector: C,
        registry: Arc<DagRegistry>,
        event_tx: mpsc::Sender<Event>,
    ) -> Result<Self, ExecutorError> {
        let transport = Arc::new(transport);

        // Background task: forward events from transport to Scheduler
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
        })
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
                        .run_once(&dag_name, &task_name, task_id, execution_id, execution_payload)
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
}
```

**Note:** Task execution, retry handling, and event emission are now handled by the `Worker` struct.
See the [Worker Struct](#worker-struct) section for details.

---

## Scheduler Integration

### Updated Scheduler Struct

```rust
/// Scheduler now generic on both StorageBackend and Executor.
pub struct Scheduler<B: StorageBackend, E: Executor> {
    backend: B,
    executor: E,
    config: SchedulerConfig,
    message_tx: Option<mpsc::Sender<Event>>,
}

impl<B: StorageBackend, E: Executor> Scheduler<B, E> {
    /// Create a new Scheduler with backend and executor.
    pub fn new(backend: B, executor: E, config: SchedulerConfig) -> Self {
        Self {
            backend,
            executor,
            config,
            message_tx: None,
        }
    }

    /// Builder method to set message sender.
    pub fn with_message_sender(mut self, tx: mpsc::Sender<Event>) -> Self {
        self.message_tx = Some(tx);
        self
    }
}
```

### tick() Implementation

```rust
impl<B: StorageBackend, E: Executor + Clone> Scheduler<B, E> {
    /// Run a single scheduling cycle.
    ///
    /// Finds ready tasks, executes them, and updates state.
    /// Returns after one batch of tasks completes.
    pub async fn tick(&self, execution_id: &ExecutionId) -> DagResult<bool> {
        // 1. Load execution, check terminal state
        let Some(execution) = self.get_execution(execution_id).await? else {
            return Err(SchedulerError::ExecutionNotFound(*execution_id));
        };
        if execution.status.is_terminal() {
            return Ok(false);
        }

        // 2. Load DAG and task states
        let dag = self.get_dag(&execution)?;
        let task_states = load_task_states(&self.backend, execution.id, &dag).await?;

        // 3. Find ready tasks
        let ready = find_ready_tasks(&dag, &task_states);
        if ready.is_empty() {
            // Check if done or stuck
            if let Some(status) = check_execution_status(&dag, &task_states) {
                self.update_status(execution_id, status).await?;
                return Ok(true);
            }
            return Ok(false);
        }

        // 4. Select batch of tasks to execute
        let batch: Vec<TaskId> = ready.into_iter()
            .take(self.executor.max_concurrency())
            .collect();

        // 5. Create event channel for lifecycle events
        let (event_tx, mut event_rx) = mpsc::channel(100);

        // 6. Spawn event forwarder (forwards to message_tx if configured)
        if let Some(ref msg_tx) = self.message_tx {
            let msg_tx = msg_tx.clone();
            tokio::spawn(async move {
                while let Some(event) = event_rx.recv().await {
                    let _ = msg_tx.send(event).await;
                }
            });
        }

        // 7. Execute tasks and collect results
        let mut handles = Vec::new();
        for task_id in &batch {
            let task = dag.tasks.get(task_id).unwrap();
            let task_state = task_states.iter()
                .find(|s| s.task_name == task.name)
                .unwrap();

            // Mark task as running in storage
            let mut updated_state = task_state.clone();
            mark_task_running(&mut updated_state);
            update_task_state(&self.backend, &updated_state).await?;

            let ctx = ExecutionContext {
                execution_id: execution.id,
                dag_name: execution.dag_name.clone(),
                attempt: updated_state.attempt,
                max_attempts: task.retry_config.max_attempts,
                timeout: None,
                event_tx: event_tx.clone(),
            };

            let executor = self.executor.clone();
            // Note: Task is borrowed, need to handle lifetime
            // Option 1: Clone task metadata needed for execution
            // Option 2: Use Arc<Task> in DAG
            // Option 3: Execute synchronously per task

            handles.push(tokio::spawn(async move {
                (task_id, executor.execute(&task, ctx).await)
            }));
        }

        // 8. Wait for batch completion
        let results = futures::future::join_all(handles).await;

        // 9. Update task states based on results
        for result in results {
            let (task_id, outcome) = result.map_err(|e| {
                SchedulerError::Internal(format!("task panicked: {}", e))
            })?;

            let mut task_state = task_states.iter()
                .find(|s| dag.tasks.get(&task_id).map(|t| &t.name) == Some(&s.task_name))
                .unwrap()
                .clone();

            match outcome {
                Ok(TaskOutcome::Completed(value)) => {
                    mark_task_completed(&mut task_state, value);
                }
                Ok(TaskOutcome::Failed { error, .. }) => {
                    mark_task_failed(&mut task_state, error);
                }
                Ok(TaskOutcome::TimedOut { duration_ms }) => {
                    mark_task_failed(&mut task_state, format!("timed out after {}ms", duration_ms));
                }
                Ok(TaskOutcome::Cancelled) => {
                    mark_task_failed(&mut task_state, "cancelled".to_string());
                }
                Err(e) => {
                    mark_task_failed(&mut task_state, e.to_string());
                }
            }

            update_task_state(&self.backend, &task_state).await?;
        }

        // 10. Update execution progress
        let task_states = load_task_states(&self.backend, execution.id, &dag).await?;
        let mut execution = execution;
        update_execution_progress(&mut execution, &task_states);

        // 11. Check for completion/failure
        if let Some(status) = check_execution_status(&dag, &task_states) {
            self.handle_terminal_status(&mut execution, status, &task_states).await?;
        } else {
            self.backend.set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            ).await?;
        }

        Ok(true)
    }
}
```

---

## Transport Traits

The transport layer abstracts how events flow between the Executor and Workers. Two separate traits handle the different roles:

- **ServerTransport**: Used by Executor to manage multiple worker connections
- **ClientTransport**: Used by Workers to communicate with the Executor

### ServerTransport (Executor side)

```rust
use futures::Stream;
use std::pin::Pin;

/// Event with worker identification for server-side routing.
pub struct WorkerEvent {
    pub worker_id: WorkerId,
    pub event: Event,
}

pub type WorkerEventStream = Pin<Box<dyn Stream<Item = Result<WorkerEvent, TransportError>> + Send>>;

/// Server-side transport for managing multiple worker connections.
///
/// The transport internally handles:
/// - Accepting new worker connections
/// - Tracking connections by WorkerId
/// - Routing events to specific workers
/// - Handling disconnections and reconnections
#[async_trait]
pub trait ServerTransport: Send + Sync + 'static {
    /// Send an event to a specific worker.
    async fn send(&self, event: Event, worker_id: WorkerId) -> Result<(), TransportError>;

    /// Receive events from all connected workers.
    /// The stream yields WorkerEvent which includes the worker_id.
    async fn recv(&self) -> Result<WorkerEventStream, TransportError>;

    /// Get list of currently connected workers.
    fn connected_workers(&self) -> Vec<WorkerId>;
}
```

### ClientTransport (Worker side)

```rust
pub type EventStream = Pin<Box<dyn Stream<Item = Result<Event, TransportError>> + Send>>;

/// Client-side transport for a single worker connection.
#[async_trait]
pub trait ClientTransport: Send + Sync + Clone + 'static {
    /// Send an event to the server (Executor).
    async fn send(&self, event: Event) -> Result<(), TransportError>;

    /// Receive events from the server.
    async fn recv(&self) -> Result<EventStream, TransportError>;
}
```

### ClientConnector (Factory for Client Transports)

```rust
/// Factory for creating client transports.
///
/// Used by LocalExecutor to create transports for spawned Workers.
/// Different implementations support different transport types:
/// - `WebSocketConnector`: Connects via WebSocket to a server address
/// - `ChannelClientFactory`: Returns channel-based clients (for testing)
#[async_trait]
pub trait ClientConnector: Send + Sync + Clone + 'static {
    /// The client transport type this connector creates.
    type Transport: ClientTransport;

    /// Create a new client transport for a worker.
    async fn connect(&self, worker_id: WorkerId) -> Result<Self::Transport, TransportError>;
}

/// WebSocket-based client connector.
#[derive(Clone)]
pub struct WebSocketConnector {
    pub server_addr: String,
}

impl WebSocketConnector {
    pub fn new(server_addr: impl Into<String>) -> Self {
        Self { server_addr: server_addr.into() }
    }
}

#[async_trait]
impl ClientConnector for WebSocketConnector {
    type Transport = WebSocketClientTransport;

    async fn connect(&self, worker_id: WorkerId) -> Result<Self::Transport, TransportError> {
        WebSocketClientTransport::connect(&self.server_addr, worker_id).await
    }
}
```

### TransportError

```rust
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("connection failed: {0}")]
    ConnectionFailed(String),

    #[error("connection lost: {0}")]
    ConnectionLost(String),

    #[error("send failed: {0}")]
    SendFailed(String),

    #[error("recv failed: {0}")]
    RecvFailed(String),

    #[error("worker not found: {0}")]
    WorkerNotFound(WorkerId),

    #[error("serialization error: {0}")]
    Serialization(String),
}
```

### WebSocket Implementation

#### WebSocketServerTransport

Server-side transport that manages the WebSocket listener and all worker connections internally.

```rust
/// Unique identifier for a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkerId(pub Uuid);

/// Server-side WebSocket transport.
///
/// Manages listener and all worker connections internally.
pub struct WebSocketServerTransport {
    listener: TcpListener,
    connections: Arc<RwLock<HashMap<WorkerId, WorkerConnection>>>,
    event_rx: mpsc::Receiver<WorkerEvent>,
    event_tx: mpsc::Sender<WorkerEvent>,
}

impl WebSocketServerTransport {
    /// Bind to an address and start accepting connections.
    /// Spawns background task to accept new workers.
    pub async fn bind(addr: &str) -> Result<Self, TransportError>;
}

#[async_trait]
impl ServerTransport for WebSocketServerTransport {
    async fn send(&self, event: Event, worker_id: WorkerId) -> Result<(), TransportError> {
        let connections = self.connections.read();
        let conn = connections.get(&worker_id)
            .ok_or_else(|| TransportError::WorkerNotFound(worker_id))?;
        conn.send(event).await
    }

    async fn recv(&self) -> Result<WorkerEventStream, TransportError> {
        // Returns stream from internal channel that aggregates all worker events
    }

    fn connected_workers(&self) -> Vec<WorkerId> {
        self.connections.read().keys().copied().collect()
    }
}
```

#### WebSocketClientTransport

Client-side transport for workers to connect to the Executor.

```rust
/// Client-side WebSocket transport.
#[derive(Clone)]
pub struct WebSocketClientTransport {
    sender: Arc<Mutex<WsSink>>,
    event_rx: Arc<SyncMutex<Option<mpsc::Receiver<Result<Event, TransportError>>>>>,
}

impl WebSocketClientTransport {
    /// Connect to the server and register with the given worker ID.
    pub async fn connect(url: &str, worker_id: WorkerId) -> Result<Self, TransportError>;
}

#[async_trait]
impl ClientTransport for WebSocketClientTransport {
    async fn send(&self, event: Event) -> Result<(), TransportError>;
    async fn recv(&self) -> Result<EventStream, TransportError>;
}
```

### Wire Protocol

```rust
/// Message sent over the WebSocket connection.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "msg_type", rename_all = "snake_case")]
pub enum TransportMessage {
    /// Worker registration (sent by worker on connect).
    Register { worker_id: WorkerId },
    /// Event message (bidirectional).
    Event { event: Event },
}
```

### Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                         Executor                             │
│  ┌───────────────────────────────────────────────────────┐  │
│  │            WebSocketServerTransport                    │  │
│  │  ┌─────────────────────────────────────────────────┐  │  │
│  │  │  connections: HashMap<WorkerId, Connection>     │  │  │
│  │  │  ┌─────────┐  ┌─────────┐  ┌─────────┐         │  │  │
│  │  │  │Worker A │  │Worker B │  │Worker C │         │  │  │
│  │  │  └────┬────┘  └────┬────┘  └────┬────┘         │  │  │
│  │  └───────┼────────────┼────────────┼──────────────┘  │  │
│  └──────────┼────────────┼────────────┼─────────────────┘  │
└─────────────┼────────────┼────────────┼─────────────────────┘
              │            │            │
         WebSocket    WebSocket    WebSocket
              │            │            │
        ┌─────┴─────┐ ┌────┴────┐ ┌────┴────┐
        │  Worker A │ │Worker B │ │Worker C │
        │  (Client) │ │(Client) │ │(Client) │
        └───────────┘ └─────────┘ └─────────┘
```

### Benefits

- **Clean separation**: Server manages connections, clients just send/receive
- **Internal routing**: ServerTransport handles routing by WorkerId internally
- **Connection management**: Accepts, tracks, and handles disconnections automatically
- **Same abstraction for all backends**: WebSocket, Kafka, Redis can all implement these traits
- **Executor is transport-agnostic**: Just uses `ServerTransport` trait

**Note:** K8s-specific considerations are defined in [DES-006](./006-k8s-executor.md).

### Channel Transport (Testing)

For unit tests, we use an in-memory channel-based transport that avoids network I/O:

```rust
/// Server-side of the channel transport.
pub struct ChannelServerTransport {
    event_rx: Mutex<Option<mpsc::Receiver<WorkerEvent>>>,
    event_tx: mpsc::Sender<WorkerEvent>,
}

impl ChannelServerTransport {
    /// Create a new channel transport pair.
    pub fn new() -> (Self, ChannelClientFactory) {
        let (event_tx, event_rx) = mpsc::channel(1000);
        let server = Self {
            event_rx: Mutex::new(Some(event_rx)),
            event_tx: event_tx.clone(),
        };
        let factory = ChannelClientFactory { event_tx };
        (server, factory)
    }
}

/// Factory for creating channel-based client transports.
#[derive(Clone)]
pub struct ChannelClientFactory {
    event_tx: mpsc::Sender<WorkerEvent>,
}

#[async_trait]
impl ClientConnector for ChannelClientFactory {
    type Transport = ChannelClientTransport;

    async fn connect(&self, worker_id: WorkerId) -> Result<Self::Transport, TransportError> {
        Ok(ChannelClientTransport {
            worker_id,
            event_tx: self.event_tx.clone(),
        })
    }
}

/// Client-side of the channel transport.
#[derive(Clone)]
pub struct ChannelClientTransport {
    worker_id: WorkerId,
    event_tx: mpsc::Sender<WorkerEvent>,
}
```

**Usage in tests:**

```rust
// Unit tests use channel transport (no network I/O)
let (transport, connector) = ChannelServerTransport::new();
let executor = LocalExecutor::new(config, transport, connector, registry, event_tx).await?;

// Integration tests use WebSocket transport
let transport = WebSocketServerTransport::bind("127.0.0.1:0").await?;
let connector = WebSocketConnector::new("ws://127.0.0.1:PORT");
let executor = LocalExecutor::new(config, transport, connector, registry, event_tx).await?;
```

---

## Worker Struct

The `Worker` struct encapsulates task execution logic. It's used by both LocalExecutor (in-process) and K8sExecutor (in K8s Jobs).

```rust
/// Worker executes tasks and reports results via transport.
pub struct Worker<T: ClientTransport> {
    transport: T,
    registry: Arc<DagRegistry>,
}

impl<T: ClientTransport> Worker<T> {
    pub fn new(transport: T, registry: Arc<DagRegistry>) -> Self {
        Self { transport, registry }
    }

    /// Execute a single task (one-shot mode, used by K8s Jobs).
    pub async fn run_once(
        &self,
        task_name: &str,
        execution_id: Uuid,
        payload: Value,
    ) -> Result<Value, WorkerError> {
        self.execute_task(task_name, execution_id, payload).await
    }

    /// Run continuously, processing task assignments (future: long-running workers).
    pub async fn run(&self) -> Result<(), WorkerError> {
        let mut stream = self.transport.subscribe().await?;
        while let Some(assignment) = stream.next().await {
            let TaskAssignment { task_name, execution_id, payload } = assignment?;
            self.execute_task(&task_name, execution_id, payload).await?;
        }
        Ok(())
    }

    async fn execute_task(
        &self,
        task_name: &str,
        execution_id: Uuid,
        payload: Value,
    ) -> Result<Value, WorkerError> {
        // Look up task in registry
        let task = self.registry
            .get_task(task_name)
            .ok_or_else(|| WorkerError::TaskNotFound(task_name.to_string()))?;

        // Emit TaskStarted
        self.transport.publish(Event::TaskStarted {
            execution_id,
            task_name: task_name.to_string(),
            dag_name: task.dag_name.clone(),
            // ...
        }).await?;

        // Execute task
        let result = task.execute(payload).await;

        // Emit result
        match &result {
            Ok(value) => {
                self.transport.publish(Event::TaskCompleted {
                    execution_id,
                    task_name: task_name.to_string(),
                    result: value.clone(),
                    // ...
                }).await?;
            }
            Err(e) => {
                self.transport.publish(Event::TaskFailed {
                    execution_id,
                    task_name: task_name.to_string(),
                    error: e.to_string(),
                    // ...
                }).await?;
            }
        }

        result.map_err(WorkerError::TaskFailed)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error("task not found: {0}")]
    TaskNotFound(String),

    #[error("task failed: {0}")]
    TaskFailed(#[from] TaskError),

    #[error("transport error: {0}")]
    Transport(#[from] TransportError),
}
```

### LocalExecutor uses Worker internally

```rust
impl LocalExecutor {
    async fn spawn_task(&self, task: &Task, ctx: ExecutionContext) {
        let worker = Worker::new(
            self.transport.clone(),
            self.registry.clone(),
        );
        let task_name = task.name.clone();
        let payload = task.payload.clone();
        let execution_id = ctx.execution_id;

        let handle = tokio::spawn(async move {
            worker.run_once(&task_name, execution_id, payload).await
        });

        // Track handle for cancellation
        self.running_tasks.write().insert(ctx.task_id, RunningTask {
            handle,
            cancellation_token: ctx.cancellation_token,
        });
    }
}
```

---

## Module Structure

```
libs/orchestrator/src/
├── executor/
│   ├── mod.rs          # Executor trait, ExecutorError, TaskOutcome
│   │                   # ExecutorConfig, ExecutionContext
│   ├── local.rs        # LocalExecutor<S, C> implementation
│   └── worker.rs       # Worker<T> struct
├── transport/
│   ├── mod.rs          # ServerTransport, ClientTransport, ClientConnector traits
│   │                   # WebSocketConnector, TransportError, WorkerEvent
│   ├── websocket.rs    # WebSocketServerTransport, WebSocketClientTransport
│   └── channel.rs      # ChannelServerTransport, ChannelClientFactory (testing)
├── scheduler/
│   ├── mod.rs          # Scheduler<B, E> with tick() integration
│   └── ...             # Existing modules unchanged
└── lib.rs              # Export executor, transport modules
```

---

## Implementation Tasks

### Transport Tasks

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES005-T01 | Define ServerTransport and ClientTransport traits | High | ✅ Done |
| DES005-T02 | Define TransportError, WorkerEvent, WorkerId types | High | ✅ Done |
| DES005-T03 | Implement WebSocketServerTransport and WebSocketClientTransport | High | ✅ Done |
| DES005-T04 | Unit tests for WebSocket transports | High | ✅ Done |
| DES005-T05 | Define ClientConnector trait | High | ✅ Done |
| DES005-T06 | Implement ChannelServerTransport and ChannelClientFactory | High | ✅ Done |

### Worker Tasks

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES005-W01 | Define Worker struct with ClientTransport | High | ✅ Done |
| DES005-W02 | Implement Worker::run_once() for one-shot execution | High | ✅ Done |
| DES005-W03 | Implement Worker::run() for continuous mode | Medium | ✅ Done |
| DES005-W04 | Unit tests for Worker | High | ✅ Done |

### LocalExecutor Tasks

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES005-E01 | Create executor module structure | High | ✅ Done |
| DES005-E02 | Define Executor trait with cancel_task() | High | ✅ Done |
| DES005-E03 | Define ExecutorError, TaskOutcome types | High | ✅ Done |
| DES005-E04 | Define ExecutorConfig, ExecutionContext with CancellationToken | High | ✅ Done |
| DES005-E05 | Implement LocalExecutor with Worker and ServerTransport | High | ✅ Done |
| DES005-E06 | Implement retry loop with backoff and cancellation | High | ✅ Done |
| DES005-E07 | Implement timeout handling with tokio::select! | Medium | ✅ Done |
| DES005-E08 | Implement cancel_task() for LocalExecutor | High | ✅ Done |
| DES005-E09 | Unit tests for LocalExecutor (including cancellation) | High | ✅ Done |
| DES005-E10 | Implement execute() for LocalExecutor | High | ✅ Done |
| DES005-E11 | Make LocalExecutor generic over `<S: ServerTransport, C: ClientConnector>` | High | ✅ Done |
| DES005-E12 | Add `execution_payload` to ExecutionContext | High | ✅ Done |

### Scheduler Integration Tasks

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES005-S01 | Update Scheduler to be generic on Executor | High | ✅ Done |
| DES005-S02 | Refactor LocalExecutor with generic transport | High | ✅ Done |
| DES005-S03 | Integration tests with Scheduler | High | 📋 Planning |
| DES005-S04 | Update lib.rs exports (executor, transport types) | Low | 📋 Planning |

### Event Flow Tasks (Critical for End-to-End)

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES003-06 | Scheduler receives events from Executor via `event_rx` | High | 📋 Planning |
| DES003-06 | Process TaskCompleted → transition task to Completed | High | 📋 Planning |
| DES003-06 | Process TaskFailed → handle retry or final failure | High | 📋 Planning |
| DES003-06 | Emit DAG-level events (DagStarted, DagCompleted, DagFailed) | High | 📋 Planning |

**Note:** DES003-06 is tracked in Trello: [Implement Scheduler Event Emission](https://trello.com/c/XSiqIn7c)

**Note:** K8sExecutor tasks are defined in [DES-006](./006-k8s-executor.md).

---

## Test Cases

### LocalExecutor Unit Tests

Tests use the channel transport to avoid network I/O:

```rust
use tokio_util::sync::CancellationToken;

/// Create a test executor with channel transport.
async fn create_test_executor() -> (
    LocalExecutor<ChannelServerTransport, ChannelClientFactory>,
    mpsc::Receiver<Event>,
) {
    let (transport, connector) = ChannelServerTransport::new();
    let registry = Arc::new(DagRegistry::new());
    let (event_tx, event_rx) = mpsc::channel(100);

    let executor = LocalExecutor::new(
        ExecutorConfig::default(),
        transport,
        connector,
        registry,
        event_tx,
    ).await.expect("failed to create test executor");

    (executor, event_rx)
}

fn make_ctx() -> ExecutionContext {
    let (tx, _rx) = mpsc::channel(10);
    ExecutionContext::new(
        Uuid::now_v7(),
        "test_dag",
        Uuid::now_v7(),
        "test_task",
        1,
        3,
        None,
        tx,
        CancellationToken::new(),
        json!({}),
    )
}

#[tokio::test]
async fn test_executor_starts_task() {
    let (executor, _event_rx) = create_test_executor().await;
    let task = mock_task("test", json!({"result": "ok"}));
    let ctx = make_ctx();

    // execute() returns Ok(()) immediately - task runs in background
    let result = executor.execute(&task, ctx).await;
    assert!(result.is_ok());

    // Task is now running
    assert_eq!(executor.running_count(), 1);
}

#[tokio::test]
async fn test_executor_capacity_limit() {
    let (transport, connector) = ChannelServerTransport::new();
    let registry = Arc::new(DagRegistry::new());
    let (event_tx, _event_rx) = mpsc::channel(100);

    let executor = LocalExecutor::new(
        ExecutorConfig::default().with_max_concurrency(1),
        transport,
        connector,
        registry,
        event_tx,
    ).await.unwrap();

    // Start first task
    let task = mock_slow_task("test1", Duration::from_secs(60));
    executor.execute(&task, make_ctx()).await.unwrap();

    // Second task should fail - executor at capacity
    let task2 = mock_task("test2", json!({}));
    let result = executor.execute(&task2, make_ctx()).await;
    assert!(matches!(result, Err(ExecutorError::SpawnFailed(_))));
}

#[tokio::test]
async fn test_executor_cancel_task() {
    let (executor, _event_rx) = create_test_executor().await;
    let task = mock_slow_task("test", Duration::from_secs(60));

    let ctx = make_ctx();
    let task_id = ctx.task_id;

    // Start task
    executor.execute(&task, ctx).await.unwrap();
    assert_eq!(executor.running_count(), 1);

    // Wait for task to start
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Force cancel
    let cancelled = executor.cancel_task(task_id).await.unwrap();
    assert!(cancelled);

    // Verify task is no longer running
    assert_eq!(executor.running_count(), 0);
}

#[tokio::test]
async fn test_executor_concurrency_methods() {
    let (executor, _event_rx) = create_test_executor().await;

    assert_eq!(executor.max_concurrency(), 4); // Default
    assert_eq!(executor.running_count(), 0);
    assert!(executor.has_capacity());
}
```

---

## Cancellation Model

The system supports two levels of cancellation:

### 1. Cooperative Cancellation (Graceful)

Tasks can check for cancellation and clean up:

```rust
// Inside a task implementation
async fn my_task(ctx: &ExecutionContext) -> TaskResult {
    for item in items {
        // Check for cancellation periodically
        if ctx.is_cancelled() {
            // Clean up resources
            cleanup().await;
            return Err(TaskError::cancelled("task cancelled"));
        }

        process(item).await?;
    }
    Ok(result)
}
```

### 2. Forceful Cancellation

If the task doesn't respond to cooperative cancellation within the grace period:

```rust
// Scheduler cancellation flow
async fn cancel_dag(&self, execution_id: ExecutionId) {
    let running_tasks = self.get_running_tasks(execution_id).await;

    for task_id in running_tasks {
        // 1. Signal cooperative cancellation via token
        if let Some(token) = self.cancellation_tokens.get(&task_id) {
            token.cancel();
        }

        // 2. Wait for grace period
        tokio::time::sleep(self.config.cancellation_grace_period).await;

        // 3. If still running, force cancel
        if self.executor.running_count() > 0 {
            let _ = self.executor.cancel_task(task_id).await;
        }
    }
}
```

### Backend-Specific Implementation

| Backend | Cooperative | Forceful |
|---------|-------------|----------|
| LocalExecutor | `CancellationToken.is_cancelled()` | `JoinHandle.abort()` |
| K8sExecutor ([DES-006](./006-k8s-executor.md)) | `CancellationToken.is_cancelled()` | Delete Kubernetes Job |

---

## Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Scheduler generic on Executor | `Scheduler<B, E>` | Follows existing `StorageBackend` pattern |
| `cancel_task()` in trait | Required method | Scheduler needs uniform cancellation API |
| Two-level cancellation | Cooperative + Forceful | Allows graceful cleanup when possible |
| `CancellationToken` in context | From `tokio_util` | Standard, well-tested approach |
| Task-level retries in Executor | Executor handles, not Scheduler | Clean separation of concerns |
| Batch execution in tick() | Wait for all tasks in batch | Simpler for Phase 0; can optimize later |
| EventSender per attempt | Create fresh for each retry | Isolates event channels per attempt |
| Executor needs Clone | Required for spawning tasks | Use `Arc` internally for shared state |
