---
title: "ADR-003: Orchestrator"
date: 2025-12-07
status: implemented
iteration: 6
author: Pergamini Team
tags: [adr, pctl, orchestrator, dag, events, abstract, macros, scheduler, executor]
priority: high
related_adrs: [ADR-001, ADR-002]
related_designs: [DES-001, DES-002, DES-003, DES-005, DES-006, DES-007, DES-008, DES-009]
changelog:
  - 2025-12-14 (v24): Retry model clarification - Scheduler owns retry decisions; added RetryPending status; removed will_retry from TaskFailed
  - 2025-12-14 (v23): Moved orchestration to crate root with submodules (initialization, input, resolution, retry, rollback, state_updates, validation)
  - 2025-12-14 (v22): Split scheduler module into submodules (handlers, execution, recovery, queries, messages, triggers)
  - 2025-12-13 (v21): Added DES-009 Scheduler Transactions design document (Worker state machine, event acks)
  - 2025-12-12 (v20): Added DES-008 Playground CLI design document
  - 2025-12-10 (v19): Added Application-Owned Event Loop design decision with justification
  - 2025-12-10 (v18): Added BackgroundTrigger to Phase 3 roadmap (DES-007)
  - 2025-12-10 (v17): Added DES-007 Task Input/Output Model design document
  - 2025-12-10 (v16): Added DES-006 K8sExecutor design document; split Executor designs (DES-005 trait+local, DES-006 k8s)
  - 2025-12-10 (v15): Added DES-005 Executor design document
  - 2025-12-10 (v14): DES-003 Scheduler implementation complete - all 17 tasks done; updated module structure to reflect actual implementation
  - 2025-12-09 (v13): Added task-level idempotency model and `#[rollback_task]` macro (DES003-16); forward tasks declare rollback via `rollback = fn_name`; compile-time validation for non-idempotent tasks
  - 2025-12-09 (v12): Event contract - consistent fields across all events (execution_id, dag_name, dag_version); changed task_id to Uuid (v7); added attempt/max_attempts to TaskStarted/TaskCompleted; added result to TaskCompleted; added tasks_completed to DagCompleted/DagFailed
  - 2025-12-09 (v11): Added Scheduler public API with lite builder pattern; added gRPC service architecture for future phases; updated implementation phases roadmap
  - 2025-12-09 (v10): Updated to reflect implementation progress; clarified Executor trait pattern for multiple backends (local, k8s); renamed execution.rs to orchestration.rs
  - 2025-12-08 (v9): Separated Scheduler and Executor responsibilities; added Storage Backend abstraction with trait/provider pattern
  - 2025-12-07 (v8): Changed rollback from separate DAG to inline tasks (rollback_for attribute)
  - 2025-12-07 (v7): Added DAG versioning for recovery compatibility
  - 2025-12-07 (v6): Added macro-based DAG definition with inventory auto-registration
  - 2025-12-07 (v5): Added retry tracking for tasks and DAGs, rollback DAG support
  - 2025-12-07 (v4): Added orchestrator schema for DAG persistence (dag_executions, dag_task_states)
  - 2025-12-07 (v3): Added TaskMessage for mid-task notifications, EventSender, message_type
  - 2025-12-07 (v2): Refactored to abstract DAG executor - no domain knowledge
  - 2025-12-07 (v1): Initial design for orchestrator crate
---

# ADR-003: Orchestrator

## Context

The control plane data model ([ADR-002](./002-data-model.md)) tracks tenant resources and provisioning status, but does not handle:
- Job scheduling and execution
- DAG-based task dependencies
- Parallel execution of independent tasks
- Retries and error handling
- Recovery from CLI crashes

These concerns belong in a separate `orchestrator` crate that can evolve independently. In Phase 0, the orchestrator is embedded in `pctl`. In the future, it can become a standalone service with a message queue.

**Key principle:** The orchestrator is completely abstract. It knows nothing about tenants, resources, or provisioning. It only knows about tasks, dependencies, and events with opaque payloads. The control plane is responsible for interpreting event payloads.

## Decision

Create an `orchestrator` crate that:
1. Provides a generic DAG executor (no domain knowledge)
2. Executes tasks with dependency resolution
3. Emits events with abstract JSON payloads
4. Uses channels (Phase 0) or queues (future) for communication

### Architecture

**Phase 0: Embedded in pctl**

```
pctl (CLI)
├── pergamini-control      -- DB models, queries (control plane)
│   └── event_handlers.rs  -- Interprets abstract events, updates DB
│
└── pergamini-orchestrator -- Generic DAG executor (no domain knowledge)
         │
         │ tokio channels (abstract JSON payloads)
         ▼
    Control plane receives events and:
    - Deserializes payload to domain types
    - Updates tenant_resources.status
    - Updates provisioning_operations.status
    - Writes audit_logs
```

**Future: Standalone gRPC service**

```
┌─────────────────────┐         gRPC          ┌─────────────────────┐
│   CLI (pctl)        │ ◄──────────────────► │  Orchestrator Svc   │
│                     │                       │                     │
│  - schedule()       │  ScheduleRequest      │  - Scheduler        │
│  - get_status()     │  GetStatusRequest     │  - tick() loop      │
│  - stream_progress()│  ProgressStream       │  - StorageBackend   │
│  - cancel()         │  CancelRequest        │  - Event emission   │
└─────────────────────┘                       └─────────────────────┘
                                                       │
                                                       │ Events (internal)
                                                       ▼
                                              ┌─────────────────────┐
                                              │  Control Plane Svc  │
                                              │  (interprets JSON)  │
                                              └─────────────────────┘
```

The Scheduler API (`schedule()`, `tick()`, `get_execution()`) maps directly to gRPC service methods, enabling:
- **Horizontal scaling**: Multiple service instances with distributed locks
- **Decoupled clients**: CLI, web UI, other services can query status
- **Long-running DAGs**: Service persists across client disconnects

### DAG Model (Abstract)

The orchestrator DAG is completely generic. Tasks have:
- A string identifier (for logging/debugging)
- Dependencies on other tasks
- An async executor function that returns a JSON payload
- No knowledge of what the task actually does

```rust
// pergamini-orchestrator/src/task.rs

/// A generic task in a DAG
pub struct Task {
    pub id: TaskId,
    pub name: String,                    // Human-readable name for logs
    pub depends_on: Vec<TaskId>,
    pub payload: serde_json::Value,      // Passed to events (control plane interprets)
    pub executor: BoxedExecutor,         // Async fn that returns Result<Value>
}

/// Task executor receives an EventSender for mid-task messages
/// Returns opaque JSON payload (merged with task.payload on completion)
pub type BoxedExecutor = Arc<
    dyn Fn(EventSender) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send>>
        + Send
        + Sync
>;

/// Sender for task messages - uses same channel as all events
/// Each message blocks until acknowledged by control plane
#[derive(Clone)]
pub struct EventSender {
    dag_id: DagId,
    task_id: TaskId,
    task_name: String,
    task_payload: serde_json::Value,
    tx: mpsc::Sender<AcknowledgedEvent>,
}

impl EventSender {
    /// Send a message and wait for acknowledgment
    pub async fn message(
        &self,
        message_type: impl Into<String>,
        payload: serde_json::Value,
    ) -> Result<(), AckError> {
        let (ack_tx, ack_rx) = oneshot::channel();

        self.tx.send(AcknowledgedEvent {
            event: Event::TaskMessage {
                dag_id: self.dag_id,
                task_id: self.task_id,
                task_name: self.task_name.clone(),
                message_type: message_type.into(),
                payload,
                timestamp: Utc::now(),
            },
            ack_tx,
        }).await.map_err(|_| AckError::ChannelClosed)?;

        // Block until control plane acknowledges
        match timeout(Duration::from_secs(30), ack_rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(AckError::HandlerDropped),
            Err(_) => Err(AckError::Timeout),
        }
    }
}

/// DAG is a collection of tasks with dependencies and retry configuration
pub struct Dag {
    pub name: String,
    pub tasks: HashMap<TaskId, Task>,

    // DAG-level retry config
    pub max_attempts: u32,          // Max DAG retries (1 = no retry)
    pub is_idempotent: bool,        // Safe to re-run entire DAG?
    pub rollback_dag: Option<String>, // DAG to run before retry
}

impl Dag {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            tasks: HashMap::new(),
            max_attempts: 1,
            is_idempotent: false,
            rollback_dag: None,
        }
    }

    /// Allow DAG retry (requires idempotent or rollback)
    pub fn with_retry(mut self, max_attempts: u32) -> Self {
        assert!(
            self.is_idempotent || self.rollback_dag.is_some(),
            "DAG retry requires is_idempotent=true or rollback_dag"
        );
        self.max_attempts = max_attempts;
        self
    }

    pub fn idempotent(mut self) -> Self {
        self.is_idempotent = true;
        self
    }

    pub fn with_rollback(mut self, rollback_dag_name: impl Into<String>) -> Self {
        self.rollback_dag = Some(rollback_dag_name.into());
        self
    }

    pub fn add_task(&mut self, task: Task) -> TaskId {
        let id = task.id;
        self.tasks.insert(id, task);
        id
    }

    pub fn task_count(&self) -> usize {
        self.tasks.len()
    }

    /// Get tasks that are ready to run (all dependencies completed)
    pub fn ready_tasks(&self, completed: &HashSet<TaskId>) -> Vec<&Task> {
        self.tasks
            .values()
            .filter(|t| !completed.contains(&t.id))
            .filter(|t| t.depends_on.iter().all(|dep| completed.contains(dep)))
            .collect()
    }

    /// Mark a task as completed (for recovery)
    pub fn mark_completed(&mut self, task_id: TaskId) {
        // Implementation: track in separate completed set
    }

    pub fn mark_failed(&mut self, task_id: TaskId) {
        // Implementation: track in separate failed set
    }
}
```

### Domain DAGs (Macro-Based Definition)

DAGs are defined declaratively using proc macros. Key decisions:

| Decision | Rationale |
|----------|-----------|
| **Proc macros** (`#[dag]`, `#[task]`, `#[rollback_task]`) | Zero boilerplate, declarative, compile-time validation |
| **Auto-registration** via `inventory` | Tasks self-register at link time, no manual wiring |
| **Versioning** (`version = "1.0"`) | Ensures recovery compatibility after code deploys |
| **Forward task declares rollback** (`rollback = fn`) | Enables compile-time validation that non-idempotent tasks have rollbacks |
| **Separate `#[rollback_task]` macro** | Clear distinction, rollback tasks are implicitly idempotent, only run during rollback |

See [DES-001: DAG Definition Types](../designs/001-dag-types.md) and [DES003-16: Task-Level Idempotency](../designs/004-task-idempotency-rollback.md) for full specification.

**Example:**

```rust
#[dag(name = "provision", version = "1.0", retry = 2)]
pub struct ProvisionDag {
    pub tenant_id: Uuid,
    pub neon: NeonClient,
    pub s3: S3Client,
}

// Forward task with rollback - compile-time validated
#[task(dag = ProvisionDag, rollback = delete_database)]
pub async fn create_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult { ... }

// Rollback task - implicitly idempotent, only runs during rollback
#[rollback_task(dag = ProvisionDag)]
pub async fn delete_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult { ... }

// Idempotent task - no rollback needed
#[task(dag = ProvisionDag, depends_on = [create_database], idempotent = true)]
pub async fn run_migrations(ctx: &ProvisionDag, events: EventSender) -> TaskResult { ... }
```

**Usage:**

```rust
let dag = ProvisionDag::new(tenant_id, neon, s3).into_dag();
executor.run(dag).await?;
```

**Provisioning DAG (visual):**

```
┌──────────────────┐   ┌──────────────────┐
│  create_database │   │  create_s3_bucket│
└────────┬─────────┘   └────────┬─────────┘
         │                      │
         │ (parallel)           │
         ▼                      │
┌──────────────────┐            │
│  run_migrations  │            │
└────────┬─────────┘            │
         │                      │
         └──────────────────────┘
                    │
                    ▼
         ┌──────────────────┐
         │     finalize     │
         └──────────────────┘
```

### Payload Lifecycle

The `#[payload]` attribute defines the **initial payload** sent with `TaskStarted`. The task's return value provides **result metadata** that gets merged on `TaskCompleted`:

| Event | Payload |
|-------|---------|
| `TaskStarted` | Initial payload from `#[payload]` attribute |
| `TaskCompleted` | Initial payload merged with task return value |

This allows control plane to receive both context (what this task relates to) and result (what it produced).

### Event Model (Abstract)

The orchestrator emits events with **opaque JSON payloads**. It doesn't know or care what's in the payload - that's the control plane's responsibility to interpret.

Events use an acknowledgment pattern to ensure state is persisted before the orchestrator proceeds.

**Acknowledgment flow:**

```
Orchestrator                    Control Plane                     Database
     │                               │                               │
     │  Event { payload: JSON }      │                               │
     ├──────────────────────────────▶│                               │
     │                               │  (deserialize payload)        │
     │                               │  UPDATE tenant_resources      │
     │                               ├──────────────────────────────▶│
     │                               │                               │
     │                               │◀─────────── COMMIT ───────────┤
     │                               │                               │
     │◀─────────── Ack ──────────────┤                               │
     │                               │                               │
     │  (proceed to next task)       │                               │
```

**Why acknowledgments matter:**

Without acks, if the event handler crashes after the orchestrator marks a task complete but before persisting, resume would see the resource as "pending" while dependent tasks already ran.

#### Event Contract

All events share a consistent base contract for correlation and tracing:

| Field | Type | Description | Present In |
|-------|------|-------------|------------|
| `execution_id` | `Uuid` (v7) | Unique execution instance ID | All events |
| `dag_name` | `String` | Name of the DAG definition | All events |
| `dag_version` | `String` | Version of the DAG definition | All DAG events |
| `payload` | `Value` | Opaque JSON for control plane | All events |
| `timestamp` | `DateTime<Utc>` | When event was emitted | All events |

Task events additionally include:

| Field | Type | Description |
|-------|------|-------------|
| `task_id` | `Uuid` (v7) | Unique task identifier within DAG |
| `task_name` | `String` | Human-readable task name |

**Design rationale:**
- `execution_id` and `task_id` use UUIDv7 - time-ordered, no collision in distributed systems
- `dag_name` on every event - allows consumers to route/filter without maintaining state
- `dag_version` on all DAG events - critical for tracking which version completed/failed
- Consistent `attempt`/`max_attempts` on task lifecycle events - enables progress display ("attempt 2/3")

```rust
// pergamini-orchestrator/src/events.rs

/// Events emitted by the orchestrator.
///
/// Every variant includes:
/// - `execution_id` - Unique identifier for this DAG execution instance
/// - `dag_name` - Name of the DAG being executed
/// - `payload` - Opaque JSON data for the control plane
/// - `timestamp` - When the event was emitted
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    /// DAG execution started.
    DagStarted {
        execution_id: Uuid,
        dag_name: String,
        dag_version: String,
        task_count: usize,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// DAG completed successfully.
    DagCompleted {
        execution_id: Uuid,
        dag_name: String,
        dag_version: String,
        tasks_completed: usize,         // Always equals task_count on success
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// DAG failed (one or more tasks exhausted retries).
    DagFailed {
        execution_id: Uuid,
        dag_name: String,
        dag_version: String,
        tasks_completed: usize,         // How many succeeded before failure
        failed_tasks: Vec<String>,      // Task names that failed (for display)
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Task started execution.
    TaskStarted {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        attempt: u32,                   // Which attempt (1-indexed)
        max_attempts: u32,              // Total allowed attempts
        payload: serde_json::Value,     // Task input payload
        timestamp: DateTime<Utc>,
    },

    /// Task completed successfully.
    TaskCompleted {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        attempt: u32,                   // Which attempt succeeded
        result: serde_json::Value,      // Task output/result
        payload: serde_json::Value,     // Original task input payload
        timestamp: DateTime<Utc>,
    },

    /// Task failed (may or may not retry).
    TaskFailed {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        error: String,
        attempt: u32,
        max_attempts: u32,
        will_retry: bool,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Task retrying after failure.
    TaskRetrying {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        attempt: u32,                   // Next attempt number (1-indexed)
        max_attempts: u32,              // Total allowed attempts
        delay_ms: u64,                  // Delay before retry in milliseconds
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },

    /// Task emitted a message (control plane decides how to handle).
    TaskMessage {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        message_type: String,           // e.g., "progress", "checkpoint", "notification"
        payload: serde_json::Value,     // Message-specific data
        timestamp: DateTime<Utc>,
    },
}
```

#### Event Lifecycle Summary

| Event | When Emitted | Key Fields |
|-------|--------------|------------|
| `DagStarted` | Before first task runs | `dag_version`, `task_count` |
| `DagCompleted` | All tasks completed successfully | `dag_version`, `tasks_completed` |
| `DagFailed` | DAG cannot continue (tasks failed, no more retries) | `dag_version`, `tasks_completed`, `failed_tasks` |
| `TaskStarted` | Task begins execution | `attempt`, `max_attempts` |
| `TaskCompleted` | Task succeeds | `attempt`, `result` |
| `TaskFailed` | Task fails (may retry) | `attempt`, `max_attempts`, `will_retry`, `error` |
| `TaskRetrying` | Task will retry after delay | `attempt` (next), `max_attempts`, `delay_ms` |
| `TaskMessage` | Task emits progress/checkpoint | `message_type`, message `payload` |

#### Payload Semantics

| Field | Contains | Example |
|-------|----------|---------|
| DAG `payload` | DAG input context | `{"tenant_id": "...", "operation_id": "..."}` |
| Task `payload` | Task input context | `{"tenant_id": "...", "resource_type": "database"}` |
| Task `result` | Task output data | `{"db_url": "...", "connection_id": "..."}` |
| Message `payload` | Message-specific | `{"percent": 50}` or `{"checkpoint_id": "..."}` |

```rust
/// Event with acknowledgment channel
pub struct AcknowledgedEvent {
    pub event: Event,
    pub ack_tx: oneshot::Sender<Result<(), AckError>>,
}

#[derive(Debug, Error)]
pub enum AckError {
    #[error("channel closed")]
    ChannelClosed,
    #[error("handler dropped")]
    HandlerDropped,
    #[error("handler failed: {0}")]
    HandlerFailed(String),
    #[error("timeout")]
    Timeout,
}
```

### Event Handlers (in Control Plane)

The control plane handles each event variant and interprets the payload:

```rust
// pctl/src/event_handlers.rs
use pergamini_orchestrator::{Event, DagId, TaskId};

/// Payload for DAG-level events
#[derive(Deserialize)]
pub struct DagPayload {
    pub operation_id: Uuid,
    pub tenant_id: Uuid,
}

/// Payload for task-level events
#[derive(Deserialize)]
pub struct TaskPayload {
    pub tenant_id: Uuid,
    pub resource_type: String,
    #[serde(default)]
    pub metadata: serde_json::Value,
}

/// Handle event from orchestrator - match on variant, deserialize payload
pub async fn handle_event(event: Event, pool: &PgPool) -> Result<(), Error> {
    match event {
        Event::DagStarted { payload, .. } => {
            let p: DagPayload = serde_json::from_value(payload)?;
            sqlx::query!(
                "UPDATE control.provisioning_operations
                 SET status = 'running', started_at = NOW()
                 WHERE id = $1",
                p.operation_id
            ).execute(pool).await?;
        }

        Event::DagCompleted { payload, .. } => {
            let p: DagPayload = serde_json::from_value(payload)?;
            sqlx::query!(
                "UPDATE control.provisioning_operations
                 SET status = 'completed', completed_at = NOW()
                 WHERE id = $1",
                p.operation_id
            ).execute(pool).await?;

            sqlx::query!(
                "UPDATE control.tenants
                 SET status = 'active', provisioned_at = NOW()
                 WHERE id = $1",
                p.tenant_id
            ).execute(pool).await?;
        }

        Event::DagFailed { payload, .. } => {
            let p: DagPayload = serde_json::from_value(payload)?;
            sqlx::query!(
                "UPDATE control.provisioning_operations
                 SET status = 'failed', completed_at = NOW()
                 WHERE id = $1",
                p.operation_id
            ).execute(pool).await?;
        }

        Event::TaskStarted { payload, .. } => {
            let p: TaskPayload = serde_json::from_value(payload)?;
            sqlx::query!(
                "UPDATE control.tenant_resources
                 SET status = 'provisioning'
                 WHERE tenant_id = $1 AND resource_type = $2",
                p.tenant_id,
                p.resource_type
            ).execute(pool).await?;
        }

        Event::TaskCompleted { payload, .. } => {
            let p: TaskPayload = serde_json::from_value(payload)?;
            sqlx::query!(
                "UPDATE control.tenant_resources
                 SET status = 'provisioned', metadata = $3, provisioned_at = NOW()
                 WHERE tenant_id = $1 AND resource_type = $2",
                p.tenant_id,
                p.resource_type,
                p.metadata
            ).execute(pool).await?;

            sqlx::query!(
                "UPDATE control.provisioning_operations
                 SET resources_completed = resources_completed + 1
                 WHERE tenant_id = $1 AND status = 'running'",
                p.tenant_id
            ).execute(pool).await?;
        }

        Event::TaskFailed { payload, error, will_retry, .. } => {
            let p: TaskPayload = serde_json::from_value(payload)?;
            if !will_retry {
                // Only mark as failed if we won't retry
                sqlx::query!(
                    "UPDATE control.tenant_resources
                     SET status = 'failed', error_message = $3
                     WHERE tenant_id = $1 AND resource_type = $2",
                    p.tenant_id,
                    p.resource_type,
                    error
                ).execute(pool).await?;

                sqlx::query!(
                    "UPDATE control.provisioning_operations
                     SET resources_failed = resources_failed + 1
                     WHERE tenant_id = $1 AND status = 'running'",
                    p.tenant_id
                ).execute(pool).await?;
            }
        }

        Event::TaskRetrying { .. } => {
            // Log only, no state change
        }

        Event::TaskMessage { message_type, payload, task_name, .. } => {
            // Control plane decides how to handle based on message_type
            match message_type.as_str() {
                "progress" => {
                    // Log progress, optionally update UI
                    tracing::info!(task = %task_name, payload = ?payload, "Task progress");
                }
                "checkpoint" => {
                    // Persist checkpoint data for recovery
                    // Could store in provisioning_operations.metadata
                }
                _ => {
                    tracing::debug!(task = %task_name, msg_type = %message_type, "Task message");
                }
            }
        }
    }

    Ok(())
}
```

### Executor (Generic)

The executor runs tasks respecting dependencies. It emits events with payloads provided by tasks:

```rust
// pergamini-orchestrator/src/executor.rs

pub struct Executor {
    dag_id: DagId,
    dag: Dag,
    dag_payload: serde_json::Value,  // Passed to DAG-level events
    event_tx: mpsc::Sender<AcknowledgedEvent>,
    max_parallelism: usize,
    retry_config: RetryConfig,
}

impl Executor {
    pub fn new(
        dag: Dag,
        dag_payload: serde_json::Value,
        event_tx: mpsc::Sender<AcknowledgedEvent>,
    ) -> Self {
        Self {
            dag_id: DagId(rand::random()),
            dag,
            dag_payload,
            event_tx,
            max_parallelism: 4,
            retry_config: RetryConfig::default(),
        }
    }

    pub async fn run(&mut self) -> Result<(), ExecutorError> {
        let mut completed = HashSet::new();
        let mut failed = Vec::new();

        // Emit DagStarted
        self.send_event(Event::DagStarted {
            dag_id: self.dag_id,
            task_count: self.dag.task_count(),
            payload: self.dag_payload.clone(),
            timestamp: Utc::now(),
        }).await?;

        loop {
            let ready = self.dag.ready_tasks(&completed);

            if ready.is_empty() {
                if completed.len() == self.dag.task_count() {
                    // All done - emit DagCompleted
                    self.send_event(Event::DagCompleted {
                        dag_id: self.dag_id,
                        payload: self.dag_payload.clone(),
                        timestamp: Utc::now(),
                    }).await?;
                    return Ok(());
                } else {
                    // Blocked by failures - emit DagFailed
                    self.send_event(Event::DagFailed {
                        dag_id: self.dag_id,
                        failed_tasks: failed,
                        payload: self.dag_payload.clone(),
                        timestamp: Utc::now(),
                    }).await?;
                    return Err(ExecutorError::Blocked);
                }
            }

            // Run ready tasks in parallel
            let handles: Vec<_> = ready
                .into_iter()
                .take(self.max_parallelism)
                .map(|task| self.spawn_task(task))
                .collect();

            for handle in handles {
                match handle.await? {
                    TaskResult::Completed(id) => { completed.insert(id); }
                    TaskResult::Failed(id) => { failed.push(id); }
                }
            }
        }
    }

    async fn spawn_task(&self, task: &Task) -> JoinHandle<TaskResult> {
        let dag_id = self.dag_id;
        let task_id = task.id;
        let task_name = task.name.clone();
        let task_payload = task.payload.clone();
        let executor = task.executor.clone();
        let event_tx = self.event_tx.clone();
        let retry_config = self.retry_config.clone();

        tokio::spawn(async move {
            // Create EventSender for this task (uses same channel)
            let event_sender = EventSender {
                dag_id,
                task_id,
                task_name: task_name.clone(),
                task_payload: task_payload.clone(),
                tx: event_tx.clone(),
            };

            // Emit TaskStarted
            send_event(&event_tx, Event::TaskStarted {
                dag_id,
                task_id,
                task_name: task_name.clone(),
                payload: task_payload.clone(),
                timestamp: Utc::now(),
            }).await;

            // Execute with retries
            let mut attempt = 1;
            loop {
                // Pass EventSender to executor for mid-task messages
                match executor(event_sender.clone()).await {
                    Ok(result_payload) => {
                        // Merge task payload with result
                        let final_payload = merge_payloads(task_payload, result_payload);
                        send_event(&event_tx, Event::TaskCompleted {
                            dag_id,
                            task_id,
                            task_name,
                            payload: final_payload,
                            timestamp: Utc::now(),
                        }).await;
                        return TaskResult::Completed(task_id);
                    }
                    Err(e) => {
                        let will_retry = attempt < retry_config.max_attempts;
                        send_event(&event_tx, Event::TaskFailed {
                            dag_id,
                            task_id,
                            task_name: task_name.clone(),
                            error: e.to_string(),
                            attempt,
                            max_attempts: retry_config.max_attempts,
                            will_retry,
                            payload: task_payload.clone(),
                            timestamp: Utc::now(),
                        }).await;

                        if will_retry {
                            let delay = retry_config.delay_for(attempt);
                            send_event(&event_tx, Event::TaskRetrying {
                                dag_id,
                                task_id,
                                task_name: task_name.clone(),
                                attempt: attempt + 1,
                                delay,
                                payload: task_payload.clone(),
                                timestamp: Utc::now(),
                            }).await;
                            tokio::time::sleep(delay).await;
                            attempt += 1;
                        } else {
                            return TaskResult::Failed(task_id);
                        }
                    }
                }
            }
        })
    }

    async fn send_event(&self, event: Event) -> Result<(), ExecutorError> {
        send_event(&self.event_tx, event).await
    }
}

/// Send event and wait for acknowledgment
async fn send_event(tx: &mpsc::Sender<AcknowledgedEvent>, event: Event) -> Result<(), ExecutorError> {
    let (ack_tx, ack_rx) = oneshot::channel();
    tx.send(AcknowledgedEvent { event, ack_tx }).await
        .map_err(|_| ExecutorError::ChannelClosed)?;

    match timeout(Duration::from_secs(30), ack_rx).await {
        Ok(Ok(Ok(()))) => Ok(()),
        Ok(Ok(Err(e))) => Err(ExecutorError::HandlerFailed(e)),
        Ok(Err(_)) => Err(ExecutorError::HandlerDropped),
        Err(_) => Err(ExecutorError::AckTimeout),
    }
}

enum TaskResult {
    Completed(TaskId),
    Failed(TaskId),
}
```

### Persistence Schema

The orchestrator persists DAG execution state to enable recovery after crashes:

```sql
-- Orchestrator schema (separate from control plane)
CREATE SCHEMA IF NOT EXISTS orchestrator;

-- Track DAG execution state
CREATE TABLE orchestrator.dag_executions (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    dag_id BIGINT NOT NULL,                    -- Matches DagId from executor
    dag_name VARCHAR(100) NOT NULL,            -- e.g., "provision", "deprovision"
    dag_version VARCHAR(20) NOT NULL,          -- e.g., "1.0" - for recovery compatibility
    status VARCHAR(20) NOT NULL DEFAULT 'running',
    task_count INTEGER NOT NULL,
    tasks_completed INTEGER NOT NULL DEFAULT 0,
    tasks_failed INTEGER NOT NULL DEFAULT 0,

    -- DAG retry tracking
    attempt INTEGER NOT NULL DEFAULT 1,        -- Current DAG attempt
    max_attempts INTEGER NOT NULL DEFAULT 1,   -- Max DAG retries (1 = no retry)
    is_idempotent BOOLEAN NOT NULL DEFAULT false,
    has_rollback BOOLEAN NOT NULL DEFAULT false, -- True if any task has rollback_for

    payload JSONB NOT NULL,                    -- dag_payload for recovery
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,

    CONSTRAINT dag_status_check CHECK (status IN ('running', 'completed', 'failed', 'rolled_back')),
    -- Can only retry if idempotent OR has rollback tasks
    CONSTRAINT dag_retry_check CHECK (
        max_attempts = 1 OR is_idempotent = true OR has_rollback = true
    )
);

-- Track individual task states within a DAG
CREATE TABLE orchestrator.dag_task_states (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    dag_execution_id UUID NOT NULL REFERENCES orchestrator.dag_executions(id) ON DELETE CASCADE,
    task_id BIGINT NOT NULL,                   -- Matches TaskId from executor
    task_name VARCHAR(100) NOT NULL,
    is_rollback BOOLEAN NOT NULL DEFAULT false, -- True if this is a rollback task
    rollback_for_task VARCHAR(100),            -- Name of forward task (if is_rollback)
    status VARCHAR(20) NOT NULL DEFAULT 'pending',
    payload JSONB NOT NULL,                    -- task payload
    result_payload JSONB,                      -- returned on completion
    error TEXT,

    -- Task retry tracking
    attempt INTEGER NOT NULL DEFAULT 0,        -- Current attempt (0 = not started)
    max_attempts INTEGER NOT NULL DEFAULT 3,   -- Max task retries

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,

    CONSTRAINT task_status_check CHECK (status IN ('pending', 'running', 'completed', 'failed')),
    CONSTRAINT dag_task_unique UNIQUE (dag_execution_id, task_id)
);

-- Index for finding incomplete DAGs
CREATE INDEX idx_dag_executions_status ON orchestrator.dag_executions(status)
    WHERE status = 'running';
```

**DAG Retry Rules:**
- `max_attempts = 1` → No DAG-level retry (default)
- `max_attempts > 1` requires EITHER:
  - `is_idempotent = true` → Safe to re-run entire DAG
  - `has_rollback = true` → Run rollback tasks first (reverse order), then retry

**State updates:**
- `DagStarted` → INSERT into `dag_executions`, INSERT all tasks into `dag_task_states` as 'pending'
- `TaskStarted` → UPDATE task status to 'running', increment `attempt`, set `started_at`
- `TaskCompleted` → UPDATE task status to 'completed', store `result_payload`
- `TaskFailed` → UPDATE task `attempt`, if `attempt >= max_attempts` set status to 'failed'
- `TaskRetrying` → Keep status as 'running', increment `attempt`
- `DagCompleted` → UPDATE dag_execution status to 'completed'
- `DagFailed` → If `attempt < max_attempts`, trigger rollback or reset; else status = 'failed'

### Retry Strategy

Failed tasks are retried with exponential backoff:

```rust
pub struct RetryConfig {
    pub max_attempts: u32,
    pub initial_delay: Duration,
    pub max_delay: Duration,
    pub backoff_multiplier: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(60),
            backoff_multiplier: 2.0,
        }
    }
}
```

### Recovery

Recovery loads DAG state from the `orchestrator` schema and rebuilds the DAG with completed tasks marked:

```rust
// pergamini-orchestrator/src/recovery.rs

pub async fn find_incomplete_dag(pool: &PgPool) -> Result<Option<DagExecution>, Error> {
    sqlx::query_as!(
        DagExecution,
        "SELECT * FROM orchestrator.dag_executions WHERE status = 'running' LIMIT 1"
    ).fetch_optional(pool).await
}

pub async fn load_task_states(
    pool: &PgPool,
    dag_execution_id: Uuid,
) -> Result<Vec<TaskState>, Error> {
    sqlx::query_as!(
        TaskState,
        "SELECT * FROM orchestrator.dag_task_states WHERE dag_execution_id = $1",
        dag_execution_id
    ).fetch_all(pool).await
}

// pctl/src/recovery.rs (domain-specific)

pub async fn resume_operation(
    pool: &PgPool,
    clients: &ProvisioningClients,
) -> Result<Option<(Dag, serde_json::Value)>, Error> {
    // Find incomplete DAG execution
    let Some(dag_exec) = find_incomplete_dag(pool).await? else {
        return Ok(None);
    };

    // Load task states
    let task_states = load_task_states(pool, dag_exec.id).await?;

    // Extract tenant_id from dag payload to rebuild DAG
    let dag_payload: DagPayload = serde_json::from_value(dag_exec.payload.clone())?;

    // Rebuild DAG (domain-specific)
    let mut dag = provision_dag(dag_payload.tenant_id, clients);

    // Mark completed/failed tasks based on persisted state
    for task_state in task_states {
        match task_state.status.as_str() {
            "completed" => dag.mark_completed(TaskId(task_state.task_id as u64)),
            "failed" => dag.mark_failed(TaskId(task_state.task_id as u64)),
            _ => {} // pending/running tasks will be re-run
        }
    }

    Ok(Some((dag, dag_exec.payload)))
}
```

**Recovery scenarios:**
- **Task was 'running' when crash occurred** → Re-run (idempotent tasks required)
- **Task was 'completed'** → Skip, use stored `result_payload`
- **Task was 'failed'** → Skip (DAG will fail or use fallback)
- **Task was 'pending'** → Run normally when dependencies complete

### CLI Integration

The CLI wires together the abstract orchestrator with domain-specific handlers:

```rust
// pctl/src/commands/tenant.rs

pub async fn provision(tenant_id: Uuid, resume: bool) -> Result<()> {
    let pool = get_pool().await?;
    let clients = ProvisioningClients::new().await?;

    // Build or resume DAG (domain-specific)
    let (dag, operation_id) = if resume {
        let op = find_incomplete_operation(&pool, tenant_id).await?;
        let dag = resume_operation(op.id, &pool, &clients).await?;
        (dag, op.id)
    } else {
        // Create operation and resource records in control plane
        let op = create_operation(&pool, tenant_id, "provision").await?;
        create_resource(&pool, tenant_id, "neon_database").await?;
        create_resource(&pool, tenant_id, "s3_bucket").await?;
        create_resource(&pool, tenant_id, "auth_connection").await?;

        // Build fresh DAG
        let dag = provision_dag(tenant_id, &clients);
        (dag, op.id)
    };

    // DAG-level payload (passed to DagStarted, DagCompleted, DagFailed)
    let dag_payload = serde_json::json!({
        "operation_id": operation_id,
        "tenant_id": tenant_id,
    });

    // Set up event channel
    let (event_tx, mut event_rx) = mpsc::channel::<AcknowledgedEvent>(100);

    // Spawn event handler (control plane interprets payloads)
    let pool_clone = pool.clone();
    tokio::spawn(async move {
        while let Some(ack_event) = event_rx.recv().await {
            let result = handle_event(ack_event.event, &pool_clone).await;
            // Send acknowledgment back to orchestrator
            let _ = ack_event.ack_tx.send(result.map_err(|e| AckError::HandlerFailed(e.to_string())));
        }
    });

    // Run generic executor with DAG payload
    let mut executor = Executor::new(dag, dag_payload, event_tx);
    executor.run().await?;

    println!("Tenant {} provisioned successfully", tenant_id);
    Ok(())
}
```

---

## Crate Structure

The orchestrator crate is generic; domain-specific code lives in pctl:

```
packages/
└── orchestrator/                    -- Generic DAG executor (no domain knowledge)
    ├── Cargo.toml
    └── src/
        ├── lib.rs
        ├── dag.rs                   -- DAG data structure
        ├── task.rs                  -- Task (id, name, deps, executor fn)
        ├── executor.rs              -- Generic executor
        ├── events.rs                -- Event, TaskStatus, AcknowledgedEvent
        └── retry.rs                 -- Retry with exponential backoff

apps/
└── pctl/                            -- Domain-specific provisioning
    ├── Cargo.toml
    └── src/
        ├── main.rs
        ├── commands/
        │   ├── mod.rs
        │   └── tenant.rs            -- CLI commands (provision, deprovision)
        ├── dags/
        │   ├── mod.rs
        │   ├── provision.rs         -- Build provisioning DAG
        │   └── deprovision.rs       -- Build deprovisioning DAG
        ├── event_handlers.rs        -- Interpret payloads, update DB
        ├── recovery.rs              -- Resume incomplete operations
        └── clients/
            ├── mod.rs
            ├── neon.rs              -- Neon API client
            └── s3.rs                -- S3 client
```

**Key separation:**
- `pergamini-orchestrator`: Generic. No UUIDs, no tenants, no resources. Just tasks, DAGs, events.
- `pctl`: Domain-specific. Knows about tenants, resources, Neon, S3. Builds DAGs, interprets payloads.

---

## Scheduler vs Executor Separation

The orchestrator separates **scheduling** (what to run) from **execution** (how to run it):

| Component | Responsibility | Key Question |
|-----------|---------------|--------------|
| **Scheduler** | Orchestration logic | "What should run next?" |
| **Executor** | Task execution | "How do I run this task?" |

**Scheduler owns:**
- Dependency resolution (`find_ready_tasks()`)
- State transitions (pending → running → completed/failed)
- DAG-level retry/rollback coordination
- DAG events (DagStarted, DagCompleted, DagFailed)
- Persistence coordination via StorageBackend

**Executor owns:**
- Task spawning and lifecycle
- Task-level retries with backoff
- Concurrency control
- Task events (TaskStarted, TaskCompleted, TaskFailed, TaskRetrying)
- Timeout handling

### Current Module Structure (Implemented)

```
libs/orchestrator/src/
├── lib.rs                      # Crate exports
├── dag.rs                      # Dag, Task, TaskGraph (snapshots)
├── types.rs                    # TaskId, DagId, RetryConfig
├── error.rs                    # TaskError (retryable/fatal)
├── events.rs                   # Event, EventSender, AckError
├── schema.rs                   # OutputSchema, SchemaType validation
├── task_registry.rs            # TaskRegistration for macros
├── task_context.rs             # TaskContext for task execution
├── trigger.rs                  # Trigger types and TriggerContext
├── test_utils.rs               # Test DAG builders (cfg(test))
│
├── dispatcher/                 # Trigger dispatching
│   └── mod.rs                  # TriggerDispatcher, TriggerEvent
│
├── executor/                   # Task execution
│   ├── mod.rs                  # Executor trait, ExecutionContext
│   └── local.rs                # LocalExecutor implementation
│
├── orchestration/              # Orchestration logic (dependency resolution, state)
│   ├── mod.rs                  # Re-exports from submodules
│   ├── initialization.rs       # DAG execution initialization
│   ├── input.rs                # Task input assembly and validation
│   ├── resolution.rs           # Dependency resolution (find_ready_tasks)
│   ├── retry.rs                # Retry coordination (reset_for_retry)
│   ├── rollback.rs             # Rollback coordination (handle_dag_failure)
│   ├── state_updates.rs        # Task state updates (mark_task_*)
│   └── validation.rs           # Compatibility and schema validation
│
├── registry/                   # DAG Registry and version resolution
│   ├── mod.rs                  # DagRegistry struct
│   └── version.rs              # Version parsing and comparison
│
├── storage/                    # Storage Backend abstraction
│   ├── mod.rs
│   ├── backend.rs              # StorageBackend trait
│   ├── error.rs                # StorageError
│   ├── filter.rs               # Query filters, FilterBuilder
│   ├── transaction.rs          # Transaction wrapper
│   ├── lock.rs                 # Distributed locks (LockGuard)
│   └── backends/
│       ├── mod.rs
│       ├── memory.rs           # InMemoryBackend (testing)
│       └── postgres.rs         # PostgresBackend (production)
│
├── transport/                  # Worker communication
│   ├── mod.rs                  # Transport traits
│   └── in_memory.rs            # InMemoryTransport (testing)
│
├── worker/                     # Worker execution
│   ├── mod.rs                  # Worker struct
│   └── execution.rs            # Worker state machine, run_once
│
└── scheduler/                  # Scheduler (tick loop, event handling)
    ├── mod.rs                  # Scheduler struct, builder, accessors
    ├── config.rs               # SchedulerConfig, DagRetryConfig
    ├── error.rs                # SchedulerError, DagResult
    ├── state.rs                # DagExecution, TaskState, statuses
    ├── handlers.rs             # Event processing (process_events, handle_task_*)
    ├── execution.rs            # DAG execution (schedule, tick, run)
    ├── recovery.rs             # Crash recovery (find_incomplete, resume)
    ├── queries.rs              # Queries (get_execution, list_active, force_fail)
    ├── messages.rs             # Message emission (send_task_message)
    └── triggers.rs             # Trigger handling (handle_trigger_event)
```

**Note:** The Executor trait (DES-004) is planned for future phases when we need
distributed execution (K8s Jobs, worker pools). Currently, task execution is
handled directly by the Scheduler using the task's executor function.

### Executor Trait (Planned)

The Executor is a trait allowing different execution backends:

```rust
// pergamini-orchestrator/src/executor/mod.rs

use async_trait::async_trait;

/// Trait for task execution backends.
///
/// The Scheduler determines WHAT to run; the Executor determines HOW.
/// Different implementations support different execution environments.
#[async_trait]
pub trait Executor: Send + Sync {
    /// Execute a single task and return the result.
    ///
    /// The executor is responsible for:
    /// - Spawning the task (thread, k8s job, etc.)
    /// - Task-level retries with backoff
    /// - Timeout handling
    /// - Emitting task events (TaskStarted, TaskCompleted, TaskFailed)
    async fn execute_task(
        &self,
        task: &Task,
        event_tx: EventSender,
    ) -> Result<serde_json::Value, TaskError>;

    /// Maximum concurrent tasks this executor supports.
    fn max_concurrency(&self) -> usize;

    /// Cancel a running task (best-effort).
    async fn cancel_task(&self, task_id: TaskId) -> Result<(), ExecutorError>;
}
```

### Executor Implementations

| Implementation | Use Case | How It Works |
|----------------|----------|--------------|
| `LocalExecutor` | Phase 0, CLI | Spawns tokio tasks in-process |
| `WorkerExecutor` | Future, K8s | Creates K8s Jobs, polls for completion |
| `QueueExecutor` | Future, distributed | Sends to message queue, workers pull |

**LocalExecutor (Phase 0):**
```rust
pub struct LocalExecutor {
    max_concurrency: usize,
    retry_config: RetryConfig,
}

#[async_trait]
impl Executor for LocalExecutor {
    async fn execute_task(&self, task: &Task, event_tx: EventSender) -> Result<Value, TaskError> {
        // Emit TaskStarted
        // Execute task.executor(event_tx) with retries
        // Emit TaskCompleted or TaskFailed
        // Return result
    }
}
```

**WorkerExecutor (Future - Kubernetes):**
```rust
pub struct WorkerExecutor {
    kube_client: kube::Client,
    worker_image: String,      // Container image for worker binary
    namespace: String,
}

#[async_trait]
impl Executor for WorkerExecutor {
    async fn execute_task(&self, task: &Task, event_tx: EventSender) -> Result<Value, TaskError> {
        // Create K8s Job with worker binary
        // Job receives: task_id, dag_id, task payload
        // Poll job status until complete
        // Fetch result from job output/configmap
    }
}
```

The **worker binary** for K8s would:
1. Receive job instructions (task definition, payload)
2. Execute the task function
3. Report results back (via storage or configmap)
4. Emit events to event channel/queue

**Benefits:**
1. **Single Responsibility**: Each component has one job
2. **Testability**: Scheduler tested with mock executor; Executor tested with simple functions
3. **Flexibility**: Swap executors without touching scheduling logic
4. **Future-proofing**: Replace `LocalExecutor` with `WorkerExecutor` for distributed execution

See [DES-003: Scheduler](../designs/003-scheduler.md) and [DES-004: Executor](../designs/004-executor.md) for details.

### Scheduler Public API

The Scheduler uses a **lite builder pattern** - chainable methods on the struct itself rather than a separate builder type:

**Construction (Lite Builder):**

```rust
// Full configuration with chaining
let scheduler = Scheduler::new()
    .with_backend(postgres_backend)      // Required - sets generic B
    .with_executor(local_executor)       // Optional - sets generic E (defaults to LocalExecutor)
    .with_config(SchedulerConfig::default()
        .with_max_parallelism(8)
        .with_dag_retry(DagRetryConfig::default().with_max_attempts(3)));

// Minimal - just backend, defaults for rest
let scheduler = Scheduler::new()
    .with_backend(in_memory_backend);

// Convenience: backend as new() argument
let scheduler = Scheduler::new(backend)
    .with_config(config);
```

**Execution Methods:**

```rust
impl<B: StorageBackend, E: Executor> Scheduler<B, E> {
    /// Schedule a new DAG for execution.
    /// Creates DagExecution and TaskState records, returns execution ID.
    pub async fn schedule(&self, dag: &Dag) -> DagResult<ExecutionId>;

    /// Run a DAG to completion (schedule + run_to_completion).
    /// Convenience method for simple use cases.
    pub async fn run(&self, dag: &Dag) -> DagResult<DagExecution>;

    /// Run a single scheduling cycle (non-blocking).
    /// Finds ready tasks, executes them, updates state.
    /// Returns true if work was done, false if idle.
    pub async fn tick(&self, execution_id: &ExecutionId) -> DagResult<bool>;

    /// Run execution to completion (blocking).
    /// Calls tick() in a loop until DAG completes or fails.
    pub async fn run_to_completion(&self, execution_id: &ExecutionId) -> DagResult<DagExecution>;
}
```

**Recovery Methods:**

```rust
impl<B: StorageBackend, E: Executor> Scheduler<B, E> {
    /// Find all incomplete DAG executions (for crash recovery).
    pub async fn find_incomplete(&self) -> DagResult<Vec<DagExecution>>;

    /// Resume an incomplete DAG execution.
    /// Loads state from storage, continues from last known state.
    pub async fn resume(&self, execution_id: &ExecutionId) -> DagResult<DagExecution>;
}
```

**Query Methods:**

```rust
impl<B: StorageBackend, E: Executor> Scheduler<B, E> {
    /// Get current state of a DAG execution.
    pub async fn get_execution(&self, execution_id: &ExecutionId) -> DagResult<Option<DagExecution>>;

    /// Get all task states for an execution.
    pub async fn get_task_states(&self, execution_id: &ExecutionId) -> DagResult<Vec<TaskState>>;

    /// Access the storage backend directly (for advanced queries).
    pub fn backend(&self) -> &B;

    /// Access the current configuration.
    pub fn config(&self) -> &SchedulerConfig;
}
```

**Event Model:**

The Scheduler separates two concerns:

| Concern | Mechanism | Use Case |
|---------|-----------|----------|
| **Status** | Polling `get_execution()` | Overall progress, task states, completion |
| **Messages** | Push via `message_tx` | Progress updates, notifications, checkpoints |

Lifecycle events (`DagStarted`, `TaskCompleted`, etc.) are internal to the Scheduler for state management. Only `TaskMessage` events from task executors are forwarded to consumers.

```rust
// Caller creates channel for task messages, keeps receiver
let (message_tx, mut message_rx) = mpsc::channel(100);

// Scheduler receives sender (only TaskMessage forwarded)
let scheduler = Scheduler::with_backend(backend)
    .with_message_sender(message_tx);

// Consumer receives task notifications
tokio::spawn(async move {
    while let Some(msg) = message_rx.recv().await {
        // TaskMessage { task_name, message_type, payload }
        println!("[{}] {}: {:?}", msg.task_name, msg.message_type, msg.payload);
    }
});

// Poll for overall status
let exec = scheduler.get_execution(&id).await?;
println!("Progress: {}/{}", exec.tasks_completed, exec.task_count);
```

**Usage Examples:**

```rust
// CLI with polling + messages (Phase 0)
let (message_tx, mut message_rx) = mpsc::channel(100);
let scheduler = Scheduler::with_backend(backend)
    .with_message_sender(message_tx);

// Consume task messages (progress, checkpoints)
tokio::spawn(async move {
    while let Some(msg) = message_rx.recv().await {
        match msg.message_type.as_str() {
            "progress" => println!("  {}: {:?}", msg.task_name, msg.payload),
            _ => {}
        }
    }
});

// Poll status between ticks
let execution_id = scheduler.schedule(&dag).await?;
loop {
    let exec = scheduler.get_execution(&execution_id).await?.unwrap();
    if exec.status.is_terminal() { break; }
    println!("Progress: {}/{}", exec.tasks_completed, exec.task_count);
    scheduler.tick(&execution_id).await?;
}

// gRPC service (Phase 2)
// - GetStatus() RPC: polls get_execution()
// - StreamMessages() RPC: forwards message_rx to client stream

// Message broker (Phase 3)
// - Status: polled from storage
// - Messages: published to NATS/Redis topic
```

### Application-Owned Event Loop

**Key Design Decision:** The Scheduler provides primitives (`schedule()`, `tick()`, `handle_trigger_event()`) but does NOT provide a built-in event loop. The application is responsible for assembling these primitives into a loop.

**Why the application owns the loop:**

| Concern | Why Application Should Control |
|---------|-------------------------------|
| **Execution model** | Application chooses: single-threaded, multi-threaded, or distributed. Can integrate with existing async runtimes (tokio, async-std) or run in web server request handlers. |
| **Scheduling priorities** | Application decides: handle triggers first, or tick executions? Can implement backpressure (stop accepting triggers when overloaded) or prioritize certain DAGs. |
| **Graceful shutdown** | Application controls when to stop accepting new triggers, can drain in-flight executions, integrates with existing shutdown signals (SIGTERM, Ctrl+C). |
| **Observability** | Application adds metrics, tracing, logging at loop boundaries. Can instrument tick duration, trigger latency, queue depth. Fits existing monitoring infrastructure. |
| **Error handling** | Application decides recovery strategy: retry failed ticks, alert on errors, circuit-break external services. Different deployments have different requirements. |

**What the application implements:**

```rust
// Typical event loop pattern
loop {
    tokio::select! {
        // 1. Handle incoming triggers (from Dispatcher)
        Some(event) = trigger_rx.recv() => {
            scheduler.handle_trigger_event(event).await;
        }

        // 2. Tick active executions
        _ = tick_interval.tick() => {
            for exec in scheduler.list_active().await? {
                scheduler.tick(&exec.id).await?;
            }
        }

        // 3. Graceful shutdown
        _ = shutdown_signal.recv() => {
            // Drain in-flight work, then break
            break;
        }
    }
}
```

**Trade-off acknowledged:** This requires boilerplate in every consumer. However, we explicitly choose flexibility over convenience because:

1. **Deployment diversity**: CLI, gRPC service, embedded library, and K8s operator all have fundamentally different loop requirements
2. **No one-size-fits-all**: A "convenient" built-in loop would inevitably lack features needed by real deployments
3. **Explicit control**: Consumers understand exactly what's happening - no hidden magic or surprising behavior
4. **Future-proof**: New execution patterns (e.g., serverless, WASM) don't require library changes

**Alternative considered:** Providing a `run_loop()` convenience method with sensible defaults. Rejected because:
- Would encourage usage in production where the defaults aren't appropriate
- Hides complexity that operators need to understand for debugging
- Creates two "blessed" ways to run the scheduler, fragmenting documentation and support

---

## Storage Backend Abstraction

The orchestrator uses an abstract storage backend for persistence. The backend knows nothing about DAGs - it provides generic database primitives that the Scheduler uses.

### Architecture

```
┌─────────────────────────────────────────────────────────┐
│  Scheduler / Executor / Recovery                        │
│  (knows about DAGs, tasks, execution state)             │
│                        │                                │
│                        ▼                                │
│              StorageBackend (trait)                     │
│  (abstract: transactions, locks, CRUD operations)       │
│                        │                                │
│          ┌─────────────┼─────────────┐                  │
│          ▼             ▼             ▼                  │
│   PostgresBackend  RedisBackend  InMemoryBackend        │
└─────────────────────────────────────────────────────────┘
```

### Trait Definition

```rust
// pergamini-orchestrator/src/storage/backend.rs

use async_trait::async_trait;
use serde_json::Value;
use std::future::Future;
use std::time::Duration;

/// Abstract storage backend for persistence
///
/// Provides generic database operations - knows nothing about DAGs.
/// The Scheduler defines what data structures to persist.
#[async_trait]
pub trait StorageBackend: Send + Sync + 'static {
    /// Error type for this backend
    type Error: std::error::Error + Send + Sync + 'static;

    /// Execute operations within a transaction (scoped)
    ///
    /// Automatically commits on success, rolls back on error or panic.
    /// Uses closure pattern to avoid async Drop issues.
    async fn transaction<F, Fut, R>(&self, f: F) -> Result<R, Self::Error>
    where
        F: FnOnce(TransactionOps<'_>) -> Fut + Send,
        Fut: Future<Output = Result<R, Self::Error>> + Send,
        R: Send;

    /// Acquire a distributed lock
    ///
    /// Used for concurrent DAG execution (only one executor per DAG).
    async fn acquire_lock(&self, key: &str, ttl: Duration) -> Result<Lock, Self::Error>;

    /// Get a value by collection and key
    async fn get(&self, collection: &str, key: &str) -> Result<Option<Value>, Self::Error>;

    /// Set a value (upsert)
    async fn set(&self, collection: &str, key: &str, value: Value) -> Result<(), Self::Error>;

    /// Delete a value
    async fn delete(&self, collection: &str, key: &str) -> Result<bool, Self::Error>;

    /// Query with filter
    async fn query(&self, collection: &str, filter: Filter) -> Result<Vec<Value>, Self::Error>;

    /// Query returning only keys (for listing)
    async fn keys(&self, collection: &str, filter: Filter) -> Result<Vec<String>, Self::Error>;
}

/// Operations available within a transaction
pub struct TransactionOps<'a> {
    // Implementation-specific handle
    inner: &'a mut dyn TransactionInner,
}

impl<'a> TransactionOps<'a> {
    pub async fn get(&mut self, collection: &str, key: &str) -> Result<Option<Value>, StorageError>;
    pub async fn set(&mut self, collection: &str, key: &str, value: Value) -> Result<(), StorageError>;
    pub async fn delete(&mut self, collection: &str, key: &str) -> Result<bool, StorageError>;
}

/// Distributed lock guard - releases on drop
pub struct Lock {
    key: String,
    release: Box<dyn FnOnce() + Send>,
}

impl Drop for Lock {
    fn drop(&mut self) {
        // Release lock synchronously (or spawn release task)
    }
}

/// Query filter for backend-agnostic queries
pub enum Filter {
    All,
    Eq(String, Value),
    And(Vec<Filter>),
    Or(Vec<Filter>),
}
```

### Transaction Usage (Scoped Pattern)

```rust
// Scheduler uses transactions for atomic state updates
backend.transaction(|mut tx| async move {
    // Read current state
    let dag: DagExecution = tx.get("dag_executions", &dag_id)?.unwrap();

    // Update task state
    tx.set("task_states", &task_key, json!({
        "status": "completed",
        "result": result_payload,
    })).await?;

    // Update DAG progress
    tx.set("dag_executions", &dag_id, json!({
        ...dag,
        "tasks_completed": dag.tasks_completed + 1,
    })).await?;

    Ok(())
}).await?;
// Transaction automatically committed here (or rolled back on error)
```

### Backend Implementations

| Backend | Use Case | Features |
|---------|----------|----------|
| `PostgresBackend` | Production | ACID transactions, SQL queries |
| `RedisBackend` | High-throughput | Fast, TTL-based locks, Lua scripts for atomicity |
| `InMemoryBackend` | Testing | No external dependencies, fast unit tests |

### Feature Flags

```toml
# pergamini-orchestrator/Cargo.toml
[features]
default = ["postgres"]
postgres = ["sqlx"]
redis = ["redis-rs"]
# memory backend always available
```

See [DES-002: Storage Backend](../designs/002-storage-backend.md) for full implementation details.

---

## Design Documents

| Design | Description | Status |
|--------|-------------|--------|
| [DES-001: DAG Definition Types](../designs/001-dag-types.md) | Macro-based DAG definition | ✅ Implemented |
| [DES-002: Storage Backend](../designs/002-storage-backend.md) | Abstract backend trait, provider pattern | ✅ Implemented |
| [DES-003: Scheduler](../designs/003-scheduler.md) | DAG orchestration, dependency resolution | ✅ Implemented |
| [DES-005: Executor](../designs/005-executor.md) | Executor trait, LocalExecutor | 📋 Planning |
| [DES-006: K8sExecutor](../designs/006-k8s-executor.md) | Kubernetes Jobs executor | 📋 Planning |
| [DES-007: Task I/O](../designs/007-task-io.md) | Task input/output model, typed extractors | 📋 Planning |
| [DES-008: Playground CLI](../designs/008-playground.md) | CLI for testing orchestrator end-to-end | 📋 Planning |
| [DES-009: Scheduler Transactions](../designs/009-scheduler-transactions.md) | Transactional state updates, Worker state machine, event acks | 🚧 In Progress |

### DES-003 Scheduler Implementation Progress

All 17 tasks complete. See [DES-003: Scheduler](../designs/003-scheduler.md) for details.

| Task | Description | Status |
|------|-------------|--------|
| DES003-01 | Core Scheduler struct and configuration | ✅ Done |
| DES003-02 | State types (DagExecution, TaskState) | ✅ Done |
| DES003-03 | Execution loop and dependency resolution | ✅ Done |
| DES003-04 | DAG-level retry and rollback coordination | ✅ Done |
| DES003-05 | Recovery (resume incomplete DAGs) | ✅ Done |
| DES003-06 | Event emission (TaskMessage) | ✅ Done |
| DES003-07 | DagRegistry and version resolution | ✅ Done |
| DES003-08 | Compatibility validation (task name checks) | ✅ Done |
| DES003-09 | Task graph snapshot testing | ✅ Done |
| DES003-10 | Deprecation marker support | ✅ Done |
| DES003-11 | Active execution protection | ✅ Done |
| DES003-12 | Result schema validation | ✅ Done |
| DES003-13 | ResumePolicy with re-run support | ✅ Done |
| DES003-14 | Integration tests | ✅ Done |
| DES003-15 | Main Scheduler public API (schedule, tick, run) | ✅ Done |
| DES003-16 | Task-level idempotency and rollback validation | ✅ Done |
| DES003-17 | Add output_schema to task graph snapshots | ✅ Done |

### DES-002 Storage Backend Implementation Progress

| Task | Description | Status |
|------|-------------|--------|
| DES002-01 | StorageBackend trait definition | ✅ Done |
| DES002-02 | Filter query DSL | ✅ Done |
| DES002-03 | Transaction wrapper | ✅ Done |
| DES002-04 | Distributed lock abstraction | ✅ Done |
| DES002-05 | InMemoryBackend (testing) | ✅ Done |
| DES002-06 | PostgresBackend (production) | 🚧 Partial (stub) |
| DES002-07 | Integration tests | ✅ Done |

---

## Implementation Phases

### Phase 0: Embedded Orchestrator (Current)

- Orchestrator crate with channel-based events
- Embedded in pctl CLI
- Scheduler with `schedule()`, `tick()`, `run()` API
- DAGs for provision/deprovision
- Basic retry with exponential backoff
- Resume from crashed operation

### Phase 1: Enhanced Features

- More sophisticated retry strategies
- Circuit breakers for external services
- Metrics and observability
- Rate limiting for API calls
- Cancellation support

### Phase 2: Standalone gRPC Service

- Extract Scheduler to standalone service
- gRPC API mapping to Scheduler methods:
  - `Schedule()` → `scheduler.schedule()`
  - `GetStatus()` → `scheduler.get_execution()`
  - `StreamProgress()` → polling `get_execution()` with streaming
  - `Cancel()` → new cancellation support
  - `ListIncomplete()` → `scheduler.find_incomplete()`
- Service runs continuous `tick()` loop
- CLI becomes thin gRPC client
- Horizontal scaling with distributed locks

### Phase 3: Advanced Distribution

- Message queue integration (Redis, NATS)
- Worker-based execution (K8s Jobs)
- Webhooks for external triggers
- Multi-region support
- **BackgroundTrigger**: Self-contained triggers that run their own listeners (Kafka consumers, WebSocket, file watchers). Scheduler manages lifecycle and injects dependencies via FromDeps. See [DES-007](../designs/007-task-io.md) for design notes.

---

## Consequences

### Positive

- **Complete abstraction**: Orchestrator is reusable for any DAG workload, not just provisioning
- **Clean separation**: Data model (ADR-002) and orchestration are independent
- **Loose coupling**: Orchestrator emits JSON payloads; control plane interprets them
- **Testable**: Orchestrator can be tested without database, mocks, or external services
- **Portable**: Easy to extract to standalone service (just swap channels for message queue)
- **Resume capability**: Acknowledgment pattern ensures consistent state after crashes

### Negative

- More complex than simple sequential execution
- Payload serialization overhead (JSON)
- Two places to understand: generic executor + domain DAG builders

### Risks

- **Payload schema drift**: If task payloads change shape, event handlers may fail to deserialize (mitigate: version payloads, use serde's flexible deserialization)
- **Event loss**: If CLI crashes between task completion and ack (mitigate: acknowledgment pattern ensures ack before proceeding)
- **Complex DAGs**: Subtle dependency issues (mitigate: unit tests for DAG structure, integration tests for full flows)

---

## References

- [ADR-002: Data Model](./002-data-model.md)
- [pctl Architecture](../architecture.md)
- [Tokio channels](https://docs.rs/tokio/latest/tokio/sync/mpsc/)
