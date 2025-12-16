---
title: "DES-009: Scheduler Transactional State Updates"
date: 2025-12-13
status: in-progress
iteration: 1
author: Pergamini Team
tags: [design, pctl, orchestrator, scheduler, transactions, crash-recovery, consistency, task-attempts]
priority: high
related_designs: [DES-003]
changelog:
  - 2025-12-14 (v2): Added Retry Model clarification - Scheduler owns retry decisions; added RetryPending status
  - 2025-12-13 (v1): Initial design for transactional updates, task attempt tracking, and startup verification
---

# DES-009: Scheduler Transactional State Updates

## Overview

This document defines:
1. A new data model with independent task attempt tracking
2. Event acknowledgment flow between Executor and Scheduler
3. Transactional consistency guarantees for state updates
4. Startup verification for crash recovery

**Problem:** Currently, `tick()` performs multiple state updates without transactions, and task attempts are not tracked independently, making idempotent event handling difficult.

**Solution:**
- Track each task attempt as a separate entity with unique ID
- Acknowledge events after transactional state persistence
- Verify/repair state on scheduler startup

---

## Goals

1. **Independent attempt tracking**: Each task attempt has unique ID for event correlation
2. **Idempotent event handling**: Events reference attempt ID, duplicates safely ignored
3. **Atomic state updates**: Task state and execution progress updated atomically
4. **Crash recovery**: Detect and repair inconsistent state on scheduler startup
5. **Observability**: Full history of attempts, report inconsistencies found

---

## Architecture

### Communication Flow

```
┌────────┐         ┌──────────┐         ┌───────────┐
│ Worker │ ◄─────► │ Executor │ ◄─────► │ Scheduler │
└────────┘         └──────────┘         └───────────┘
   runs              dispatches           orchestrates
   tasks             + receives           + persists
                     events               state
```

- **Worker**: Executes task code, sends events to Executor
- **Executor**: Dispatches tasks to Workers, forwards events to Scheduler
- **Scheduler**: Orchestrates DAG execution, persists state, sends acknowledgments

### Event Flow with Acknowledgment

```
Worker              Executor            Scheduler
  │                    │                    │
  │ TaskCompleted      │                    │
  ├───────────────────►│                    │
  │                    │ TaskCompleted      │
  │                    │ + ack_tx           │
  │                    ├───────────────────►│
  │                    │                    │ [persist in tx]
  │                    │       ack(Ok)      │
  │                    │◄───────────────────┤
  │      ack(Ok)       │                    │
  │◄───────────────────┤                    │
```

- Events include `ack_tx` (oneshot channel) for acknowledgment
- Scheduler sends ack only after transaction commits
- Ack flows back through the same transport to Worker

---

## Worker State Machine

The Worker implements a state machine that handles the entire task execution lifecycle, including acknowledgment handling with retry logic. This ensures reliable event delivery through the transport layer.

### Design Principles

1. **Single event bus**: All events (lifecycle and acks) flow through the transport - no separate channels
2. **State-driven**: Worker transitions through states based on events and timeouts
3. **Configurable mode**: `OneShot` (K8s Jobs) vs `Continuous` (long-running workers)
4. **Retry with backoff**: Automatic retry on ack timeout with exponential backoff

### Worker Configuration

```rust
/// Worker execution mode
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WorkerMode {
    /// Process single task then exit (K8s Jobs)
    OneShot,
    /// Process tasks until shutdown (long-running)
    Continuous,
}

/// Configuration for Worker behavior
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Execution mode
    pub mode: WorkerMode,
    /// Timeout waiting for ack
    pub ack_timeout: Duration,
    /// Max ack retry attempts
    pub ack_max_retries: u32,
    /// Base delay for exponential backoff
    pub ack_base_delay: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            mode: WorkerMode::Continuous,
            ack_timeout: Duration::from_secs(30),
            ack_max_retries: 3,
            ack_base_delay: Duration::from_millis(100),
        }
    }
}
```

### State Machine States

```rust
/// Worker execution states
pub enum WorkerState {
    /// Waiting for TaskAssignment event
    Idle,

    /// Resolving task from registry
    Resolving {
        assignment: TaskAssignment,
    },

    /// Sending TaskStarted event
    SendingStarted {
        context: TaskContext,
        send_retry_count: u32,
    },

    /// Waiting for ack of TaskStarted
    AwaitingStartedAck {
        context: TaskContext,
        send_retry_count: u32,
    },

    /// Executing task code
    Executing {
        context: TaskContext,
    },

    /// Sending TaskCompleted event
    SendingCompleted {
        context: TaskContext,
        result: serde_json::Value,
        send_retry_count: u32,
    },

    /// Sending TaskFailed event
    SendingFailed {
        context: TaskContext,
        error: String,
        send_retry_count: u32,
    },

    /// Waiting for ack of result event
    AwaitingResultAck {
        context: TaskContext,
        send_retry_count: u32,
    },

    /// Task processing complete
    Done,

    /// Worker terminated (OneShot mode)
    Terminated,

    /// Unrecoverable error
    Error {
        error: WorkerError,
    },
}
```

**Note:** The Worker does NOT retry task execution. If a task fails, the Worker reports `TaskFailed` and the Scheduler decides whether to:
1. Run rollback tasks (if configured)
2. Dispatch a new TaskAttempt for retry

The `send_retry_count` is only for retrying **event delivery** if ack not received.

---

## Retry Model

### Key Principle

**The Scheduler owns all retry decisions. The Worker only reports outcomes.**

### Status Flow

When a task fails:

1. **Worker**: Reports `TaskFailed` event with error details
2. **Scheduler**: Receives event, checks retry eligibility (`current_attempt < max_attempts`)
3. **Scheduler**: Sets task to either:
   - `RetryPending` (retries available) - will redispatch on next tick
   - `Failed` (terminal) - no more retries

### TaskStatus Enum

```rust
pub enum TaskStatus {
    Pending,       // Never attempted
    RetryPending,  // Failed but has retries available
    Scheduled,     // Dispatched to Worker
    Running,       // Worker confirmed running
    Completed,     // Terminal: success
    Failed,        // Terminal: no more retries
    Skipped,       // Terminal: dependency failed
}
```

### Why RetryPending?

Distinguishing `RetryPending` from `Pending` provides:
- **Better observability**: Query for tasks that need retry
- **Clear history**: Task was attempted before (has error, attempt count)
- **Explicit semantics**: `Pending` = never started, `RetryPending` = failed and waiting

### Handler Implementation

```rust
async fn handle_task_failed(&self, execution_id: Uuid, attempt_id: Uuid, error: String) {
    self.backend.transaction(|mut tx| Box::pin(async move {
        // Always mark attempt as Failed
        attempt.status = AttemptStatus::Failed;
        attempt.error = Some(error.clone());

        // Check retry eligibility (Scheduler decides)
        let can_retry = task_state.current_attempt < task_state.max_attempts;

        if can_retry {
            task_state.status = TaskStatus::RetryPending;
            task_state.error = Some(error);
            // Don't increment tasks_failed - not terminal
        } else {
            task_state.status = TaskStatus::Failed;
            execution.tasks_failed += 1;
        }

        // Clear current_attempt_id for fresh attempt on next dispatch
        task_state.current_attempt_id = None;

        // Persist atomically
        tx.set(TASK_ATTEMPTS_COLLECTION, ...).await?;
        tx.set(TASK_STATES_COLLECTION, ...).await?;
        tx.set(DAG_EXECUTIONS_COLLECTION, ...).await?;
        Ok(())
    })).await
}
```

### Removed: will_retry Field

The `will_retry` field was removed from `TaskFailed` event. It was conceptually incorrect because:
- Worker doesn't know the Scheduler's retry policy
- Scheduler is the single source of truth for retry decisions
- The field was redundant with `current_attempt < max_attempts`

### State Transitions

```
┌───────────┐
│   Idle    │◄───────────────────────────────────────────┐
└─────┬─────┘                                            │
      │ TaskAssignment received                          │
      ▼                                                  │
┌────────────┐                                           │
│ Resolving  │──── error ────► Error                     │
└─────┬──────┘                                           │
      │ success                                          │
      ▼                                                  │
┌─────────────────┐                                      │
│ SendingStarted  │◄────────────────────┐                │
└────────┬────────┘                     │                │
         │ sent                         │ (ack timeout,  │
         ▼                              │  retry send)   │
┌───────────────────┐                   │                │
│AwaitingStartedAck │───────────────────┘                │
│                   │                                    │
│                   │──── max send retries ──► Error     │
└────────┬──────────┘                                    │
         │ ack received                                  │
         ▼                                               │
┌────────────┐                                           │
│ Executing  │                                           │
└──────┬─────┘                                           │
       │                                                 │
       ├───── success ─────► SendingCompleted ◄──────┐   │
       │                            │                │   │
       │                            ▼                │   │
       │                    AwaitingResultAck ───────┘   │
       │                            │ (ack timeout)      │
       │                            │                    │
       │                            │ ack received       │
       │                            ▼                    │
       │                    ┌───────────┐                │
       │                    │   Done    │────────────────┤
       │                    └───────────┘   (Continuous) │
       │                            │                    │
       │                            │ (OneShot)          │
       │                            ▼                    │
       │                    ┌──────────────┐             │
       │                    │  Terminated  │             │
       │                    └──────────────┘             │
       │                                                 │
       └───── failure ─────► SendingFailed ◄─────────┐   │
                                    │                │   │
                                    ▼                │   │
                            AwaitingResultAck ───────┘   │
                                    │ (ack timeout)      │
                                    │                    │
                                    │ ack received       │
                                    ▼                    │
                            ┌───────────┐                │
                            │   Done    │────────────────┘
                            └───────────┘
```

**Key points:**
- Worker reports task outcome (success/failure) and waits for ack
- Retry loops are only for **event delivery**, not task execution
- Scheduler handles task retry logic (with rollback if needed)
- After `Done`, Worker loops back to `Idle` (Continuous) or exits (OneShot)

### Ack Event Flow Through Transport

The acknowledgment flows through the same transport as regular events:

```
Worker                    Transport                   Executor            Scheduler
  │                          │                           │                    │
  │ TaskCompleted            │                           │                    │
  │ (with request_id)        │                           │                    │
  ├─────────────────────────►│                           │                    │
  │                          │ WorkerEvent               │                    │
  │                          ├──────────────────────────►│                    │
  │                          │                           │ AcknowledgedEvent  │
  │                          │                           │ (event + ack_tx)   │
  │                          │                           ├───────────────────►│
  │                          │                           │                    │ [persist]
  │                          │                           │      ack(Ok)       │
  │                          │                           │◄───────────────────┤
  │                          │         EventAck          │                    │
  │                          │◄──────────────────────────┤                    │
  │        EventAck          │                           │                    │
  │◄─────────────────────────┤                           │                    │
```

### EventAck Event Variant

```rust
/// Acknowledgment event sent back through transport
Event::EventAck {
    /// Original event's request_id for correlation
    request_id: Uuid,
    /// Ack result
    result: Result<(), AckError>,
    timestamp: DateTime<Utc>,
}
```

### Transport Modifications

The transport needs bidirectional support for Workers to receive acks:

```rust
#[async_trait]
pub trait ClientTransport: Send + Sync + Clone + 'static {
    /// Send an event to the server (existing)
    async fn send(&self, event: Event) -> Result<(), TransportError>;

    /// Receive events from the server (acks, assignments)
    async fn recv(&self) -> Result<EventStream, TransportError>;
}
```

For channel transport, this enables the Executor to send `EventAck` events back to Workers.

### Worker Event Loop

```rust
impl Worker {
    pub async fn run(&mut self) -> Result<(), WorkerError> {
        let mut state = WorkerState::Idle;

        loop {
            state = match state {
                WorkerState::Idle => self.handle_idle().await?,

                WorkerState::Resolving { assignment } =>
                    self.handle_resolving(assignment).await?,

                WorkerState::SendingStarted { context, send_retry_count } =>
                    self.handle_sending_started(context, send_retry_count).await?,

                WorkerState::AwaitingStartedAck { context, send_retry_count } =>
                    self.handle_awaiting_started_ack(context, send_retry_count).await?,

                WorkerState::Executing { context } =>
                    self.handle_executing(context).await?,

                WorkerState::SendingCompleted { context, result, send_retry_count } =>
                    self.handle_sending_completed(context, result, send_retry_count).await?,

                WorkerState::SendingFailed { context, error, send_retry_count } =>
                    self.handle_sending_failed(context, error, send_retry_count).await?,

                WorkerState::AwaitingResultAck { context, send_retry_count } =>
                    self.handle_awaiting_result_ack(context, send_retry_count).await?,

                WorkerState::Done => {
                    match self.config.mode {
                        WorkerMode::Continuous => WorkerState::Idle,
                        WorkerMode::OneShot => WorkerState::Terminated,
                    }
                }

                WorkerState::Terminated => break Ok(()),

                WorkerState::Error { error } => break Err(error),
            };
        }
    }
}
```

### Ack Waiting with Timeout and Retry

```rust
impl Worker {
    async fn handle_awaiting_started_ack(
        &mut self,
        context: TaskContext,
        send_retry_count: u32,
    ) -> Result<WorkerState, WorkerError> {
        let timeout = self.config.ack_timeout;

        tokio::select! {
            // Wait for ack event from transport
            event = self.transport.recv_one() => {
                match event? {
                    Event::EventAck { request_id, result, .. }
                        if request_id == context.current_request_id =>
                    {
                        match result {
                            Ok(()) => Ok(WorkerState::Executing { context }),
                            Err(e) => {
                                // Ack received but with error - retry send or fail
                                if send_retry_count < self.config.ack_max_retries {
                                    Ok(WorkerState::SendingStarted {
                                        context,
                                        send_retry_count: send_retry_count + 1,
                                    })
                                } else {
                                    Ok(WorkerState::Error {
                                        error: WorkerError::AckFailed(e),
                                    })
                                }
                            }
                        }
                    }
                    // Other event, keep waiting
                    _ => Ok(WorkerState::AwaitingStartedAck { context, send_retry_count }),
                }
            }

            // Timeout - retry send with backoff
            _ = tokio::time::sleep(timeout) => {
                if send_retry_count < self.config.ack_max_retries {
                    let backoff = self.calculate_backoff(send_retry_count);
                    tokio::time::sleep(backoff).await;
                    Ok(WorkerState::SendingStarted {
                        context,
                        send_retry_count: send_retry_count + 1,
                    })
                } else {
                    Ok(WorkerState::Error {
                        error: WorkerError::AckTimeout,
                    })
                }
            }
        }
    }

    fn calculate_backoff(&self, send_retry_count: u32) -> Duration {
        let base = self.config.ack_base_delay.as_millis() as u64;
        let delay = base * 2u64.pow(send_retry_count);
        Duration::from_millis(delay.min(30_000)) // Cap at 30s
    }
}
```

---

## Data Model

### Current Model (Flat)

```
DagExecution
  └─ TaskState (task_a, attempt: 3, status: Completed)
  └─ TaskState (task_b, attempt: 1, status: Running)
```

Problem: Cannot distinguish which attempt an event refers to.

### New Model (Hierarchical)

```
DagExecution
  └─ TaskState (task_a, status: Completed)
  │    └─ TaskAttempt (id: uuid-1, attempt: 1, status: Failed, error: "timeout")
  │    └─ TaskAttempt (id: uuid-2, attempt: 2, status: Failed, error: "conn refused")
  │    └─ TaskAttempt (id: uuid-3, attempt: 3, status: Completed, result: {...})
  │
  └─ TaskState (task_b, status: Running)
       └─ TaskAttempt (id: uuid-4, attempt: 1, status: Running)
```

### TaskAttempt Structure

```rust
/// A single execution attempt of a task.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskAttempt {
    /// Unique identifier for this attempt
    pub id: Uuid,

    /// Reference to parent TaskState
    pub task_state_id: Uuid,

    /// Attempt number (1-based)
    pub attempt: u32,

    /// Current status of this attempt
    pub status: AttemptStatus,

    /// Result on success
    pub result: Option<serde_json::Value>,

    /// Error message on failure
    pub error: Option<String>,

    /// When this attempt was created/dispatched
    pub created_at: DateTime<Utc>,

    /// When execution started (worker picked it up)
    pub started_at: Option<DateTime<Utc>>,

    /// When this attempt completed (success or failure)
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum AttemptStatus {
    /// Dispatched to executor, waiting for worker
    Dispatched,
    /// Worker started execution
    Running,
    /// Completed successfully
    Completed,
    /// Failed (may retry)
    Failed,
    /// Cancelled
    Cancelled,
}
```

### Updated TaskState

```rust
pub struct TaskState {
    pub id: Uuid,
    pub dag_execution_id: Uuid,
    pub task_id: TaskId,
    pub task_name: String,

    /// Aggregate status (derived from attempts)
    pub status: TaskStatus,

    /// Current attempt number
    pub current_attempt: u32,

    /// Maximum retry attempts
    pub max_attempts: u32,

    // ... other fields (rollback_task, is_idempotent, etc.)
}
```

### Event References Attempt ID

```rust
Event::TaskCompleted {
    execution_id: Uuid,
    attempt_id: Uuid,      // References specific TaskAttempt
    task_name: String,
    result: serde_json::Value,
    // ...
}
```

### Idempotency via Attempt ID

```rust
async fn handle_task_completed(&self, event: TaskCompleted) -> DagResult<()> {
    self.backend.transaction(|mut tx| Box::pin(async move {
        // Load the specific attempt
        let attempt: Option<TaskAttempt> = tx.get(
            TASK_ATTEMPTS_COLLECTION,
            &event.attempt_id.to_string()
        ).await?;

        let Some(mut attempt) = attempt else {
            // Attempt doesn't exist - likely stale event
            return Ok(());
        };

        // Idempotency: already processed
        if attempt.status == AttemptStatus::Completed {
            return Ok(()); // No-op
        }

        // Update attempt
        attempt.status = AttemptStatus::Completed;
        attempt.result = Some(event.result);
        attempt.completed_at = Some(Utc::now());
        tx.set(TASK_ATTEMPTS_COLLECTION, &attempt.id.to_string(), &attempt).await?;

        // Update parent TaskState
        let mut task_state: TaskState = tx.get(...).await?;
        task_state.status = TaskStatus::Completed;
        tx.set(TASK_STATES_COLLECTION, ..., &task_state).await?;

        // Update execution progress
        let mut execution: DagExecution = tx.get(...).await?;
        execution.tasks_completed += 1;
        tx.set(DAG_EXECUTIONS_COLLECTION, ..., &execution).await?;

        Ok(())
    })).await?;

    // Send ack after commit
    event.ack_tx.send(Ok(()))?;
    Ok(())
}
```

---

## Problem Analysis

### Current State Update Flow

The `tick()` method performs these updates **without transactions**:

```
1. Load execution
2. Pending → Running transition (persist)
3. Load task states
4. For each ready task:
   └─ Mark as Running (persist)
   └─ Execute task
5. Process events:
   └─ TaskCompleted → mark_task_completed (persist task only)
   └─ TaskFailed → mark_task_failed (persist task only)
6. Update execution progress (persist)
7. Check completion → update status (persist)
```

### Crash Vulnerabilities

| Scenario | Crash Point | Result |
|----------|-------------|--------|
| A | After task marked Running, before execution | Task stuck as "Running" |
| B | After task completed, before progress update | `tasks_completed` counter stale |
| C | After progress update, before status change | Execution stuck as "Running" |

### Current Recovery

- `reset_interrupted_tasks()` handles scenario A (Running → Pending)
- No handling for scenarios B and C (stale counters, stuck status)

---

## Solution Design

### Part 1: Transactional Updates

#### Task Completion Handling

```rust
// Current: Two separate updates (vulnerable)
mark_task_completed(&mut task_state, result);
update_task_state(&self.backend, &task_state).await?;
// (execution progress updated later, separately)

// New: Single transaction (atomic)
async fn handle_task_completed_atomic(
    &self,
    execution_id: ExecutionId,
    task_name: &str,
    result: serde_json::Value,
) -> DagResult<()> {
    self.backend.transaction(|mut tx| {
        Box::pin(async move {
            // Load current state within transaction
            let mut task_state: TaskState = tx
                .get(TASK_STATES_COLLECTION, &task_key)
                .await?
                .ok_or(SchedulerError::TaskNotFound)?;

            let mut execution: DagExecution = tx
                .get(DAG_EXECUTIONS_COLLECTION, &execution_id.to_string())
                .await?
                .ok_or(SchedulerError::ExecutionNotFound)?;

            // Update task
            task_state.status = TaskStatus::Completed;
            task_state.result = Some(result);
            task_state.completed_at = Some(Utc::now());

            // Update execution progress
            execution.tasks_completed += 1;

            // Persist both atomically
            tx.set(TASK_STATES_COLLECTION, &task_state.storage_key(), &task_state).await?;
            tx.set(DAG_EXECUTIONS_COLLECTION, &execution.id.to_string(), &execution).await?;

            Ok(())
        })
    }).await
}
```

#### Task Failure Handling

Same pattern as completion, updating `tasks_failed` counter.

#### Execution Status Transitions

```rust
// Wrap status change + progress update atomically
self.backend.transaction(|mut tx| {
    Box::pin(async move {
        let mut execution: DagExecution = tx
            .get(DAG_EXECUTIONS_COLLECTION, &execution_id.to_string())
            .await?
            .ok_or(SchedulerError::ExecutionNotFound)?;

        execution.status = new_status;
        execution.completed_at = Some(Utc::now());

        tx.set(DAG_EXECUTIONS_COLLECTION, &execution.id.to_string(), &execution).await?;
        Ok(())
    })
}).await
```

### Part 2: Startup Verification

#### VerificationReport Structure

```rust
/// Report of inconsistencies found and repairs made during verification.
#[derive(Default, Debug, Clone)]
pub struct VerificationReport {
    /// Number of executions checked
    pub executions_checked: usize,
    /// Progress counter mismatches found and repaired
    pub progress_mismatches: Vec<ProgressMismatch>,
    /// Tasks that were interrupted (Running → Pending)
    pub interrupted_tasks: Vec<InterruptedTask>,
    /// Execution status corrections made
    pub status_corrections: Vec<StatusCorrection>,
}

#[derive(Debug, Clone)]
pub struct ProgressMismatch {
    pub execution_id: Uuid,
    pub dag_name: String,
    pub stored_completed: usize,
    pub actual_completed: usize,
    pub stored_failed: usize,
    pub actual_failed: usize,
}

#[derive(Debug, Clone)]
pub struct InterruptedTask {
    pub execution_id: Uuid,
    pub task_name: String,
}

#[derive(Debug, Clone)]
pub struct StatusCorrection {
    pub execution_id: Uuid,
    pub old_status: DagStatus,
    pub new_status: DagStatus,
    pub reason: String,
}
```

#### verify_and_repair() Method

```rust
impl<B: StorageBackend, E: Executor> Scheduler<B, E> {
    /// Verify state consistency and repair any inconsistencies.
    ///
    /// This method should be called after creating a new Scheduler instance
    /// to ensure the state is consistent after a potential crash.
    ///
    /// # Returns
    ///
    /// A `VerificationReport` containing details of any inconsistencies
    /// found and repairs made.
    ///
    /// # Example
    ///
    /// ```rust
    /// let scheduler = Scheduler::new(backend, executor, config);
    /// let report = scheduler.verify_and_repair().await?;
    ///
    /// if !report.progress_mismatches.is_empty() {
    ///     tracing::warn!("Repaired {} progress mismatches", report.progress_mismatches.len());
    /// }
    /// ```
    pub async fn verify_and_repair(&self) -> DagResult<VerificationReport> {
        let mut report = VerificationReport::default();

        // 1. Find all non-terminal executions
        let active_executions = self.find_active_executions().await?;
        report.executions_checked = active_executions.len();

        for execution in active_executions {
            // 2. Load task states
            let task_states = self.get_task_states(&execution.id).await?;

            // 3. Recalculate progress from task states (source of truth)
            let actual_completed = task_states.iter()
                .filter(|t| !t.is_rollback && t.status == TaskStatus::Completed)
                .count();
            let actual_failed = task_states.iter()
                .filter(|t| !t.is_rollback && t.status == TaskStatus::Failed)
                .count();

            // 4. Check for progress mismatches
            if execution.tasks_completed != actual_completed
               || execution.tasks_failed != actual_failed {
                report.progress_mismatches.push(ProgressMismatch {
                    execution_id: execution.id,
                    dag_name: execution.dag_name.clone(),
                    stored_completed: execution.tasks_completed,
                    actual_completed,
                    stored_failed: execution.tasks_failed,
                    actual_failed,
                });

                // 5. Repair: update execution with correct counts
                let mut fixed = execution.clone();
                fixed.tasks_completed = actual_completed;
                fixed.tasks_failed = actual_failed;
                self.backend
                    .set(DAG_EXECUTIONS_COLLECTION, &fixed.id.to_string(), &fixed)
                    .await?;
            }

            // 6. Track interrupted tasks
            for task in &task_states {
                if task.status == TaskStatus::Running {
                    report.interrupted_tasks.push(InterruptedTask {
                        execution_id: execution.id,
                        task_name: task.task_name.clone(),
                    });
                }
            }

            // 7. Check for stuck status (all tasks terminal but execution not)
            let all_terminal = task_states.iter()
                .filter(|t| !t.is_rollback)
                .all(|t| t.is_terminal());

            if all_terminal && !execution.status.is_terminal() {
                let has_failed = task_states.iter()
                    .any(|t| !t.is_rollback && t.status == TaskStatus::Failed && !t.can_retry());

                let new_status = if has_failed {
                    DagStatus::Failed
                } else {
                    DagStatus::Completed
                };

                report.status_corrections.push(StatusCorrection {
                    execution_id: execution.id,
                    old_status: execution.status.clone(),
                    new_status: new_status.clone(),
                    reason: "All tasks terminal but execution was not".to_string(),
                });

                let mut fixed = execution.clone();
                fixed.status = new_status;
                fixed.completed_at = Some(Utc::now());
                self.backend
                    .set(DAG_EXECUTIONS_COLLECTION, &fixed.id.to_string(), &fixed)
                    .await?;
            }
        }

        // 8. Reset interrupted tasks (Running → Pending)
        self.reset_interrupted_tasks().await?;

        Ok(report)
    }
}
```

---

## Implementation Tasks

Each phase will be implemented as a separate PR.

### DES009-P1: Data Model

**Branch:** `feat/des009-p1-data-model`

- [ ] Add `TaskAttempt` struct and `AttemptStatus` enum
- [ ] Add `TASK_ATTEMPTS_COLLECTION` constant
- [ ] Update `TaskState` to reference current attempt
- [ ] Update `Event` variants to include `attempt_id`

### DES009-P2: Event Acknowledgment

**Branch:** `feat/des009-p2-event-acknowledgment`

**Worker State Machine:**
- [ ] Add `WorkerMode` enum (OneShot, Continuous)
- [ ] Add `WorkerConfig` struct with ack timeout/retry settings
- [ ] Add `WorkerState` enum with all execution states
- [ ] Implement state transition logic in `Worker::run()`
- [ ] Implement `handle_awaiting_*_ack` methods with timeout and retry

**Transport Modifications:**
- [ ] Add `EventAck` variant to `Event` enum
- [ ] Add `request_id` field to lifecycle events for ack correlation
- [ ] Enable bidirectional channel transport (Worker can receive events)
- [ ] Update `ChannelClientTransport::recv()` to return event stream

**Executor Changes:**
- [ ] Wrap incoming events in `AcknowledgedEvent` when forwarding to Scheduler
- [ ] Send `EventAck` back to Worker via transport after receiving ack from Scheduler

**Scheduler Changes:**
- [ ] Update `process_events()` to handle `AcknowledgedEvent`
- [ ] Send ack via `ack_tx` after transaction commit

### DES009-P3: Transactional Updates

**Branch:** `feat/des009-p3-transactional-updates`

- [ ] Refactor `handle_task_started` - create attempt, tx, ack
- [ ] Refactor `handle_task_completed` - update attempt, tx, ack
- [ ] Refactor `handle_task_failed` - update attempt, tx, ack
- [ ] Update `tick()` dispatch to create TaskAttempt

### DES009-P4: Verification

**Branch:** `feat/des009-p4-verification`

- [ ] Add `VerificationReport` and related structs
- [ ] Add `verify_and_repair()` method
- [ ] Handle orphaned attempts (Dispatched/Running on startup)

### DES009-P5: Testing

**Branch:** `feat/des009-p5-testing`

- [ ] Add tests for TaskAttempt lifecycle
- [ ] Add tests for idempotent event handling
- [ ] Add tests for verification and repair
- [ ] Add tests for ack retry behavior

---

## Files to Modify

| File | Changes |
|------|---------|
| `libs/orchestrator/src/scheduler/state.rs` | Add `TaskAttempt`, `AttemptStatus`, `VerificationReport` |
| `libs/orchestrator/src/scheduler/mod.rs` | Update event handlers, add `verify_and_repair()` |
| `libs/orchestrator/src/scheduler/orchestration.rs` | Update `tick()` to create attempts |
| `libs/orchestrator/src/events.rs` | Add `attempt_id`, `request_id`, `EventAck` variant |
| `libs/orchestrator/src/executor/mod.rs` | Forward `AcknowledgedEvent` to Scheduler, relay acks back |
| `libs/orchestrator/src/executor/worker.rs` | Worker state machine with ack handling |
| `libs/orchestrator/src/executor/state.rs` | New: `WorkerState`, `WorkerMode`, `WorkerConfig` |
| `libs/orchestrator/src/transport/mod.rs` | Enable bidirectional transport |
| `libs/orchestrator/src/transport/channel.rs` | Bidirectional channel transport |
| `libs/orchestrator/tests/scheduler_attempt_tests.rs` | New test file |
| `libs/orchestrator/tests/scheduler_verification_tests.rs` | New test file |
| `libs/orchestrator/tests/worker_state_machine_tests.rs` | New test file |

---

## Testing Strategy

### Task Attempt Tests

```rust
#[tokio::test]
async fn test_dispatch_creates_attempt() {
    // 1. Schedule DAG
    // 2. tick() dispatches task
    // 3. Assert TaskAttempt created with status = Dispatched
}

#[tokio::test]
async fn test_task_started_updates_attempt() {
    // 1. Create TaskAttempt in Dispatched state
    // 2. Send TaskStarted event
    // 3. Assert attempt.status = Running, started_at set
}

#[tokio::test]
async fn test_retry_creates_new_attempt() {
    // 1. Create TaskAttempt that failed
    // 2. tick() retries the task
    // 3. Assert new TaskAttempt created with attempt = 2
    // 4. Assert old attempt preserved with status = Failed
}
```

### Idempotency Tests

```rust
#[tokio::test]
async fn test_duplicate_task_completed_is_noop() {
    // 1. Create TaskAttempt in Completed state
    // 2. Send TaskCompleted with same attempt_id
    // 3. Assert no state change, ack sent
    // 4. Assert tasks_completed counter not incremented again
}

#[tokio::test]
async fn test_stale_attempt_id_ignored() {
    // 1. Send TaskCompleted with non-existent attempt_id
    // 2. Assert no error, ack sent
}
```

### Verification Tests

```rust
#[tokio::test]
async fn test_verify_repairs_progress_mismatch() {
    // 1. Create execution with completed attempts
    // 2. Manually corrupt: set tasks_completed = 0
    // 3. Call verify_and_repair()
    // 4. Assert execution.tasks_completed matches actual count
}

#[tokio::test]
async fn test_verify_handles_orphaned_attempts() {
    // 1. Create TaskAttempt in Dispatched state (scheduler crashed before worker started)
    // 2. Call verify_and_repair()
    // 3. Assert attempt marked as Failed or reset for retry
}
```

### Acknowledgment Tests

```rust
#[tokio::test]
async fn test_ack_sent_after_commit() {
    // 1. Send TaskCompleted event
    // 2. Assert ack received
    // 3. Assert state persisted before ack
}

#[tokio::test]
async fn test_ack_error_on_transaction_failure() {
    // 1. Inject storage error
    // 2. Send TaskCompleted event
    // 3. Assert ack contains error
}
```

### Worker State Machine Tests

```rust
#[tokio::test]
async fn test_worker_state_transitions() {
    // 1. Create Worker with mock transport
    // 2. Send TaskAssignment
    // 3. Assert transitions: Idle → Resolving → SendingStarted → AwaitingStartedAck
    // 4. Send EventAck
    // 5. Assert transition: AwaitingStartedAck → Executing
}

#[tokio::test]
async fn test_worker_ack_timeout_retry_send() {
    // 1. Create Worker with short ack_timeout
    // 2. Send TaskAssignment, let Worker send TaskStarted
    // 3. Don't send EventAck (timeout)
    // 4. Assert Worker retries sending (back to SendingStarted)
    // 5. Assert send_retry_count incremented
}

#[tokio::test]
async fn test_worker_ack_max_send_retries_error() {
    // 1. Create Worker with ack_max_retries = 2
    // 2. Send TaskAssignment
    // 3. Timeout 3 times (exceed max send retries)
    // 4. Assert Worker transitions to Error state
}

#[tokio::test]
async fn test_worker_oneshot_mode_terminates() {
    // 1. Create Worker with mode = OneShot
    // 2. Complete full task lifecycle (including result ack)
    // 3. Assert Worker transitions to Terminated (not Idle)
}

#[tokio::test]
async fn test_worker_continuous_mode_loops() {
    // 1. Create Worker with mode = Continuous
    // 2. Complete full task lifecycle (including result ack)
    // 3. Assert Worker transitions back to Idle
    // 4. Can process another TaskAssignment
}

#[tokio::test]
async fn test_worker_task_failure_reports_to_scheduler() {
    // 1. Create Worker with task that fails
    // 2. Execute task, task returns error
    // 3. Assert Worker sends TaskFailed event
    // 4. Assert Worker waits for ack (AwaitingResultAck)
    // 5. Send EventAck
    // 6. Assert Worker transitions to Done
    // Note: Worker does NOT retry - Scheduler handles retry logic
}
```

---

## Breaking Changes

- `Event::TaskStarted`, `TaskCompleted`, `TaskFailed` now require `attempt_id` and `request_id`
- `Event::TaskFailed` no longer has `will_retry` field (Scheduler owns retry decisions)
- `TaskStatus::RetryPending` added - distinguishes "failed with retries" from "never started"
- `TaskStatus::Scheduled` added - task dispatched to Worker, awaiting confirmation
- `TaskState.attempt` removed (use `current_attempt` + `TaskAttempt` records)
- New `Event::EventAck` variant added for acknowledgment responses
- `Worker` API changed: now uses state machine pattern with `WorkerConfig`
- `ClientTransport::recv()` now returns event stream (bidirectional)
