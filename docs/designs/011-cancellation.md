---
title: "DES-011: Scheduler Cancellation"
date: 2025-12-15
status: completed
iteration: 4
author: Pergamini Team
tags: [design, pctl, orchestrator, scheduler, cancellation]
priority: high
epic: EPIC-002
feature: EPIC002-F3
related_adrs: [ADR-003]
related_designs: [DES-005, DES-010]
changelog:
  - 2025-01-02 (v4): Added epic/feature fields, updated Implementation Checklist nomenclature
  - 2025-12-16 (v3): Transport-based cancellation signaling - CancellationToken not serializable
  - 2025-12-15 (v2): Consolidated tasks into 3 Trello cards, resolved open questions
  - 2025-12-15 (v1): Initial design - extracted from DES-005 cancellation model
---

# DES-011: Scheduler Cancellation

## Overview

This document defines the implementation plan for DAG execution cancellation at the Scheduler level. Cancellation allows users to stop a running DAG execution gracefully, giving tasks a chance to clean up resources before being forcefully terminated.

**Related Work:**
- DES-005 defines the two-level cancellation model (cooperative + forceful)
- DES-010 added `DagStatus::Cancelled` for rollback orchestration
- ADR-003 includes cancellation in Phase 1 roadmap

---

## Current Status

### Already Implemented

| Component | Location | Status |
|-----------|----------|--------|
| `DagStatus::Cancelled` | `state.rs` | Done (DES010) |
| `DagStatus::Cancelling` | `state.rs` | Done (DES011-01) |
| `TaskStatus::Cancelled` | `state.rs` | Done (DES011-01) |
| `Event::DagCancelled` | `events.rs` | Done (DES011-01) |
| `cancellation_grace_period` in config | `scheduler/config.rs` | Done (DES011-01) |
| `NotCancellable` error variant | `scheduler/error.rs` | Done (DES011-01) |
| `TaskOutcome::Cancelled` | `executor/mod.rs` | Done |
| `CancellationToken` in `ExecutionContext` | `executor/mod.rs` | Done |
| `ctx.is_cancelled()` method | `executor/mod.rs` | Done |
| `Executor::cancel_task()` trait method | `executor/mod.rs` | Done |
| `LocalExecutor::cancel_task()` | `executor/local.rs` | Done |

### Not Yet Implemented

| Component | Location | Required |
|-----------|----------|----------|
| `Event::TaskCancel` | `events.rs` | Yes |
| `Executor::signal_cancellation()` | `executor/mod.rs` | Yes |
| `LocalExecutor::signal_cancellation()` | `executor/local.rs` | Yes |
| `RunningTask` metadata (worker_id, etc.) | `executor/local.rs` | Yes |
| Worker cancellation handling in `handle_executing()` | `worker/execution.rs` | Yes |
| `EventSender.is_cancelled()` | `events.rs` | Yes |
| `Scheduler::cancel()` method | `scheduler/mod.rs` | Yes |
| Cancellation handling in `tick()` | `scheduler/execution.rs` | Yes |

---

## Two-Level Cancellation Model

The system supports two levels of cancellation (from DES-005):

### Level 1: Cooperative Cancellation (Graceful)

Tasks periodically check for cancellation and clean up:

```rust
async fn my_task(ctx: &ExecutionContext) -> TaskResult {
    for item in items {
        // Check for cancellation periodically
        if ctx.is_cancelled() {
            cleanup().await;
            return Err(TaskError::cancelled("task cancelled"));
        }
        process(item).await?;
    }
    Ok(result)
}
```

**Behavior:**
- Scheduler signals cancellation via `CancellationToken::cancel()`
- Task checks `ctx.is_cancelled()` and exits gracefully
- Task can perform cleanup before returning

### Level 2: Forceful Cancellation

If the task doesn't respond within the grace period:

```rust
// After grace period expires
executor.cancel_task(task_id).await;
```

**Backend-specific implementation:**

| Backend | Forceful Cancellation |
|---------|----------------------|
| LocalExecutor | `JoinHandle::abort()` |
| K8sExecutor | Delete Kubernetes Job |

---

## Transport-Based Cancellation Architecture

### The Problem: CancellationToken is Not Serializable

The original design assumed the Scheduler could pass a `CancellationToken` to the Worker, which the task would check via `ctx.is_cancelled()`. However, this doesn't work because:

1. **CancellationToken uses shared memory** - It's backed by `Arc<AtomicBool>` internally
2. **Workers communicate via transport** - Events are serialized (JSON) and sent over channels/network
3. **The token cannot be serialized** - No way to "send" it to the Worker

### Solution: Event-Based Cancellation Signal

Instead of passing the token, we send a **cancellation event** through the transport:

```
┌─────────────┐                                    ┌────────────┐
│  Scheduler  │                                    │   Worker   │
│             │                                    │            │
│  cancel()   │                                    │            │
│      │      │                                    │            │
│      ▼      │     Event::TaskCancel              │            │
│  executor   │  ─────────────────────────────────▶│  (recv)    │
│  .signal_   │      (via transport)               │      │     │
│  cancellation()                                  │      ▼     │
│             │                                    │  token     │
│             │                                    │  .cancel() │
│             │                                    │      │     │
│             │                                    │      ▼     │
│             │                                    │  Task sees │
│             │                                    │  cancelled │
└─────────────┘                                    └────────────┘
```

### Worker Cancellation Handling

The Worker needs to listen for cancellation signals while executing a task. This requires using `tokio::select!` to race task execution against transport events:

```rust
// In Worker::handle_executing()
async fn handle_executing(
    &self,
    context: WorkerTaskContext,
    stream: &mut EventStream,
    token: CancellationToken,  // Worker's own token
) -> WorkerState {
    let dag = /* build dag */;
    let task = /* find task */;

    // Create event sender with cancellation support
    let event_sender = EventSender::new(/* ... */)
        .with_cancellation_token(token.clone());

    tokio::select! {
        // Normal task execution
        result = task.execute(event_sender) => {
            match result {
                Ok(output) => WorkerState::SendingCompleted { context, result: output, .. },
                Err(e) => WorkerState::SendingFailed { context, error: e.to_string(), .. },
            }
        }

        // Listen for cancellation signal
        Some(Ok(event)) = stream.next() => {
            match event {
                Event::TaskCancel { task_id, .. } if task_id == context.task_id => {
                    // Signal cooperative cancellation
                    token.cancel();

                    // Give task a moment to respond
                    tokio::time::sleep(Duration::from_millis(100)).await;

                    // Task didn't exit, will be force-cancelled by Executor
                    WorkerState::SendingFailed {
                        context,
                        error: "task cancelled".to_string(),
                        send_retry_count: 0,
                    }
                }
                _ => {
                    // Other event, continue executing
                    // (re-enter this state - simplified here)
                    WorkerState::Executing { context }
                }
            }
        }
    }
}
```

### New Event Type: TaskCancel

```rust
// In events.rs
pub enum Event {
    // ... existing variants ...

    /// Signal to cancel a running task.
    ///
    /// Sent by Executor to Worker via transport when Scheduler requests
    /// cancellation. The Worker should signal its CancellationToken and
    /// give the task a chance to exit gracefully.
    TaskCancel {
        execution_id: Uuid,
        dag_name: String,
        task_id: Uuid,
        task_name: String,
        /// Reason for cancellation (for logging)
        reason: String,
        timestamp: DateTime<Utc>,
    },
}
```

### Updated Executor Trait

```rust
#[async_trait]
pub trait Executor: Send + Sync + 'static {
    // ... existing methods ...

    /// Signal cooperative cancellation to a running task.
    ///
    /// Sends a cancellation event via transport. The Worker receives this
    /// and signals its internal CancellationToken. The task can check
    /// `is_cancelled()` and exit gracefully.
    ///
    /// This is called first, before `cancel_task()`. The Scheduler waits
    /// for the grace period, then calls `cancel_task()` if the task is
    /// still running.
    ///
    /// # Returns
    /// * `Ok(true)` - Signal sent successfully
    /// * `Ok(false)` - Task not found (already completed)
    /// * `Err(ExecutorError)` - Transport failure
    async fn signal_cancellation(&self, task_id: Uuid, reason: &str) -> Result<bool, ExecutorError>;
}
```

### LocalExecutor Implementation

```rust
impl<S, C> Executor for LocalExecutor<S, C>
where
    S: ServerTransport,
    C: ClientConnector,
{
    async fn signal_cancellation(&self, task_id: Uuid, reason: &str) -> Result<bool, ExecutorError> {
        // Check if task is running
        let task_info = {
            let running = self.running_tasks.read();
            running.get(&task_id).map(|t| (t.worker_id, t.execution_id, t.dag_name.clone(), t.task_name.clone()))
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
        // Forceful cancellation - abort the JoinHandle
        match self.running_tasks.write().remove(&task_id) {
            Some(running) => {
                running.handle.abort();
                Ok(true)
            }
            None => Ok(false),
        }
    }
}
```

### Task Access to Cancellation

For tasks to check `is_cancelled()`, we need to pass the token. Options:

**Option A: Via EventSender (Recommended)**

```rust
// In EventSender
pub struct EventSender {
    // ... existing fields ...
    cancellation_token: Option<CancellationToken>,
}

impl EventSender {
    pub fn is_cancelled(&self) -> bool {
        self.cancellation_token
            .as_ref()
            .map(|t| t.is_cancelled())
            .unwrap_or(false)
    }
}

// Task usage
async fn my_task(events: EventSender) -> TaskResult {
    for item in items {
        if events.is_cancelled() {
            return Err(TaskError::cancelled("task cancelled"));
        }
        process(item).await?;
    }
    Ok(result)
}
```

**Option B: Via separate context parameter**

```rust
// Change task signature
type TaskFn = Box<dyn Fn(EventSender, CancellationToken) -> BoxFuture<TaskResult>>;
```

We choose **Option A** as it requires fewer changes to existing task signatures.

---

## Cancellation Flow

### Scheduler.cancel() Pseudocode

```rust
impl<B, E, R> Scheduler<B, E, R> {
    /// Cancel a running DAG execution.
    ///
    /// # Cancellation Process
    ///
    /// 1. Validate execution exists and is cancellable
    /// 2. Mark execution as Cancelling (prevents new task dispatches)
    /// 3. For each running task:
    ///    a. Signal cooperative cancellation via transport (Event::TaskCancel)
    ///    b. Wait for grace period
    ///    c. Force cancel if still running (JoinHandle::abort)
    /// 4. Mark pending/running tasks as Cancelled
    /// 5. Update execution status to Cancelled
    /// 6. Emit DagCancelled event
    ///
    /// # Returns
    ///
    /// - `Ok(())` if cancellation completed successfully
    /// - `Err(NotFound)` if execution doesn't exist
    /// - `Err(NotCancellable)` if execution is already terminal
    pub async fn cancel(&self, execution_id: ExecutionId) -> DagResult<()> {
        // 1. Load and validate execution
        let mut execution = self.get_execution(&execution_id).await?
            .ok_or(SchedulerError::ExecutionNotFound(execution_id))?;

        if execution.status.is_terminal() {
            return Err(SchedulerError::NotCancellable(execution_id));
        }

        // 2. Transition to Cancelling (atomic)
        execution.status = DagStatus::Cancelling;
        self.backend.set(DAG_EXECUTIONS_COLLECTION, &execution.id.to_string(), &execution).await?;

        // 3. Cancel running tasks
        let mut task_states = self.get_task_states(&execution_id).await?;
        let running_task_ids: Vec<Uuid> = task_states
            .iter()
            .filter(|t| t.status == TaskStatus::Running)
            .map(|t| t.task_id)
            .collect();

        // 3a. Signal cooperative cancellation via transport
        for task_id in &running_task_ids {
            let _ = self.executor.signal_cancellation(*task_id, "DAG cancelled").await;
        }

        // 3b. Wait for grace period
        tokio::time::sleep(self.config.cancellation_grace_period).await;

        // 3c. Force cancel any still-running tasks
        // Reload task states to check which are still running
        task_states = self.get_task_states(&execution_id).await?;
        for task_state in task_states.iter().filter(|t| t.status == TaskStatus::Running) {
            let _ = self.executor.cancel_task(task_state.task_id).await;
        }

        // 4. Mark pending/running tasks as Cancelled
        let mut tasks_cancelled = 0;
        for task_state in &mut task_states {
            if !task_state.status.is_terminal() {
                task_state.status = TaskStatus::Cancelled;
                update_task_state(&self.backend, task_state).await?;
                tasks_cancelled += 1;
            }
        }

        // 5. Update execution status
        let tasks_completed = task_states.iter().filter(|t| t.status == TaskStatus::Completed).count();
        execution.status = DagStatus::Cancelled;
        execution.tasks_completed = tasks_completed;
        execution.completed_at = Some(Utc::now());
        self.backend.set(DAG_EXECUTIONS_COLLECTION, &execution.id.to_string(), &execution).await?;

        // 6. Emit event
        if let Some(ref tx) = self.message_tx {
            let _ = tx.send(Event::DagCancelled {
                execution_id,
                dag_name: execution.dag_name.clone(),
                dag_version: execution.dag_version.clone(),
                tasks_completed,
                tasks_cancelled,
                payload: serde_json::json!({}),
                timestamp: Utc::now(),
            }).await;
        }

        Ok(())
    }
}
```

### State Machine

```
                    cancel()
    ┌─────────────────────────────────────┐
    │                                     ▼
┌───────┐     ┌─────────┐     ┌────────────┐     ┌───────────┐
│Pending│────▶│ Running │────▶│ Cancelling │────▶│ Cancelled │
└───────┘     └─────────┘     └────────────┘     └───────────┘
                  │                                    ▲
                  │           cancel()                 │
                  └────────────────────────────────────┘
                         (if no running tasks)
```

**DagStatus transitions:**
- `Pending` → `Cancelled` (direct, no tasks started)
- `Running` → `Cancelling` → `Cancelled`
- `RollingBack` → `Cancelling` → `Cancelled` (can cancel during rollback)
- `Completed`/`Failed` → Not cancellable (terminal)

---

## Types to Add

### TaskStatus::Cancelled

```rust
// In state.rs
pub enum TaskStatus {
    Pending,
    RetryPending,
    Scheduled,
    Running,
    Completed,
    Failed,
    Skipped,
    Cancelled,  // NEW
}

impl TaskStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            TaskStatus::Completed
            | TaskStatus::Failed
            | TaskStatus::Skipped
            | TaskStatus::Cancelled  // ADD
        )
    }
}
```

### DagStatus::Cancelling

```rust
// In state.rs - check if already exists
pub enum DagStatus {
    Pending,
    Running,
    RollingBack,
    Cancelling,   // Intermediate state during cancellation
    Completed,
    Failed,
    Cancelled,
}
```

### Event::DagCancelled

```rust
// In events.rs
pub enum Event {
    // ... existing variants ...

    /// DAG execution was cancelled.
    DagCancelled {
        execution_id: Uuid,
        dag_name: String,
        dag_version: String,
        tasks_completed: usize,
        tasks_cancelled: usize,
        payload: serde_json::Value,
        timestamp: DateTime<Utc>,
    },
}
```

### SchedulerConfig Addition

```rust
// In scheduler/config.rs
pub struct SchedulerConfig {
    pub max_parallelism: usize,
    pub dag_retry: DagRetryConfig,
    pub cancellation_grace_period: Duration,  // NEW - default 5 seconds
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            max_parallelism: 4,
            dag_retry: DagRetryConfig::default(),
            cancellation_grace_period: Duration::from_secs(5),
        }
    }
}

impl SchedulerConfig {
    pub fn with_cancellation_grace_period(mut self, duration: Duration) -> Self {
        self.cancellation_grace_period = duration;
        self
    }
}
```

---

## Design Decisions (Resolved)

### Q1: Should `Cancelling` be a separate DagStatus?

**Decision:** Yes (Option A) - explicit intermediate state during cancellation. Prevents race conditions where `tick()` might dispatch new tasks during cancellation.

### Q2: How to signal cancellation to Workers?

**Decision:** Transport-based signaling via `Event::TaskCancel` (Option B).

**Options considered:**
- Option A: Pass `CancellationToken` to Worker
- Option B: Send cancellation event via transport ✅

**Rationale:** `CancellationToken` is not serializable (uses `Arc<AtomicBool>` internally). Since Workers communicate via transport (events serialized as JSON), we must use event-based signaling. The Worker creates its own token, receives the cancel event, and signals its local token.

### Q3: Should we emit TaskCancelled events?

**Decision:** No (Option B) - only emit `DagCancelled` with count. Individual task states are available via `get_task_states()`.

### Q4: Cancel during RollingBack?

**Decision:** Allow (Option A) - user explicitly wants to stop, respect that.

### Q5: How should tasks check for cancellation?

**Decision:** Via `EventSender.is_cancelled()` method (Option A).

**Options considered:**
- Option A: Add `is_cancelled()` to `EventSender` ✅
- Option B: Change task signature to receive `CancellationToken` separately

**Rationale:** Option A requires fewer changes to existing task signatures. The `EventSender` already has access to execution context, so adding cancellation support is natural.

---

## Implementation Checklist

**Epic:** [EPIC-002] Scheduler
**Feature:** [EPIC002-F3] Cancellation

| Task | Description | Status |
|------|-------------|--------|
| EPIC002-F3-01 | Add cancellation types and config | ✅ Done |
| EPIC002-F3-02 | Implement transport-based cancellation signaling | ✅ Done |
| EPIC002-F3-03 | Implement Scheduler::cancel() and tick() handling | ✅ Done |
| EPIC002-F3-04 | Add cancellation tests | ✅ Done |

### EPIC002-F3-01: Add cancellation types and config ✅

**Scope:**
- Add `TaskStatus::Cancelled` variant
- Add `DagStatus::Cancelling` variant
- Update `is_terminal()` for both
- Add `Event::DagCancelled` variant
- Add `cancellation_grace_period` to SchedulerConfig (default: 5s)
- Add `NotCancellable` error variant

**Files:** `state.rs`, `events.rs`, `scheduler/config.rs`, `scheduler/error.rs`

### EPIC002-F3-02: Implement transport-based cancellation signaling

**Scope:**
- Add `Event::TaskCancel` variant to events.rs
- Add `signal_cancellation(task_id, reason)` to Executor trait
- Update `RunningTask` struct to store worker metadata (worker_id, execution_id, dag_name, task_name)
- Implement `LocalExecutor::signal_cancellation()` - sends TaskCancel via transport
- Add `is_cancelled()` method to `EventSender`
- Add `with_cancellation_token()` builder to `EventSender`
- Update Worker's `handle_executing()` to use `tokio::select!` for cancellation
- Worker creates own `CancellationToken` and passes to `EventSender`

**Files:**
- `events.rs` - Add `Event::TaskCancel`, update `EventSender`
- `executor/mod.rs` - Add `signal_cancellation()` to trait
- `executor/local.rs` - Update `RunningTask`, implement `signal_cancellation()`
- `worker/execution.rs` - Update `handle_executing()` with select! and token

### EPIC002-F3-03: Implement Scheduler::cancel() and tick() handling

**Scope:**
- Implement `Scheduler::cancel()` method with two-phase cancellation:
  1. Signal cooperative cancellation via `executor.signal_cancellation()`
  2. Wait for grace period
  3. Force cancel via `executor.cancel_task()`
  4. Mark non-terminal tasks as Cancelled
  5. Emit `Event::DagCancelled`
- Update `tick()` to return early for `Cancelling` status
- Prevent new task dispatches during cancellation

**Files:** `scheduler/mod.rs` or new `scheduler/cancellation.rs`, `scheduler/execution.rs`

### EPIC002-F3-04: Add cancellation tests

**Scope:**
- Unit tests for `Event::TaskCancel` serialization
- Unit tests for `EventSender.is_cancelled()`
- Unit tests for `signal_cancellation()` in LocalExecutor
- Unit tests for `Scheduler::cancel()` state transitions
- Integration tests for cooperative cancellation (task checks `is_cancelled()`)
- Integration tests for forceful cancellation (task ignores signal)
- Edge case tests (already terminal, not found, during rollback)

---

## Files to Modify

| File | Changes | Task |
|------|---------|------|
| `libs/orchestrator/src/state.rs` | Add `TaskStatus::Cancelled`, `DagStatus::Cancelling` | EPIC002-F3-01 ✅ |
| `libs/orchestrator/src/events.rs` | Add `Event::DagCancelled`, `Event::TaskCancel`, update `EventSender` | EPIC002-F3-01 ✅, EPIC002-F3-02 ✅ |
| `libs/orchestrator/src/scheduler/config.rs` | Add `cancellation_grace_period` | EPIC002-F3-01 ✅ |
| `libs/orchestrator/src/scheduler/error.rs` | Add `NotCancellable` error | EPIC002-F3-01 ✅ |
| `libs/orchestrator/src/executor/mod.rs` | Add `signal_cancellation()` to trait | EPIC002-F3-02 ✅ |
| `libs/orchestrator/src/executor/local.rs` | Update `RunningTask`, implement `signal_cancellation()` | EPIC002-F3-02 ✅ |
| `libs/orchestrator/src/worker/execution.rs` | Update `handle_executing()` with select! and cancellation handling | EPIC002-F3-02 ✅ |
| `libs/orchestrator/src/scheduler/mod.rs` | Add `cancel()` method | EPIC002-F3-03 ✅ |
| `libs/orchestrator/src/scheduler/execution.rs` | Handle `Cancelling` in `tick()` | EPIC002-F3-03 ✅ |

---

## Test Cases

### Unit Tests

```rust
#[tokio::test]
async fn test_cancel_pending_execution() {
    // Execution in Pending state → directly to Cancelled
}

#[tokio::test]
async fn test_cancel_running_execution() {
    // Execution in Running state → Cancelling → Cancelled
}

#[tokio::test]
async fn test_cancel_already_completed() {
    // Returns error - not cancellable
}

#[tokio::test]
async fn test_cancel_marks_pending_tasks_cancelled() {
    // Pending tasks become Cancelled, completed tasks unchanged
}

#[tokio::test]
async fn test_cancellation_grace_period() {
    // Verify cooperative cancellation is signaled before force cancel
}

#[tokio::test]
async fn test_dag_cancelled_event_emitted() {
    // Verify DagCancelled event is sent to message channel
}
```

### Integration Tests

```rust
#[tokio::test]
async fn test_cancel_with_running_task_cooperative() {
    // Task checks is_cancelled() and exits gracefully
}

#[tokio::test]
async fn test_cancel_with_running_task_forceful() {
    // Task ignores cancellation, gets force-cancelled after grace period
}
```

---

## References

- [DES-005: Executor](./005-executor.md) - Cancellation model definition
- [DES-010: Rollback Orchestration](./010-rollback-orchestration.md) - DagStatus::Cancelled
- [ADR-003: Orchestrator](../adr/003-orchestrator.md) - Phase 1 roadmap
