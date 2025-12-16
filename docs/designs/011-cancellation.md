---
title: "DES-011: Scheduler Cancellation"
date: 2025-12-15
status: in_progress
iteration: 1
author: Pergamini Team
tags: [design, pctl, orchestrator, scheduler, cancellation]
priority: high
related_adrs: [ADR-003]
related_designs: [DES-005, DES-010]
changelog:
  - 2025-12-15 (v1): Initial design - extracted from DES-005 cancellation model
  - 2025-12-15 (v2): Consolidated tasks into 3 Trello cards, resolved open questions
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
| `TaskOutcome::Cancelled` | `executor/types.rs` | Done |
| `CancellationToken` in `ExecutionContext` | `executor/types.rs` | Done |
| `ctx.is_cancelled()` method | `executor/types.rs` | Done |
| `Executor::cancel_task()` trait method | `executor/mod.rs` | Done |
| `LocalExecutor::cancel_task()` | `executor/local.rs` | Done |

### Not Yet Implemented

| Component | Location | Required |
|-----------|----------|----------|
| `TaskStatus::Cancelled` | `state.rs` | Yes |
| `Event::DagCancelled` | `events.rs` | Yes |
| `Event::TaskCancelled` | `events.rs` | Optional |
| `cancellation_grace_period` in config | `scheduler/config.rs` | Yes |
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
    ///    a. Signal cooperative cancellation via token
    ///    b. Wait for grace period
    ///    c. Force cancel if still running
    /// 4. Mark pending tasks as Cancelled
    /// 5. Update execution status to Cancelled
    /// 6. Emit DagCancelled event
    ///
    /// # Returns
    ///
    /// - `Ok(())` if cancellation initiated successfully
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
        let task_states = self.get_task_states(&execution_id).await?;
        for task_state in task_states.iter().filter(|t| t.status == TaskStatus::Running) {
            // 3a. Signal cooperative cancellation
            if let Some(token) = self.get_cancellation_token(&task_state.task_id()) {
                token.cancel();
            }
        }

        // 3b. Wait for grace period
        tokio::time::sleep(self.config.cancellation_grace_period).await;

        // 3c. Force cancel any still-running tasks
        for task_state in task_states.iter().filter(|t| t.status == TaskStatus::Running) {
            let _ = self.executor.cancel_task(task_state.task_id()).await;
        }

        // 4. Mark pending/running tasks as Cancelled
        for mut task_state in task_states {
            if !task_state.status.is_terminal() {
                task_state.status = TaskStatus::Cancelled;
                update_task_state(&self.backend, &task_state).await?;
            }
        }

        // 5. Update execution status
        execution.status = DagStatus::Cancelled;
        execution.completed_at = Some(Utc::now());
        self.backend.set(DAG_EXECUTIONS_COLLECTION, &execution.id.to_string(), &execution).await?;

        // 6. Emit event
        if let Some(ref tx) = self.message_tx {
            let _ = tx.send(Event::DagCancelled {
                execution_id,
                dag_name: execution.dag_name.clone(),
                dag_version: execution.dag_version.clone(),
                tasks_completed: execution.tasks_completed,
                tasks_cancelled: task_states.iter()
                    .filter(|t| t.status == TaskStatus::Cancelled)
                    .count(),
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

### Q2: How to track CancellationTokens?

**Decision:** Add `signal_cancellation(task_id)` to Executor trait (Option C). Keeps token management internal to Executor, cleaner API.

### Q3: Should we emit TaskCancelled events?

**Decision:** No (Option B) - only emit `DagCancelled` with count. Individual task states are available via `get_task_states()`.

### Q4: Cancel during RollingBack?

**Decision:** Allow (Option A) - user explicitly wants to stop, respect that.

---

## Implementation Tasks

| Task ID | Description | Trello | Status |
|---------|-------------|--------|--------|
| DES011-01 | Add cancellation types and config | [#120](https://trello.com/c/LFiYRYox) | Planning |
| DES011-02 | Implement Scheduler::cancel() and tick() handling | [#121](https://trello.com/c/WYpyId9p) | Planning |
| DES011-03 | Add cancellation tests | [#122](https://trello.com/c/sfhJz87C) | Planning |

### DES011-01: Add cancellation types and config

**Scope:**
- Add `TaskStatus::Cancelled` variant
- Add `DagStatus::Cancelling` variant
- Update `is_terminal()` for both
- Add `Event::DagCancelled` variant
- Add `cancellation_grace_period` to SchedulerConfig (default: 5s)
- Add `NotCancellable` error variant

**Files:** `state.rs`, `events.rs`, `scheduler/config.rs`, `scheduler/error.rs`

### DES011-02: Implement Scheduler::cancel() and tick() handling

**Scope:**
- Add `signal_cancellation(task_id)` to Executor trait
- Implement in LocalExecutor (calls token.cancel())
- Implement `Scheduler::cancel()` method with two-phase cancellation
- Update `tick()` to return early for `Cancelling` status

**Files:** `executor/mod.rs`, `executor/local.rs`, `scheduler/mod.rs`, `scheduler/execution.rs`

### DES011-03: Add cancellation tests

**Scope:**
- Unit tests for types, config, executor, scheduler
- Integration tests for cooperative and forceful cancellation
- Edge case coverage (already terminal, not found, during rollback)

---

## Files to Modify

| File | Changes |
|------|---------|
| `libs/orchestrator/src/state.rs` | Add `TaskStatus::Cancelled`, possibly `DagStatus::Cancelling` |
| `libs/orchestrator/src/events.rs` | Add `Event::DagCancelled` |
| `libs/orchestrator/src/scheduler/config.rs` | Add `cancellation_grace_period` |
| `libs/orchestrator/src/scheduler/mod.rs` | Add `cancel()` method |
| `libs/orchestrator/src/scheduler/execution.rs` | Handle Cancelling in tick() |
| `libs/orchestrator/src/executor/mod.rs` | Add `signal_cancellation()` to trait |
| `libs/orchestrator/src/executor/local.rs` | Implement `signal_cancellation()` |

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
