---
title: "DES-010: Rollback Orchestration"
date: 2025-12-15
status: completed
iteration: 7
author: Pergamini Team
tags: [design, pctl, orchestrator, scheduler, rollback, failure-handling]
priority: high
epic: EPIC-002
feature: EPIC002-F2
related_adrs: [ADR-003]
related_designs: [DES-003, DES-004, DES-009]
changelog:
  - 2025-01-02 (v7): Added epic/feature fields, updated Implementation Checklist nomenclature
  - 2025-12-15 (v6): Iteration number update
  - 2025-12-15 (v5): Expanded Files to Modify with type definitions, macros, and cancellation sections
  - 2025-12-15 (v4): Added rollback requirements by task type - non-idempotent MUST have rollback, idempotent rollback_on_retry is configurable
  - 2025-12-15 (v3): Added DAG retryability constraint - requires idempotent OR rolled back tasks
  - 2025-12-15 (v2): Resolved all open questions (Q5-Q8), added Cancelled status, updated state machine
  - 2025-12-15 (v1): Initial design - rollback orchestration analysis
  - 2025-12-15 (v6): Marked complete - removed obsolete sequential rollback functions (replaced by parallel inverse DAG approach)
---

# DES-010: Rollback Orchestration

## Overview

This document analyzes the rollback orchestration feature and defines the implementation plan for integrating rollback execution into the Scheduler's tick loop.

**Problem Statement:** *(Resolved)* The orchestration module now fully supports rollback orchestration. When a task fails terminally:
- DAG transitions to `RollingBack` status
- Rollback tasks execute in parallel using inverse DAG construction
- After rollback completes, DAG either retries or fails based on retry budget

---

## Two-Level Rollback Model

The orchestrator implements rollback at two levels:

### Level 1: Task-Level Rollback (Per-Retry)

When a task fails but has retries remaining, execute its rollback task BEFORE retrying:

```
Task attempt N fails (has retries left)
        ↓
If task has rollback_for defined:
    Execute rollback task (undo side effects)
        ↓
Retry task (attempt N+1) with clean slate
```

**Why?** Non-idempotent tasks may have partial side effects. Without rollback:
- `create_database` creates DB "tenant-123"
- Task fails during post-creation setup
- Retry tries to create "tenant-123" again → conflict!

With rollback:
- `create_database` creates DB → fails
- `rollback_create_database` deletes DB
- Retry creates DB fresh → success

### Level 2: DAG-Level Rollback (After Exhaustion)

When a task exhausts ALL retries, rollback ALL completed forward tasks:

```
Task exhausts all retries → TaskStatus::Failed
        ↓
DAG enters RollingBack status
        ↓
Execute rollback for ALL completed forward tasks (reverse order)
        ↓
If DAG has retry attempts left:
    Reset all task states, retry entire DAG
Else:
    DAG is terminally Failed
```

**Why?** If one task fails permanently, other completed tasks may have created resources that need cleanup before the DAG can be retried or abandoned.

---

## Implementation Summary

### Rollback Functions in `orchestration/rollback.rs`

| Function | Description |
|----------|-------------|
| `handle_dag_failure(execution) -> FailureAction` | Determines retry vs fail based on attempt budget |
| `build_rollback_dag(dag, task_states) -> Dag` | Builds inverse DAG for parallel rollback execution |
| `is_dag_safely_retryable(dag, task_states) -> bool` | Checks if all tasks are idempotent or rolled back |
| `needs_rollback_before_retry(task) -> bool` | Determines if task-level rollback is needed |
| `find_rollback_task_for(dag, task_name) -> Option<TaskId>` | Finds rollback task for a forward task |

### DAG Status Enum

```rust
pub enum DagStatus {
    Pending,
    Running,
    Completed,
    Failed,
    RollingBack,  // Active during rollback phase
    RolledBack,   // Terminal: rollback completed, no retry
    Cancelled,    // Terminal: user-initiated cancellation
}
```

### Implemented Flow

```
Task exhausts retries
        ↓
check_execution_status() detects failure
        ↓
Has completed tasks with rollback? → DagStatus::RollingBack
        ↓
tick_rolling_back() builds inverse DAG
        ↓
find_ready_tasks() on inverse DAG (parallel execution)
        ↓
All rollbacks complete
        ↓
is_dag_safely_retryable()? + can_retry()?
        ├── Yes → reset_for_retry(), DagStatus::Running
        └── No  → DagStatus::Failed
```

---

## Design Decisions

### D1: Task-Level Rollback Trigger

**Question:** When should task-level rollback execute?

**Decision:** In `handle_task_failed`, when a task fails but has retries remaining AND has a rollback task:
1. Mark rollback task as ready to execute
2. After rollback completes, retry the original task

**Implementation:**
- New task status: `TaskStatus::RollingBackForRetry` (or use existing `RetryPending` + flag)
- Scheduler detects task needs rollback before retry
- Dispatches rollback task
- On rollback completion, dispatches retry of original task

### D2: DAG-Level Rollback Trigger

**Question:** When should DAG-level rollback execute?

**Decision:** When `check_execution_status()` detects a terminal task failure AND completed forward tasks exist:
- Return `DagStatus::RollingBack` instead of `Failed`
- Rollback all completed forward tasks in reverse order

**Rationale:**
- Centralizes the decision in one place
- `check_execution_status()` already computes DAG-level status
- Clean separation between task-level and DAG-level rollback

### D3: Rollback Task Dispatch Order

**Question:** How should rollback tasks be dispatched?

**Decision:** Build an **inverse DAG** at runtime and use `find_ready_tasks()` on it for parallel rollback.

**Inverse DAG Construction:**
```
Original:  A → B means "B depends on A"
Inverse:   rollback_A → rollback_B means "rollback_A depends on rollback_B completing first"
```

**Example:**
```
Original DAG:     A → B → D
                  A → C → D

Inverse DAG:      rollback_D (no deps - start here)
                  rollback_B depends on rollback_D
                  rollback_C depends on rollback_D
                  rollback_A depends on rollback_B AND rollback_C

Execution order:
  1. rollback_D (only D was fully completed)
  2. rollback_B, rollback_C (parallel!)
  3. rollback_A
```

**Rationale:**
- Maximizes parallelism during rollback
- Respects dependency order (can't rollback A until B and C are rolled back)
- Reuses existing `find_ready_tasks()` logic with inverted dependencies
- Mathematically correct: reverse topological order

**Implementation:**
```rust
fn build_rollback_dag(dag: &Dag, completed_tasks: &[TaskState]) -> Dag {
    // For each completed forward task that has a rollback:
    // - Add rollback task to rollback DAG
    // - Invert dependencies: if A→B in original, rollback_B→rollback_A in inverse
}
```

### D4: After DAG-Level Rollback Completes

**Question:** What happens after all DAG rollback tasks complete?

**Decision:** Check if DAG is safely retryable, then check `execution.can_retry()`:

**A DAG is safely retryable only if ALL forward tasks satisfy one of these conditions:**
1. The task is **idempotent** (`is_idempotent = true`) - safe to re-run anytime
2. The task has been **rolled back** (its rollback task completed) - effects cleaned up
3. The task **failed AND is idempotent** - never completed, safe to retry

```rust
fn is_dag_safely_retryable(dag: &Dag, task_states: &[TaskState]) -> bool {
    for state in task_states.iter().filter(|t| !t.is_rollback) {
        let task = dag.tasks.get(&state.task_id).unwrap();

        let is_safe = match state.status {
            // Completed non-idempotent tasks MUST have been rolled back
            TaskStatus::Completed => {
                task.is_idempotent || has_completed_rollback(dag, task_states, &task.name)
            }
            // Failed tasks are safe if idempotent (no side effects to worry about)
            TaskStatus::Failed => task.is_idempotent,
            // Pending/Skipped tasks never ran, always safe
            TaskStatus::Pending | TaskStatus::Skipped => true,
            // These shouldn't exist after rollback phase
            _ => false,
        };

        if !is_safe {
            return false;
        }
    }
    true
}

fn has_completed_rollback(dag: &Dag, task_states: &[TaskState], task_name: &str) -> bool {
    // Find rollback task for this forward task
    dag.tasks.values()
        .find(|t| t.rollback_for.as_deref() == Some(task_name))
        .map(|rollback_task| {
            task_states.iter()
                .find(|s| s.task_id == rollback_task.id)
                .map(|s| s.status == TaskStatus::Completed)
                .unwrap_or(false)
        })
        .unwrap_or(true)  // No rollback defined = considered safe (task is idempotent)
}
```

**Decision flow after rollback completes:**
1. Check `is_dag_safely_retryable()` - are all tasks in a retryable state?
2. If not retryable → `DagStatus::Failed` (cannot safely retry)
3. If retryable, check `execution.can_retry()` (has DAG-level attempts left?)
4. If can retry → Reset task states, transition to `Running`
5. If no retries left → `DagStatus::Failed`

### D5: Rollback Requirements by Task Type

**Constraint:** Non-idempotent tasks MUST have a rollback task defined.

| Task Type | Rollback Required? | Rollback on Task Retry | Rollback on DAG Rollback |
|-----------|-------------------|------------------------|--------------------------|
| Non-idempotent | **MUST have** | Always (before each retry) | Always |
| Idempotent | Optional | Configurable (`rollback_on_retry`) | Always (if defined) |

**Compile-time validation:** The `#[task]` macro should enforce:
```rust
// This should fail compilation:
#[task(dag = MyDag, idempotent = false)]  // Non-idempotent
async fn create_database(...) { }         // No rollback = ERROR

// This is valid:
#[task(dag = MyDag, idempotent = false, rollback = rollback_create_database)]
async fn create_database(...) { }

// Idempotent without rollback is valid:
#[task(dag = MyDag, idempotent = true)]
async fn fetch_config(...) { }

// Idempotent with optional rollback is also valid:
#[task(dag = MyDag, idempotent = true, rollback = cleanup_cache, rollback_on_retry = true)]
async fn populate_cache(...) { }
```

### D6: Task-Level Rollback Trigger

**Question:** When should task-level rollback execute before retry?

**Decision:** Depends on task configuration:

```rust
// In tick() when processing RetryPending tasks:
if task_state.status == TaskStatus::RetryPending && task.has_rollback() {
    let should_rollback = !task.is_idempotent  // Non-idempotent: always rollback
        || task.rollback_on_retry;              // Idempotent: check config

    if should_rollback {
        // Dispatch rollback first, then task
    } else {
        // Dispatch task directly (idempotent, no rollback_on_retry)
    }
}
```

**Rationale:**
- Non-idempotent tasks MUST rollback before retry (clean partial state)
- Idempotent tasks CAN rollback before retry if configured (optional cleanup)
- DAG-level rollback always runs all rollbacks regardless of idempotency

---

## Implementation Plan

### Phase 1: Task-Level Rollback (Per-Retry)

When dispatching a `RetryPending` task, check if it needs rollback first.

**Modify `tick()` task dispatch logic:**

```rust
// In find_ready_tasks processing
for task_id in ready_task_ids {
    let task = dag.tasks.get(&task_id).unwrap();
    let task_state = task_states.iter().find(|t| t.task_id == task_id).unwrap();

    // Check if this is a retry that needs rollback first
    if task_state.status == TaskStatus::RetryPending
       && task.has_rollback()
       && !task.is_idempotent
    {
        // Find the rollback task for this task
        if let Some(rollback_task_id) = find_rollback_task_for(dag, &task.name) {
            let rollback_state = task_states.iter().find(|t| t.task_id == rollback_task_id);

            match rollback_state.map(|s| &s.status) {
                Some(TaskStatus::Completed) => {
                    // Rollback done, now dispatch the retry
                    self.dispatch_task(task_id).await?;
                }
                Some(TaskStatus::Pending) => {
                    // Dispatch rollback first
                    self.dispatch_task(rollback_task_id).await?;
                }
                Some(TaskStatus::Running | TaskStatus::Scheduled) => {
                    // Rollback in progress, wait
                }
                _ => {
                    // Rollback failed? Handle error case
                }
            }
        }
    } else {
        // Normal dispatch (idempotent or no rollback)
        self.dispatch_task(task_id).await?;
    }
}
```

**New helper function:**

```rust
fn find_rollback_task_for(dag: &Dag, task_name: &str) -> Option<TaskId> {
    dag.tasks.iter()
        .find(|(_, t)| t.rollback_for.as_deref() == Some(task_name))
        .map(|(id, _)| *id)
}
```

### Phase 2: DAG-Level Rollback Status Transition

Modify `check_execution_status()` in `orchestration/resolution.rs`:

```rust
pub fn check_execution_status(dag: &Dag, task_states: &[TaskState]) -> Option<DagStatus> {
    let non_rollback_count = dag.tasks.values().filter(|t| !t.is_rollback).count();
    let completed_count = task_states.iter()
        .filter(|t| !t.is_rollback && t.status == TaskStatus::Completed)
        .count();
    let failed_count = task_states.iter()
        .filter(|t| !t.is_rollback && t.status == TaskStatus::Failed)
        .count();

    if completed_count == non_rollback_count {
        return Some(DagStatus::Completed);
    }

    if failed_count > 0 {
        // Check if we should rollback instead of failing immediately
        let has_completed_tasks = completed_count > 0;
        let has_rollback_tasks = dag.tasks.values().any(|t| t.is_rollback);

        if has_completed_tasks && has_rollback_tasks {
            return Some(DagStatus::RollingBack);
        }

        return Some(DagStatus::Failed);
    }

    None
}
```

### Phase 3: Inverse DAG Construction

Add function to build rollback DAG with inverted dependencies:

```rust
/// Build a rollback DAG from completed forward tasks.
///
/// The rollback DAG has inverted dependencies:
/// - If A → B in original, then rollback_B → rollback_A in rollback DAG
/// - Only includes rollback tasks for completed forward tasks
fn build_rollback_dag(
    original_dag: &Dag,
    task_states: &[TaskState],
) -> Dag {
    let mut rollback_dag = Dag::new(&format!("{}_rollback", original_dag.name));

    // Find completed forward tasks that have rollback tasks
    let completed_with_rollback: Vec<_> = task_states
        .iter()
        .filter(|t| !t.is_rollback && t.status == TaskStatus::Completed)
        .filter_map(|t| {
            let forward_task = original_dag.tasks.get(&t.task_id)?;
            let rollback_name = t.rollback_task.as_ref()?;
            let rollback_task = original_dag.tasks.values()
                .find(|rt| &rt.name == rollback_name)?;
            Some((forward_task, rollback_task))
        })
        .collect();

    // Add rollback tasks with inverted dependencies
    for (forward_task, rollback_task) in &completed_with_rollback {
        let mut rollback_with_deps = rollback_task.clone();

        // Invert dependencies: if forward A→B, then rollback_B→rollback_A
        // So rollback_A depends on all rollback tasks whose forward tasks depended on A
        rollback_with_deps.depends_on = original_dag
            .tasks
            .values()
            .filter(|other| other.depends_on.contains(&forward_task.id))
            .filter_map(|other| {
                // Find the rollback task for this dependent
                completed_with_rollback
                    .iter()
                    .find(|(ft, _)| ft.id == other.id)
                    .map(|(_, rt)| rt.id)
            })
            .collect();

        rollback_dag.tasks.insert(rollback_task.id, rollback_with_deps);
    }

    rollback_dag
}
```

### Phase 4: DAG-Level Rollback Execution

Add `tick_rolling_back()` method using the inverse DAG:

```rust
pub async fn tick(&self, execution_id: &ExecutionId) -> DagResult<bool> {
    let execution = self.load_execution(execution_id).await?;

    match execution.status {
        DagStatus::Running => self.tick_running(execution_id).await,
        DagStatus::RollingBack => self.tick_rolling_back(execution_id).await,
        _ => Ok(false), // Terminal or pending
    }
}

async fn tick_rolling_back(&self, execution_id: &ExecutionId) -> DagResult<bool> {
    let mut execution = self.load_execution(execution_id).await?;
    let original_dag = self.load_dag(&execution.dag_name)?;
    let mut task_states = self.load_task_states(execution_id).await?;

    // Build inverse DAG for rollback (could be cached on execution)
    let rollback_dag = build_rollback_dag(&original_dag, &task_states);

    // Check if all rollbacks are complete
    let rollback_states: Vec<_> = task_states.iter().filter(|t| t.is_rollback).collect();
    let all_complete = rollback_dag.tasks.keys().all(|id| {
        rollback_states.iter().any(|s| s.task_id == *id && s.status.is_terminal())
    });

    if all_complete {
        // First check: is DAG safely retryable?
        // All forward tasks must be: idempotent, rolled back, or (failed + idempotent)
        if !is_dag_safely_retryable(&original_dag, &task_states) {
            // Cannot safely retry - some non-idempotent task wasn't rolled back
            update_execution_status(&self.backend, &mut execution, DagStatus::Failed).await?;
            return Ok(true);
        }

        // Second check: does DAG have retry attempts left?
        let action = handle_dag_failure(&execution);
        match action {
            FailureAction::Retry => {
                reset_for_retry(&mut task_states);
                for task_state in &task_states {
                    update_task_state(&self.backend, task_state).await?;
                }
                execution.attempt += 1;
                update_execution_status(&self.backend, &mut execution, DagStatus::Running).await?;
            }
            FailureAction::Fail => {
                update_execution_status(&self.backend, &mut execution, DagStatus::Failed).await?;
            }
        }
        return Ok(true);
    }

    // Use standard find_ready_tasks on the inverted DAG!
    let ready_rollback_ids = find_ready_tasks(&rollback_dag, &task_states);

    for task_id in ready_rollback_ids {
        self.dispatch_task(&mut execution, &original_dag, &mut task_states, task_id).await?;
    }

    Ok(!ready_rollback_ids.is_empty())
}
```

**Key insight:** By building the inverse DAG, we can reuse `find_ready_tasks()` which already handles parallel dispatch!

### Phase 5: Export Orchestration Functions *(Completed)*

Updated `orchestration/mod.rs` to export rollback functions:

```rust
pub use rollback::{
    build_rollback_dag,
    find_rollback_task_for,
    handle_dag_failure,
    is_dag_safely_retryable,
    needs_rollback_before_retry,
    FailureAction,
};

pub use retry::{prepare_for_retry, reset_for_retry};
```

**Note:** Sequential rollback functions (`find_rollback_tasks`, `find_next_rollback_task`, `is_rollback_complete`) were removed in favor of parallel rollback via `build_rollback_dag()` + `find_ready_tasks()`.

### Phase 4: Update Handler

When `handle_task_failed` is called and task enters terminal `Failed` status, the next `tick()` will detect this and transition to `RollingBack` via `check_execution_status()`.

No changes needed to handlers - they already correctly mark tasks as `Failed`.

---

## Files to Modify

### Type Definitions & State

| File | Changes |
|------|---------|
| `dag.rs` or `task.rs` | Add `rollback_on_retry: bool` field to `Task` struct |
| `state.rs` | Add `DagStatus::Cancelled` variant |
| `state.rs` | Update `is_terminal()` to include `Cancelled` |

### Macros (Compile-Time Validation)

| File | Changes |
|------|---------|
| `pergamini-orchestrator-macros/src/task.rs` | Validate: non-idempotent tasks MUST have `rollback` attribute |
| `pergamini-orchestrator-macros/src/task.rs` | Add `rollback_on_retry` attribute parsing (default: `false` for idempotent) |

**Macro validation logic:**
```rust
// In #[task] macro expansion:
if !idempotent && rollback.is_none() {
    return compile_error!("Non-idempotent tasks must define a rollback task");
}
```

### Scheduler & Orchestration

| File | Changes |
|------|---------|
| `orchestration/resolution.rs` | Update `check_execution_status()` to return `RollingBack` |
| `orchestration/resolution.rs` | Update `find_ready_tasks()` to handle `RetryPending` + rollback dispatch |
| `orchestration/rollback.rs` | Add `build_rollback_dag()` for inverse DAG construction |
| `orchestration/rollback.rs` | Add `is_dag_safely_retryable()` check |
| `orchestration/mod.rs` | Export rollback module and functions (remove `#[allow(dead_code)]`) |
| `scheduler/execution.rs` | Refactor `tick()` to dispatch based on `DagStatus` |
| `scheduler/execution.rs` | Add `tick_rolling_back()` method |
| `orchestration/state_updates.rs` | Add `reset_for_retry()` that preserves rollback task states |

### Cancellation (Related: DES005-S04)

| File | Changes |
|------|---------|
| `scheduler/mod.rs` | Add `cancel()` method |
| `scheduler/handlers.rs` | Handle cancellation events |

---

## State Machine

### DAG-Level State Machine

```
                    ┌─────────────────────────────────────────┐
                    │                                         │
                    ▼                                         │
┌─────────┐    ┌─────────┐    ┌──────────────┐    ┌─────────┐│
│ Pending │───▶│ Running │───▶│ RollingBack  │───▶│ Failed  ││
└─────────┘    └─────────┘    └──────────────┘    └─────────┘│
                    │                 │                       │
                    │                 │ (can_retry)           │
                    │                 └───────────────────────┘
                    │
                    ├────────────────────────────────────────────┐
                    ▼                                            ▼
              ┌───────────┐                              ┌────────────┐
              │ Completed │                              │ Cancelled  │
              └───────────┘                              └────────────┘
                                                               ▲
                                                               │
                                              (user cancellation from RollingBack)
```

**DAG Transitions:**
- `Pending → Running`: DAG scheduled (first tick)
- `Running → Completed`: All forward tasks completed successfully
- `Running → RollingBack`: Task failed terminally, completed tasks need rollback
- `Running → Failed`: Task failed terminally, no completed tasks to rollback
- `Running → Cancelled`: User cancels running DAG
- `RollingBack → Running`: All rollbacks complete, DAG retry available
- `RollingBack → Failed`: All rollbacks complete, no DAG retries left
- `RollingBack → Cancelled`: User cancels during rollback phase

### Task-Level State Machine (with per-retry rollback)

```
┌─────────┐    ┌───────────┐    ┌─────────┐
│ Pending │───▶│ Scheduled │───▶│ Running │
└─────────┘    └───────────┘    └─────────┘
                                     │
                    ┌────────────────┴────────────────┐
                    │                                 │
                    ▼                                 ▼
             ┌───────────┐                     ┌──────────────┐
             │ Completed │                     │ RetryPending │
             └───────────┘                     └──────────────┘
                                                     │
                          ┌──────────────────────────┤
                          │                          │
                          ▼                          ▼
                  (has rollback?)              (idempotent?)
                          │                          │
              ┌───────────┴───────────┐              │
              │                       │              │
              ▼                       ▼              │
     ┌────────────────┐        ┌───────────┐        │
     │ Execute        │        │ Dispatch  │◀───────┘
     │ Rollback Task  │───────▶│ Retry     │
     └────────────────┘        └───────────┘
              │
              ▼
     ┌────────────────┐
     │ Rollback Task  │
     │ Completes      │
     └────────────────┘

     (If all retries exhausted)
              │
              ▼
        ┌──────────┐
        │  Failed  │ (terminal)
        └──────────┘
```

**Task Transitions:**
- `Pending → Scheduled`: Dispatched to executor
- `Scheduled → Running`: Worker confirmed execution started
- `Running → Completed`: Task succeeded
- `Running → RetryPending`: Task failed, has retries left
- `RetryPending → Scheduled`: Retry dispatched (after rollback if needed)
- `Running → Failed`: Task failed, no retries left (terminal)

---

## Testing Strategy

### Unit Tests - Task-Level Rollback

1. `test_task_retry_with_rollback_dispatches_rollback_first` - RetryPending + has rollback → rollback dispatched
2. `test_task_retry_idempotent_skips_rollback` - RetryPending + idempotent → direct retry
3. `test_task_retry_waits_for_rollback_completion` - Rollback running → don't dispatch retry yet
4. `test_task_retry_after_rollback_completes` - Rollback done → dispatch retry

### Unit Tests - DAG-Level Rollback

1. `test_check_execution_status_returns_rolling_back` - Task failed + completed tasks + has rollback → RollingBack
2. `test_check_execution_status_returns_failed_no_completed` - Task failed + no completed tasks → Failed
3. `test_check_execution_status_returns_failed_no_rollback` - Task failed + no rollback tasks → Failed
4. `test_tick_rolling_back_dispatches_rollback_task` - RollingBack status → dispatches rollback
5. `test_tick_rolling_back_completes_to_retry` - All rollbacks done + can_retry → Running
6. `test_tick_rolling_back_completes_to_failed` - All rollbacks done + no retries → Failed

### Unit Tests - Inverse DAG

1. `test_build_rollback_dag_inverts_dependencies` - A→B becomes rollback_B→rollback_A
2. `test_build_rollback_dag_only_completed_tasks` - Only includes rollbacks for completed tasks
3. `test_build_rollback_dag_diamond` - Diamond DAG produces correct inverse
4. `test_find_ready_tasks_on_rollback_dag` - Parallel rollback dispatch works

### Integration Tests

1. `test_task_level_rollback_before_retry` - Task fails → rollback runs → task retries → succeeds
2. `test_dag_level_rollback_after_exhaustion` - Task exhausts retries → all completed tasks rolled back
3. `test_full_flow_with_both_levels` - Task retries with rollback, then fails → DAG rollback → DAG retry
4. `test_parallel_rollback_execution` - B and C rollback in parallel after D rollback completes
5. `test_rollback_task_failure` - What happens if rollback task itself fails?
6. `test_multiple_tasks_need_rollback` - Several completed tasks all get rolled back

---

## Resolved Questions

### Q1: What if a rollback task fails?

**Decision:** Rollback tasks follow normal retry behavior, then DAG fails if exhausted.

1. Rollback task fails → retry using its `retry_config.max_attempts`
2. If rollback exhausts all retries → **entire DAG fails immediately**
3. No skipping failed rollbacks - if cleanup fails, we can't safely proceed

**Rationale:**
- Can't retry DAG if cleanup failed (state is inconsistent)
- Rollback tasks should be designed to be robust (idempotent deletes, etc.)
- Better to fail loudly than leave partial state

### Q2: Should rollback tasks have their own retry config?

**Decision:** Yes, rollback tasks use their own `retry_config` defined in the task.

**Best Practice:** Rollback tasks should typically have:
- Higher `max_attempts` than forward tasks (cleanup is critical)
- Shorter delays (cleanup should be fast)
- Example: `RetryConfig { max_attempts: 5, delay: Duration::from_secs(1) }`

### Q3: Parallel rollback execution?

**Decision:** ✅ Implemented via inverse DAG (see D3 and Phase 3).

Independent rollback tasks execute in parallel, respecting inverse dependencies.

### Q4: Timeout for rollback phase?

**Decision:** No automatic timeout. User cancellation handles stuck DAGs.

- If DAG is stuck in `Running` or `RollingBack`, user can cancel it
- Cancellation support is a separate task: **DES005-S04** (Scheduler cancellation support)
- Cancellation should work in both phases:
  - `Running` → Cancel running tasks → transition to `Cancelled`
  - `RollingBack` → Cancel rollback tasks → transition to `Cancelled`

**Rationale:**
- Automatic timeouts are hard to configure correctly
- User has context about whether to wait or cancel
- Cancellation is explicit and logged

## Resolved Questions (continued)

### Q5: Partial rollback on DAG retry?

**Question:** If DAG-level retry starts, should completed rollbacks be re-run?

**Decision:** No. Rollback tasks are NOT re-run on DAG retry.

**Rationale:**
- Rollbacks are cleanup operations, not part of the forward workflow
- Once cleanup is done, the state is clean for retry
- The `reset_for_retry()` function should:
  - Reset all **forward** tasks to `Pending`
  - Leave **rollback** tasks in `Completed` (they did their job)
  - Clear `result`, `error`, `current_attempt` on forward tasks only

**Implementation:**
```rust
fn reset_for_retry(task_states: &mut [TaskState]) {
    for task in task_states.iter_mut() {
        if !task.is_rollback {  // Only reset forward tasks
            task.status = TaskStatus::Pending;
            task.result = None;
            task.error = None;
            task.current_attempt = 0;
            task.current_attempt_id = None;
            task.started_at = None;
            task.completed_at = None;
        }
        // Rollback tasks keep their Completed status
    }
}
```

### Q6: Cancelled status vs Failed?

**Question:** Should `Cancelled` be a separate terminal status?

**Decision:** Yes. Add `DagStatus::Cancelled` as a distinct terminal state.

**Rationale:**
- Semantically different: user-initiated (Cancelled) vs system failure (Failed)
- Better observability: can distinguish "needs investigation" from "intentionally stopped"
- Cleaner state machine: Cancelled is a valid end state, not a failure
- Already have `AttemptStatus::Cancelled` for task attempts

**Implementation:**
```rust
pub enum DagStatus {
    Pending,
    Running,
    Completed,
    Failed,
    RollingBack,
    RolledBack,
    Cancelled,  // NEW: User-initiated cancellation
}
```

**Transitions to Cancelled:**
- `Running → Cancelled`: User cancels running DAG
- `RollingBack → Cancelled`: User cancels during rollback phase

### Q7: Task-level rollback failure handling?

**Question:** What happens if per-retry rollback fails?

**Decision:** If rollback exhausts its retries, the original task fails (no more retries).

**Flow:**
```
Task A fails (has retries) → RetryPending
        ↓
Rollback for A dispatched
        ↓
Rollback fails → retry rollback (uses rollback's retry_config)
        ↓
Rollback exhausts retries
        ↓
Original task A → Failed (cannot safely retry without cleanup)
        ↓
Triggers DAG-level rollback (if other completed tasks exist)
```

**Rationale:**
- Can't safely retry without cleaning up partial state
- Rollback failure means state is inconsistent
- Better to fail early than retry with corrupt state
- This naturally triggers DAG-level rollback to clean up other completed tasks

**Implementation in Phase 1:**
```rust
match rollback_state.map(|s| &s.status) {
    Some(TaskStatus::Completed) => {
        // Rollback done, reset it for potential future use, then dispatch retry
        reset_rollback_task(rollback_task_id);  // Reset to Pending for next failure
        self.dispatch_task(task_id).await?;
    }
    Some(TaskStatus::Pending) | None => {
        // Dispatch rollback first
        self.dispatch_task(rollback_task_id).await?;
    }
    Some(TaskStatus::Running | TaskStatus::Scheduled | TaskStatus::RetryPending) => {
        // Rollback in progress, wait
    }
    Some(TaskStatus::Failed) => {
        // Rollback exhausted retries - original task cannot retry
        mark_task_failed(&mut task_state, "rollback failed, cannot retry".into());
        update_task_state(&self.backend, &task_state).await?;
        // This will trigger DAG-level rollback on next status check
    }
    Some(TaskStatus::Skipped) => {
        // Shouldn't happen for rollback tasks
        // Dispatch retry directly (assume rollback not needed)
        self.dispatch_task(task_id).await?;
    }
}
```

### Q8: How does find_ready_tasks handle RetryPending?

**Question:** Does `find_ready_tasks` include `RetryPending` tasks?

**Decision:** Yes. `RetryPending` tasks are "ready" for dispatch (after optional rollback).

**Current implementation check:** The `find_ready_tasks` function checks if task status is NOT terminal. `RetryPending` is not terminal, so it should be included.

However, we need to ensure the logic explicitly handles this:

```rust
fn is_task_ready(task: &Task, state: &TaskState, all_states: &[TaskState]) -> bool {
    // Skip rollback tasks during normal execution
    if state.is_rollback {
        return false;
    }

    // Task is ready if:
    // 1. Status is Pending OR RetryPending (waiting for dispatch)
    // 2. All dependencies are satisfied (Completed)
    match state.status {
        TaskStatus::Pending | TaskStatus::RetryPending => {
            // Check dependencies
            task.depends_on.iter().all(|dep_id| {
                all_states.iter()
                    .find(|s| s.task_id == *dep_id)
                    .map(|s| s.status == TaskStatus::Completed)
                    .unwrap_or(false)
            })
        }
        _ => false,  // Already running, completed, or failed
    }
}
```

---

## Implementation Checklist

**Epic:** [EPIC-002] Scheduler
**Feature:** [EPIC002-F2] Rollback Orchestration

| Task | Description | Status |
|------|-------------|--------|
| EPIC002-F2-01 | Type & State Changes | ✅ Done |
| EPIC002-F2-02 | Macro Compile-Time Validation | ✅ Done |
| EPIC002-F2-03 | Phase 1 - Task-Level Rollback | ✅ Done |
| EPIC002-F2-04 | Phase 2 - DAG-Level Rollback Status | ✅ Done |
| EPIC002-F2-05 | Phase 3 - Inverse DAG Construction | ✅ Done |
| EPIC002-F2-06 | Phase 4 - DAG-Level Rollback Execution | ✅ Done |
| EPIC002-F2-07 | Phase 5 - Export Orchestration Functions | ✅ Done |

---

## Related Work

- **DES003-16 Trello card**: Original task for integrating orchestration functions
- **DES-004**: Task idempotency and rollback definition
- **DES-009**: Transactional state updates (ensures rollback state is persisted)

---

## Appendix: Rollback Implementation

### orchestration/rollback.rs (Final API)

```rust
/// Determines what to do when DAG execution fails
pub fn handle_dag_failure(execution: &DagExecution) -> FailureAction {
    if execution.can_retry() { FailureAction::Retry } else { FailureAction::Fail }
}

/// Builds inverse DAG from completed forward tasks for parallel rollback
pub fn build_rollback_dag(dag: &Dag, task_states: &[TaskState]) -> Dag {
    // Inverts dependencies: if A→B in original, rollback_B→rollback_A in inverse
    // Only includes rollback tasks for completed forward tasks
}

/// Checks if DAG can be safely retried after rollback
pub fn is_dag_safely_retryable(dag: &Dag, task_states: &[TaskState]) -> bool {
    // All forward tasks must be: idempotent, rolled back, or (failed + idempotent)
}

/// Determines if a task needs rollback before retry
pub fn needs_rollback_before_retry(task: &Task) -> bool {
    // Non-idempotent tasks always need rollback
    // Idempotent tasks only if rollback_on_retry = true
}

/// Finds the rollback task for a given forward task
pub fn find_rollback_task_for(dag: &Dag, task_name: &str) -> Option<TaskId>
```

### orchestration/retry.rs

```rust
/// Reset task states for retry (preserves rollback task states)
pub fn reset_for_retry(task_states: &mut [TaskState])

/// Prepare execution for retry (increment attempt counter)
pub fn prepare_for_retry(execution: &mut DagExecution) -> bool
```
