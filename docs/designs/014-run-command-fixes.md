---
title: "EPIC005-F2-02: Run Command Fixes"
date: 2026-01-10
status: in-progress
card: "[EPIC005-F2-02] Implement `run` command with progress display"
---

# Run Command Fixes

This document captures the issues discovered while implementing the `playground run` command and the fixes required.

## Problem Statement

Running `cargo run -p orchestrator-playground -- run simple_pipeline` fails with:

```
✗ Scheduler error: execution stuck: 019ba863-8a97-75c0-bdcf-37a54b2ceaad
```

Investigation revealed **three interconnected issues** that must be fixed for the run command to work properly.

---

## Issue 1: Empty Registry Passed to Worker

### Symptom
Tasks are dispatched but never complete. The Worker can't find the DAG.

### Root Cause
In `apps/orchestrator-playground/src/runner.rs`, the `create_executor()` function creates an **empty** `DagRegistry`:

```rust
// Line 239 - THE BUG
let registry = Arc::new(DagRegistry::new());  // Empty registry!
```

But DAGs are registered in the **global registry** via the `#[dag]` macro and `inventory`.

The Worker receives this empty registry and fails to find the DAG:
```rust
// In worker/execution.rs:373-377
let dag_def = self.registry
    .get_latest(dag_name)
    .ok_or_else(|| WorkerError::DagNotFound { ... })?;  // Returns None!
```

### Code Path
1. `main.rs:51` → `handlers::run::execute()`
2. `run.rs:64` → `Runner::from(config).await`
3. `runner.rs:338` → `InMemoryRunner::new(config).await`
4. `runner.rs:256` → `create_executor(&config).await`
5. `runner.rs:239` → `Arc::new(DagRegistry::new())` ← **Empty registry created here**
6. `runner.rs:243` → `LocalExecutor::new(..., registry)` ← **Passed to executor**
7. `local.rs:226` → Worker spawned with `self.registry.clone()` ← **Empty registry**
8. `execution.rs:373` → `self.registry.get_latest(dag_name)` ← **Returns None!**

### Fix
Change `get_global_registry()` to return `Arc<DagRegistry>` and use it in `create_executor()`:

**File: `libs/orchestrator/src/registry/mod.rs`**
```rust
// Change from:
pub fn get_global_registry() -> &'static DagRegistry {
    static REGISTRY: OnceLock<DagRegistry> = OnceLock::new();
    REGISTRY.get_or_init(|| { ... })
}

// Change to:
pub fn get_global_registry() -> Arc<DagRegistry> {
    static REGISTRY: OnceLock<Arc<DagRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        let registry = DagRegistry::new();
        for registration in inventory::iter::<DagRegistration> {
            let definition = (registration.definition_fn)();
            registry.register(definition);
        }
        Arc::new(registry)
    }).clone()
}
```

**File: `apps/orchestrator-playground/src/runner.rs`**
```rust
// Change line 239 from:
let registry = Arc::new(DagRegistry::new());

// To:
let registry = get_global_registry();
```

### Files to Modify
- `libs/orchestrator/src/registry/mod.rs` - Change return type
- `apps/orchestrator-playground/src/runner.rs` - Use global registry
- `apps/orchestrator-playground/src/cli/handlers/list.rs` - Update caller
- `libs/orchestrator/src/scheduler/execution.rs` - Update callers (lines 181, 353)
- `libs/orchestrator/src/scheduler/triggers.rs` - Update caller (line 59)
- `libs/orchestrator/src/lib.rs` - Update re-export if needed

---

## Issue 2: Stuck Detection Too Aggressive

### Symptom
Even if Issue 1 is fixed, long-running tasks would incorrectly trigger "execution stuck" error.

### Root Cause
In `libs/orchestrator/src/scheduler/execution.rs`, the `run_to_completion()` loop immediately returns `ExecutionStuck` if no work is done in a single tick:

```rust
// Lines 604-614
if !work_done {
    if let Some(execution) = self.get_execution(execution_id).await? {
        if !execution.status.is_terminal() {
            return Err(SchedulerError::ExecutionStuck(*execution_id));  // Too aggressive!
        }
    }
}
```

This doesn't account for **in-flight tasks** (tasks in `Scheduled` or `Running` status).

### Scenario
```
Tick 1: Dispatch task_a (takes 500ms) → work_done=true
Tick 2: task_a still running, no ready tasks → work_done=false
        Status = Running (not terminal)
        → STUCK ERROR (but task_a is legitimately running!)
```

### Fix
Check for in-flight tasks before declaring stuck:

```rust
// In run_to_completion(), after checking work_done:
if !work_done {
    // Check if there are tasks in-flight
    let task_states = load_task_states(&self.backend, *execution_id, &dag).await?;
    let has_in_flight = task_states.iter().any(|t|
        t.status == TaskStatus::Scheduled || t.status == TaskStatus::Running
    );

    if has_in_flight {
        // Not stuck - tasks are running, wait for events
        // Optionally add a small yield: tokio::task::yield_now().await;
        continue;
    }

    // No in-flight tasks and no work done = actually stuck
    if !execution.status.is_terminal() {
        return Err(SchedulerError::ExecutionStuck(*execution_id));
    }
}
```

### Additional Improvement
Also process events when no ready tasks (currently skipped):

```rust
// Lines 200-207 in tick_running()
if ready_task_ids.is_empty() {
    self.process_events().await?;  // ADD THIS LINE
    if let Some(new_status) = check_execution_status(&dag, &task_states) {
        // ...
    }
    return Ok(false);
}
```

### Files to Modify
- `libs/orchestrator/src/scheduler/execution.rs` - Fix stuck detection logic

---

## Issue 3: Task/DAG Timeout Not Implemented

### Symptom
Tasks can run forever with no timeout enforcement.

### Root Cause
- `ExecutorConfig.default_timeout` exists (5 minutes) but is never enforced
- `ExecutionContext.timeout` field exists but is always passed as `None`
- `TaskOutcome::TimedOut` variant exists but is never produced
- No `TaskStatus::TimedOut` or `DagStatus::TimedOut` variants exist

### Fix

#### Step 1: Add Status Variants

**File: `libs/orchestrator/src/state.rs`**

```rust
// Add to TaskStatus enum (after Cancelled):
/// Task timed out during execution.
TimedOut,

// Update TaskStatus::as_str():
TaskStatus::TimedOut => "timed_out",

// Update TaskStatus::is_terminal():
TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Skipped
    | TaskStatus::Cancelled | TaskStatus::TimedOut  // Add TimedOut
```

```rust
// Add to DagStatus enum (after Cancelled):
/// Execution timed out (one or more tasks timed out, but none failed).
TimedOut,

// Update DagStatus::as_str():
DagStatus::TimedOut => "timed_out",

// Update DagStatus::is_terminal():
DagStatus::Completed | DagStatus::Failed | DagStatus::RolledBack
    | DagStatus::Cancelled | DagStatus::TimedOut  // Add TimedOut
```

#### Step 2: Enforce Timeout in Worker

**File: `libs/orchestrator/src/worker/execution.rs`**

In the task execution code, wrap with timeout:

```rust
use tokio::time::timeout;

// When executing the task factory:
let task_timeout = /* get from config, default 5 minutes */;

match timeout(task_timeout, task.factory(ctx, dag_context)).await {
    Ok(Ok(result)) => {
        // Task completed successfully
        TaskOutcome::Completed(result)
    }
    Ok(Err(task_error)) => {
        // Task failed
        TaskOutcome::Failed { error: task_error.to_string(), final_attempt }
    }
    Err(_elapsed) => {
        // Timeout!
        TaskOutcome::TimedOut { duration_ms: task_timeout.as_millis() as u64 }
    }
}
```

#### Step 3: Handle Timeout Events

**File: `libs/orchestrator/src/scheduler/handlers.rs`**

When receiving `TaskTimedOut` event (or handling `TaskOutcome::TimedOut`):

```rust
// Mark task as TimedOut
task_state.status = TaskStatus::TimedOut;
update_task_state(&self.backend, task_state).await?;
```

#### Step 4: Update DAG Status Determination

**File: `libs/orchestrator/src/scheduler/execution.rs`**

In `check_execution_status()` or equivalent:

```rust
fn determine_final_dag_status(task_states: &[TaskState]) -> DagStatus {
    let has_failed = task_states.iter().any(|t| t.status == TaskStatus::Failed);
    let has_timed_out = task_states.iter().any(|t| t.status == TaskStatus::TimedOut);
    let all_terminal = task_states.iter().all(|t| t.status.is_terminal());

    if !all_terminal {
        return DagStatus::Running;  // Still in progress
    }

    // Priority: Failed > TimedOut > Completed
    if has_failed {
        DagStatus::Failed
    } else if has_timed_out {
        DagStatus::TimedOut
    } else {
        DagStatus::Completed
    }
}
```

### Files to Modify
- `libs/orchestrator/src/state.rs` - Add TimedOut variants
- `libs/orchestrator/src/worker/execution.rs` - Enforce timeout
- `libs/orchestrator/src/scheduler/handlers.rs` - Handle timeout events
- `libs/orchestrator/src/scheduler/execution.rs` - Update status logic
- `libs/orchestrator/src/events.rs` - Add TaskTimedOut event if needed

---

## Implementation Order

### Phase 1: Registry Fix (Unblocks basic execution)
1. [ ] Modify `get_global_registry()` to return `Arc<DagRegistry>`
2. [ ] Update `create_executor()` to use global registry
3. [ ] Update all callers of `get_global_registry()`
4. [ ] Test: `playground run simple_pipeline` should start executing

### Phase 2: Stuck Detection Fix (Handles long-running tasks)
5. [ ] Add in-flight task check before declaring stuck
6. [ ] Process events even when no ready tasks
7. [ ] Test: Tasks that take time should complete without stuck error

### Phase 3: Timeout Support (Prevents infinite hangs)
8. [ ] Add `TaskStatus::TimedOut` variant
9. [ ] Add `DagStatus::TimedOut` variant
10. [ ] Implement timeout enforcement in Worker
11. [ ] Update DAG status determination logic
12. [ ] Test: Long-running task should timeout and DAG should show TimedOut

### Phase 4: Validation
13. [ ] Run `playground run simple_pipeline` successfully
14. [ ] Test with payload: `playground run simple_pipeline --payload '{}'`
15. [ ] Test timeout behavior with artificially slow task
16. [ ] Run CI checks: `cargo fmt`, `cargo clippy`, `cargo test`

---

## Test Commands

```bash
# Build and test
cargo build -p orchestrator-playground
cargo test -p pergamini-orchestrator

# Manual testing
cargo run -p orchestrator-playground -- list
cargo run -p orchestrator-playground -- run simple_pipeline

# CI verification
cargo fmt --all -- --check
SQLX_OFFLINE=true cargo clippy --all-targets --all-features -- -D warnings
SQLX_OFFLINE=true cargo test --all
```

---

## Related Files Quick Reference

```
libs/orchestrator/src/
├── registry/mod.rs          # get_global_registry() - Issue 1
├── state.rs                 # TaskStatus, DagStatus - Issue 3
├── scheduler/
│   ├── execution.rs         # tick(), run_to_completion() - Issues 1, 2
│   ├── handlers.rs          # process_events() - Issue 3
│   └── triggers.rs          # Uses get_global_registry()
├── worker/
│   └── execution.rs         # run_once(), task execution - Issues 1, 3
├── executor/
│   ├── mod.rs               # ExecutorConfig, TaskOutcome
│   └── local.rs             # LocalExecutor - Issue 1
└── events.rs                # Event types

apps/orchestrator-playground/src/
├── main.rs                  # CLI entry point
├── runner.rs                # create_executor() - Issue 1
├── cli/handlers/
│   ├── run.rs               # run command handler
│   └── list.rs              # Uses get_global_registry()
└── dags/
    └── simple_pipeline.rs   # Test DAG
```

---

## Explainer References

Three nvim explainer walkthroughs were created during investigation:
- `run-command-registry-bug` - Full code path of Issue 1
- `work-done-detection` - How work_done is determined
- `tick-loop-control` - What drives the tick loop
- `long-running-task-issue` - Issue 2 explanation
- `timeout-mechanism` - Issue 3 explanation

To replay: `:lua require('explainer').play('run-command-registry-bug')`
