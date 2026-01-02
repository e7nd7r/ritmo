---
title: "DES-004: Task-Level Idempotency and Rollback"
date: 2025-12-09
status: approved
iteration: 2
author: Pergamini Team
tags: [design, pctl, orchestrator, idempotency, rollback, macros]
priority: high
epic: EPIC-002
related_adrs: [ADR-003]
related_designs: [DES-001]
changelog:
  - 2025-01-02 (v2): Added epic field, updated Implementation Checklist nomenclature
  - 2025-12-09 (v1): Initial design for task-level idempotency and rollback_task macro
---

# DES-004: Task-Level Idempotency and Rollback

## Overview

This document defines the task-level idempotency model and introduces the `#[rollback_task]` macro for explicit rollback task definition.

**Problem:** The current model uses `rollback_for` on rollback tasks to point to their forward tasks. This makes compile-time validation impossible - we can't verify that non-idempotent forward tasks have rollbacks because a single macro invocation can't see other tasks.

**Solution:** Introduce two key changes:
1. Forward tasks declare their rollback via `rollback = rollback_fn_name`
2. Rollback tasks use a dedicated `#[rollback_task]` macro (instead of `#[task]`)

This enables **compile-time validation**: if a task is not marked `idempotent = true` and doesn't specify `rollback`, the `#[task]` macro fails with a clear error.

**Reference:** [ADR-003: Orchestrator](../adr/003-orchestrator.md), [DES-001: DAG Definition Types](./001-dag-types.md)

---

## Design

### New Model

| Task Type | Macro | Attributes | Behavior |
|-----------|-------|------------|----------|
| **Forward task** (non-idempotent) | `#[task]` | `rollback = fn_name` (required) | Must specify rollback task |
| **Forward task** (idempotent) | `#[task]` | `idempotent = true` | No rollback needed |
| **Rollback task** | `#[rollback_task]` | - | Implicitly idempotent, only runs during rollback |

### Macro Syntax

#### Forward Tasks

```rust
// Non-idempotent task MUST specify rollback
#[task(dag = ProvisionDag, rollback = delete_database)]
pub async fn create_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    // Creates a resource that needs cleanup on failure
    Ok(json!({"db_id": "..."}))
}

// Idempotent task doesn't need rollback
#[task(dag = ProvisionDag, idempotent = true)]
pub async fn fetch_config(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    // Read-only operation, safe to re-run
    Ok(json!({"config": "..."}))
}

// Idempotent task with dependencies
#[task(dag = ProvisionDag, depends_on = [create_database], idempotent = true)]
pub async fn run_migrations(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    // Migrations are idempotent (re-running is safe)
    Ok(json!({}))
}
```

#### Rollback Tasks

```rust
// Rollback task - implicitly idempotent, only runs during rollback phase
#[rollback_task(dag = ProvisionDag)]
pub async fn delete_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    // Undo create_database - safe to call multiple times
    Ok(json!({}))
}

// Rollback task with custom retry
#[rollback_task(dag = ProvisionDag, retry = 5, retry_strategy = "patient")]
pub async fn delete_s3_bucket(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    // Undo create_s3_bucket
    Ok(json!({}))
}
```

### Compile-Time Validation

The `#[task]` macro validates at compile time:

```rust
// ERROR: non-idempotent task must have a `rollback` task specified
#[task(dag = ProvisionDag)]
pub async fn create_resource(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    // ...
}
// Compiler error: "non-idempotent task must have a `rollback` task specified.
//                  Either add `rollback = my_rollback_task` or mark the task as `idempotent = true`"
```

```rust
// ERROR: can't use both idempotent and rollback
#[task(dag = ProvisionDag, idempotent = true, rollback = delete_resource)]
pub async fn create_resource(...) -> TaskResult { ... }
// Compiler error: "task cannot be both idempotent and have a rollback task"
```

```rust
// ERROR: rollback_task doesn't allow idempotent attribute (implicit)
#[rollback_task(dag = ProvisionDag, idempotent = true)]
pub async fn delete_resource(...) -> TaskResult { ... }
// Compiler error: "rollback tasks are implicitly idempotent; remove the `idempotent` attribute"
```

### Runtime Behavior

#### Forward Execution

1. All tasks (forward and rollback) are added to the DAG
2. During forward execution, only tasks where `is_rollback_only = false` are considered
3. Rollback tasks (`is_rollback_only = true`) are skipped during forward execution

#### Rollback Execution

When a DAG fails and rollback is triggered:

1. Find all forward tasks that completed successfully
2. For each completed forward task with `rollback_task.is_some()`:
   - Queue the referenced rollback task
3. Execute rollback tasks in reverse dependency order

```
Forward execution:
  create_db (has rollback: delete_db) ─┬─▶ run_migrations (idempotent) ─┬─▶ finalize
  create_s3 (has rollback: delete_s3) ─┘                                 │
                                                                          ▼
                                                                      FAILURE

Rollback execution (reverse order):
  delete_s3 ─┬─▶ delete_db
             │
  (run_migrations has no rollback - skipped)
```

---

## Type Changes

### TaskRegistration

```rust
pub struct TaskRegistration {
    pub dag_type_id: TypeId,
    pub task_name: &'static str,
    pub depends_on: &'static [&'static str],

    // NEW: The rollback task for this forward task
    pub rollback_task: Option<&'static str>,

    // NEW: Whether this task is idempotent
    pub is_idempotent: bool,

    // NEW: Whether this is a rollback-only task
    pub is_rollback_only: bool,

    // Existing fields...
    pub deprecated_in: Option<&'static str>,
    pub retry_config: RetryConfigFactory,
    pub factory: TaskFactory,
    pub payload_factory: PayloadFactory,
    pub output_schema: OutputSchemaFactory,
}
```

### Task

```rust
pub struct Task {
    pub id: TaskId,
    pub name: String,
    pub payload: serde_json::Value,
    pub depends_on: Vec<TaskId>,
    pub retry_config: RetryConfig,

    // NEW: The rollback task for this forward task
    pub rollback_task: Option<String>,

    // Existing: Whether this task is idempotent
    pub is_idempotent: bool,

    // NEW: Whether this is a rollback-only task
    pub is_rollback_only: bool,

    pub output_schema: Option<OutputSchema>,
    executor: TaskExecutor,
}
```

### TaskState (Scheduler)

```rust
pub struct TaskState {
    pub id: Uuid,
    pub dag_execution_id: Uuid,
    pub task_id: TaskId,
    pub task_name: String,
    pub status: TaskStatus,

    // NEW: The rollback task for this forward task
    pub rollback_task: Option<String>,

    // NEW: Whether this task is idempotent
    pub is_idempotent: bool,

    // NEW: Whether this is a rollback-only task (replaces is_rollback)
    pub is_rollback_only: bool,

    pub payload: serde_json::Value,
    pub result: Option<serde_json::Value>,
    pub error: Option<String>,
    pub attempt: u32,
    pub max_attempts: u32,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
}
```

### TaskNode (Task Graph)

```rust
pub struct TaskNode {
    pub name: String,
    pub depends_on: Vec<String>,

    // NEW: The rollback task for this forward task
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rollback_task: Option<String>,

    // NEW: Whether this task is idempotent
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub is_idempotent: bool,

    // NEW: Whether this is a rollback-only task
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub is_rollback_only: bool,
}
```

---

## Validation Rules

### DAG Validation (Runtime)

The `Dag::validate()` method checks:

1. **No cycles** in dependency graph
2. **No empty DAG**
3. **Rollback task existence**: If a forward task specifies `rollback_task = "foo"`, task "foo" must exist in the DAG
4. **Rollback tasks must be rollback-only**: Task "foo" referenced by `rollback_task` must have `is_rollback_only = true`

```rust
pub fn validate(&self) -> Result<(), DagValidationError> {
    // Existing checks...

    // Check rollback task references
    for task in self.tasks.values() {
        if let Some(ref rollback_name) = task.rollback_task {
            let rollback = self.tasks.values()
                .find(|t| t.name == *rollback_name)
                .ok_or_else(|| DagValidationError::RollbackTaskNotFound {
                    forward_task: task.name.clone(),
                    rollback_task: rollback_name.clone(),
                })?;

            if !rollback.is_rollback_only {
                return Err(DagValidationError::RollbackTaskNotMarked {
                    task_name: rollback_name.clone(),
                });
            }
        }
    }

    Ok(())
}
```

### New Validation Errors

```rust
pub enum DagValidationError {
    EmptyDag,
    CyclicDependency,

    // NEW: Forward task references non-existent rollback
    RollbackTaskNotFound {
        forward_task: String,
        rollback_task: String,
    },

    // NEW: Referenced task is not marked as rollback-only
    RollbackTaskNotMarked {
        task_name: String,
    },
}
```

---

## Migration from Old Model

### Before (Old Model)

```rust
// Forward task - no indication of rollback
#[task(dag = ProvisionDag)]
pub async fn create_database(...) -> TaskResult { ... }

// Rollback task - points back to forward task
#[task(dag = ProvisionDag, rollback_for = create_database)]
pub async fn delete_database(...) -> TaskResult { ... }
```

### After (New Model)

```rust
// Forward task - explicitly declares its rollback
#[task(dag = ProvisionDag, rollback = delete_database)]
pub async fn create_database(...) -> TaskResult { ... }

// Rollback task - separate macro, implicitly idempotent
#[rollback_task(dag = ProvisionDag)]
pub async fn delete_database(...) -> TaskResult { ... }
```

### Migration Steps

1. For each `#[task(..., rollback_for = X)]`:
   - Change to `#[rollback_task(...)]`
   - Remove `rollback_for` attribute

2. For each forward task that had a `rollback_for` pointing to it:
   - Add `rollback = rollback_fn_name` to the `#[task]` attribute

3. For each forward task without rollback:
   - Either add `idempotent = true` if safe to re-run
   - Or create a rollback task and add `rollback = ...`

---

## Full Example

```rust
use pergamini_orchestrator::{dag, task, rollback_task, TaskResult, EventSender};
use serde_json::json;

#[dag(name = "provision", version = "2.0", retry = 2)]
pub struct ProvisionDag {
    pub tenant_id: Uuid,
    pub neon: NeonClient,
    pub s3: S3Client,
}

// ============================================================
// Forward Tasks
// ============================================================

#[task(dag = ProvisionDag, rollback = delete_database)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn create_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    events.message("progress", json!({"step": "creating"})).await?;
    let db = ctx.neon.create_database(&format!("tenant_{}", ctx.tenant_id)).await?;
    Ok(json!({"metadata": {"database_name": db.name}}))
}

#[task(dag = ProvisionDag, rollback = delete_s3_bucket)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "s3_bucket")]
pub async fn create_s3_bucket(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    let bucket = ctx.s3.create_bucket(&format!("pergamini-{}", ctx.tenant_id)).await?;
    Ok(json!({"metadata": {"bucket_name": bucket.name}}))
}

#[task(dag = ProvisionDag, depends_on = [create_database], idempotent = true)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn run_migrations(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    // Migrations are idempotent - safe to re-run
    events.message("info", json!({"message": "Running migrations..."})).await?;
    Ok(json!({}))
}

#[task(dag = ProvisionDag, depends_on = [create_database], idempotent = true)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn seed_roles(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    // Seeding roles is idempotent - safe to re-run
    Ok(json!({}))
}

#[task(
    dag = ProvisionDag,
    depends_on = [create_database, create_s3_bucket, run_migrations, seed_roles],
    idempotent = true
)]
#[payload(tenant_id = ctx.tenant_id)]
pub async fn finalize(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    // Finalization is idempotent
    Ok(json!({"status": "provisioned"}))
}

// ============================================================
// Rollback Tasks
// ============================================================

#[rollback_task(dag = ProvisionDag)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn delete_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    let db_name = format!("tenant_{}", ctx.tenant_id);
    ctx.neon.delete_database(&db_name).await?;
    Ok(json!({}))
}

#[rollback_task(dag = ProvisionDag)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "s3_bucket")]
pub async fn delete_s3_bucket(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    let bucket_name = format!("pergamini-{}", ctx.tenant_id);
    ctx.s3.delete_bucket(&bucket_name).await?;
    Ok(json!({}))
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

## References

- [ADR-003: Orchestrator](../adr/003-orchestrator.md)
- [DES-001: DAG Definition Types](./001-dag-types.md)
