---
title: "DES-001: DAG Definition Types"
date: 2025-12-07
status: implemented
iteration: 3
author: Pergamini Team
tags: [design, pctl, orchestrator, dag, types, macros]
priority: high
epic: EPIC-001
feature: EPIC001-F0
related_adrs: [ADR-003]
changelog:
  - 2025-01-02 (v3): Added epic/feature fields, updated Implementation Checklist nomenclature
  - 2025-12-08 (v2.1): Marked as IMPLEMENTED - all 8 tasks completed (PRs #38-#45)
  - 2025-12-08 (v2): Added comprehensive Test Cases section; updated implementation status
  - 2025-12-07 (v1): Initial design focusing on macro-based DAG definition
---

# DES-001: DAG Definition Types

## Overview

This document defines the macro-based approach for defining DAGs in the orchestrator crate.

**Scope:** Macro scaffold and type definitions only. Executor engine is out of scope.

**Reference:** [ADR-003: Orchestrator](../adr/003-orchestrator.md)

---

## Macro Scaffold

### `#[dag]` - Define a DAG struct

```rust
use pergamini_orchestrator::dag;

#[dag(
    name = "provision",
    version = "1.0",            // required - semver for recovery compatibility
    retry = 2,                  // optional, default = 1
    idempotent = false,         // optional, default = false
)]
pub struct ProvisionDag {
    // Context fields - available to all tasks
    pub tenant_id: Uuid,
    pub operation_id: Uuid,
    pub neon: NeonClient,
    pub s3: S3Client,
}
```

**Generates:**
```rust
impl ProvisionDag {
    pub const DAG_NAME: &'static str = "provision";
    pub const DAG_VERSION: &'static str = "1.0";
    pub const MAX_RETRY: u32 = 2;
    pub const IS_IDEMPOTENT: bool = false;

    pub fn into_dag(self) -> Dag { ... }
}
```

---

### `#[task]` - Define a task

```rust
#[task(
    dag = ProvisionDag,
    name = "create_database",      // optional, defaults to fn name
    retry = 5,                      // optional, overrides default
    retry_strategy = "patient",    // optional: "none", "quick", "patient", "default"
)]
pub async fn create_database(
    ctx: &ProvisionDag,
    events: EventSender,
) -> TaskResult {
    events.message("progress", json!({ "step": "creating" })).await?;
    let db = ctx.neon.create_database(&format!("tenant_{}", ctx.tenant_id)).await?;
    Ok(json!({
        "metadata": { "database_name": db.name }
    }))
}

// Rollback task - linked to forward task via `rollback_for`
#[task(dag = ProvisionDag, rollback_for = create_database)]
pub async fn delete_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    ctx.neon.delete_database(&format!("tenant_{}", ctx.tenant_id)).await?;
    Ok(json!({}))
}

#[task(dag = ProvisionDag)]
pub async fn create_s3_bucket(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    let bucket = ctx.s3.create_bucket(&format!("pergamini-{}", ctx.tenant_id)).await?;
    Ok(json!({
        "metadata": { "bucket_name": bucket.name }
    }))
}

#[task(dag = ProvisionDag, rollback_for = create_s3_bucket)]
pub async fn delete_s3_bucket(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    ctx.s3.delete_bucket(&format!("pergamini-{}", ctx.tenant_id)).await?;
    Ok(json!({}))
}

#[task(dag = ProvisionDag, depends_on = [create_database])]
pub async fn run_migrations(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    Ok(json!({}))
}
// No rollback for run_migrations - migrations are idempotent

#[task(dag = ProvisionDag, depends_on = [create_database, create_s3_bucket, run_migrations])]
pub async fn finalize(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    Ok(json!({}))
}
```

**Rollback behavior:**
- `rollback_for = <task>` links a rollback task to its forward task
- Scheduler builds rollback graph by reversing dependencies of completed tasks
- Only tasks that completed successfully are rolled back
- Rollback tasks run in reverse dependency order

**Rollback graph construction:**

Forward DAG:
```
create_database ──────┬──▶ run_migrations ──┐
                      │                     ├──▶ finalize
create_s3_bucket ─────┴────────────────────┘
```

If `finalize` fails after `create_database`, `create_s3_bucket`, and `run_migrations` completed:

Rollback DAG (auto-generated, reversed):
```
delete_database ◀──── (no rollback for run_migrations)
                              │
delete_s3_bucket ◀────────────┘
```

The scheduler:
1. Collects completed forward tasks
2. Finds their `rollback_for` tasks
3. Reverses the dependency graph
4. Executes rollback tasks

---

### `#[payload]` - Define task payload

```rust
#[task(dag = ProvisionDag)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn create_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    ...
}

// Or inline:
#[task(
    dag = ProvisionDag,
    payload = { tenant_id: ctx.tenant_id, resource_type: "neon_database" }
)]
pub async fn create_database(...) -> TaskResult { ... }
```

---

## Type Aliases

```rust
/// Result type for task functions
pub type TaskResult = Result<serde_json::Value, TaskError>;
```

---

## Payload Lifecycle

The `#[payload]` attribute defines the **initial payload** sent with `TaskStarted`. The task's return value provides **result metadata** that gets merged on completion.

```rust
#[task(dag = ProvisionDag)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn create_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    let db = ctx.neon.create_database(&db_name).await?;

    // Return value is merged with initial payload on TaskCompleted
    Ok(json!({
        "metadata": {
            "database_name": db.name,
            "connection_string": db.connection_string,
        }
    }))
}
```

**Event payloads:**

| Event | Payload |
|-------|---------|
| `TaskStarted` | `{ tenant_id, resource_type: "neon_database" }` |
| `TaskCompleted` | `{ tenant_id, resource_type: "neon_database", metadata: { database_name, connection_string } }` |

The orchestrator merges initial payload with return value. Control plane receives both context (what this task relates to) and result (what it produced).

---

## Full Example

```rust
// src/dags/provision.rs

use pergamini_orchestrator::{dag, task, payload, TaskResult, EventSender, TaskError};
use serde_json::json;

#[dag(name = "provision", version = "1.0", retry = 2)]
pub struct ProvisionDag {
    pub tenant_id: Uuid,
    pub operation_id: Uuid,
    pub neon: NeonClient,
    pub s3: S3Client,
}

impl ProvisionDag {
    pub fn new(tenant_id: Uuid, operation_id: Uuid, neon: NeonClient, s3: S3Client) -> Self {
        Self { tenant_id, operation_id, neon, s3 }
    }

    pub fn dag_payload(&self) -> serde_json::Value {
        json!({
            "tenant_id": self.tenant_id,
            "operation_id": self.operation_id,
        })
    }
}

// === Forward tasks ===

#[task(dag = ProvisionDag, retry_strategy = "patient")]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn create_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    events.message("progress", json!({ "percent": 0 })).await?;

    let db_name = format!("pergamini_tenant_{}", ctx.tenant_id);
    let db = ctx.neon.create_database(&db_name).await
        .map_err(|e| TaskError::retryable(e.to_string()))?;

    events.message("progress", json!({ "percent": 100 })).await?;

    Ok(json!({
        "metadata": {
            "database_name": db.name,
            "connection_string": db.connection_string,
        }
    }))
}

#[task(dag = ProvisionDag, retry_strategy = "patient")]
#[payload(tenant_id = ctx.tenant_id, resource_type = "s3_bucket")]
pub async fn create_s3_bucket(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    let bucket_name = format!("pergamini-{}", ctx.tenant_id);
    let bucket = ctx.s3.create_bucket(&bucket_name).await
        .map_err(|e| TaskError::retryable(e.to_string()))?;

    Ok(json!({
        "metadata": {
            "bucket_name": bucket.name,
            "arn": bucket.arn,
        }
    }))
}

#[task(dag = ProvisionDag, depends_on = [create_database])]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn run_migrations(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    events.message("info", json!({ "message": "Running migrations..." })).await?;
    Ok(json!({}))
}

#[task(dag = ProvisionDag, depends_on = [create_database])]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn seed_roles(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    Ok(json!({}))
}

#[task(dag = ProvisionDag, depends_on = [create_database, create_s3_bucket, run_migrations, seed_roles])]
#[payload(tenant_id = ctx.tenant_id)]
pub async fn finalize(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    Ok(json!({ "status": "provisioned" }))
}

// === Rollback tasks ===

#[task(dag = ProvisionDag, rollback_for = create_database)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn delete_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    let db_name = format!("pergamini_tenant_{}", ctx.tenant_id);
    ctx.neon.delete_database(&db_name).await
        .map_err(|e| TaskError::retryable(e.to_string()))?;
    Ok(json!({}))
}

#[task(dag = ProvisionDag, rollback_for = create_s3_bucket)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "s3_bucket")]
pub async fn delete_s3_bucket(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    let bucket_name = format!("pergamini-{}", ctx.tenant_id);
    ctx.s3.delete_bucket(&bucket_name).await
        .map_err(|e| TaskError::retryable(e.to_string()))?;
    Ok(json!({}))
}

// No rollback for run_migrations, seed_roles, finalize - they are idempotent or no-op
```

---

## Usage

```rust
let dag_struct = ProvisionDag::new(tenant_id, operation_id, neon, s3);
let dag = dag_struct.into_dag();

dag.validate()?;

let executor = Executor::new(dag, dag_struct.dag_payload(), event_tx);
executor.run().await?;
```

---

## Macro Expansion (Conceptual)

### Auto-Registration with `inventory`

Each `#[task]` macro self-registers into a global registry. The `#[dag]` macro generates `into_dag()` that collects all registered tasks for that DAG type.

```rust
// Internal registry type (generated by orchestrator crate)
pub struct TaskRegistration {
    pub dag_type_id: std::any::TypeId,
    pub task_name: &'static str,
    pub depends_on: &'static [&'static str],
    pub retry_config: RetryConfig,
    pub factory: fn(Arc<dyn Any + Send + Sync>, EventSender) -> BoxFuture<'static, TaskResult>,
    pub payload_factory: fn(&dyn Any) -> serde_json::Value,
}

inventory::collect!(TaskRegistration);
```

### `#[task]` expansion

```rust
// Original:
#[task(dag = ProvisionDag, depends_on = [create_database])]
#[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
pub async fn run_migrations(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    Ok(json!({}))
}

// Expands to:
pub async fn run_migrations(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    Ok(json!({}))
}

// Auto-registration (happens at link time)
inventory::submit! {
    TaskRegistration {
        dag_type_id: std::any::TypeId::of::<ProvisionDag>(),
        task_name: "run_migrations",
        depends_on: &["create_database"],
        retry_config: RetryConfig::default(),
        factory: |ctx, events| {
            let ctx = ctx.downcast_ref::<ProvisionDag>().unwrap().clone();
            Box::pin(async move { run_migrations(&ctx, events).await })
        },
        payload_factory: |ctx| {
            let ctx = ctx.downcast_ref::<ProvisionDag>().unwrap();
            json!({
                "tenant_id": ctx.tenant_id,
                "resource_type": "neon_database",
            })
        },
    }
}
```

### `#[dag]` expansion

```rust
// Original:
#[dag(name = "provision", version = "1.0", rollback = "deprovision", retry = 2)]
pub struct ProvisionDag { ... }

// Expands to:
impl ProvisionDag {
    pub const DAG_NAME: &'static str = "provision";
    pub const DAG_VERSION: &'static str = "1.0";
    pub const ROLLBACK_DAG: Option<&'static str> = Some("deprovision");
    pub const MAX_RETRY: u32 = 2;
    pub const IS_IDEMPOTENT: bool = false;

    /// Builds a Dag by collecting all registered tasks for this DAG type
    pub fn into_dag(self) -> Dag {
        let ctx: Arc<dyn Any + Send + Sync> = Arc::new(self);
        let mut dag = Dag::new(Self::DAG_NAME);

        if let Some(rollback) = Self::ROLLBACK_DAG {
            dag = dag.with_rollback(rollback);
        }
        if Self::MAX_RETRY > 1 {
            dag = dag.with_retry(Self::MAX_RETRY);
        }

        // Collect all tasks registered for this DAG type
        let my_type_id = std::any::TypeId::of::<Self>();
        let registrations: Vec<_> = inventory::iter::<TaskRegistration>
            .filter(|r| r.dag_type_id == my_type_id)
            .collect();

        // Build task map and resolve dependencies
        let mut task_ids: HashMap<&str, TaskId> = HashMap::new();

        // First pass: add all tasks
        for reg in &registrations {
            let payload = (reg.payload_factory)(ctx.as_ref());
            let task = Task::new(reg.task_name, ctx.clone(), reg.factory)
                .with_payload(payload)
                .with_retry(reg.retry_config.clone());
            let id = dag.add_task(task);
            task_ids.insert(reg.task_name, id);
        }

        // Second pass: wire up dependencies
        for reg in &registrations {
            let task_id = task_ids[reg.task_name];
            for dep_name in reg.depends_on {
                let dep_id = task_ids.get(dep_name)
                    .expect(&format!("Unknown dependency: {}", dep_name));
                dag.add_dependency(task_id, *dep_id);
            }
        }

        dag
    }
}
```

---

## DAG Versioning

DAGs are versioned to ensure recovery compatibility. The version is stored in `orchestrator.dag_executions` when execution starts.

**Rules:**
- Version is required (`version = "1.0"`)
- Use semver: `MAJOR.MINOR`
- **Minor bump**: Non-breaking changes (bug fixes, internal improvements)
- **Major bump**: Breaking changes (new tasks, removed tasks, changed dependencies)

**Recovery behavior:**
- On resume, compare stored version with current code version
- Same major version → proceed with recovery
- Different major version → fail with error, require manual intervention

```rust
// Recovery check
if stored_version.major != current_version.major {
    return Err(RecoveryError::VersionMismatch {
        stored: stored_version,
        current: current_version,
        hint: "DAG definition changed. Complete or cancel the in-progress execution before deploying.",
    });
}
```

**Example evolution:**

| Version | Change | Breaking? |
|---------|--------|-----------|
| 1.0 | Initial release | - |
| 1.1 | Fix retry logic in `create_database` | No |
| 1.2 | Improve error messages | No |
| 2.0 | Add `create_redis` task | Yes |
| 2.1 | Fix `create_redis` timeout | No |

---

## Test Cases

This section defines the integration test cases for validating the macro system.

### 1. Basic DAG Structure Tests

#### 1.1 Single Task DAG
```rust
#[dag(name = "single", version = "1.0")]
struct SingleTaskDag { value: String }

#[task(dag = SingleTaskDag)]
async fn only_task(ctx: &SingleTaskDag, events: EventSender) -> TaskResult { ... }
```
**Assertions:**
- DAG has exactly 1 task
- Task has no dependencies
- Task is immediately ready

#### 1.2 Linear Chain (A → B → C)
```rust
#[task(dag = ChainDag)]
async fn task_a(...) -> TaskResult { ... }

#[task(dag = ChainDag, depends_on = [task_a])]
async fn task_b(...) -> TaskResult { ... }

#[task(dag = ChainDag, depends_on = [task_b])]
async fn task_c(...) -> TaskResult { ... }
```
**Assertions:**
- Only `task_a` is initially ready
- After `task_a` completes, only `task_b` is ready
- After `task_b` completes, only `task_c` is ready
- Dependency order: A < B < C

#### 1.3 Parallel Tasks (Fan-Out)
```
       ┌──▶ B
   A ──┼──▶ C
       └──▶ D
```
**Assertions:**
- Only A is initially ready
- After A completes, B/C/D are all ready (parallel)
- No ordering constraint between B, C, D

#### 1.4 Convergent Tasks (Fan-In)
```
   A ──┐
   B ──┼──▶ D
   C ──┘
```
**Assertions:**
- A, B, C are all initially ready (parallel)
- D is only ready after ALL of A, B, C complete
- D must wait for slowest of A, B, C

#### 1.5 Diamond Pattern
```
       ┌──▶ B ──┐
   A ──┤        ├──▶ D
       └──▶ C ──┘
```
**Assertions:**
- Only A is initially ready
- After A completes, B and C are ready (parallel)
- D is only ready after BOTH B and C complete
- Tests both fan-out and fan-in

### 2. Complex DAG Topology Tests

#### 2.1 Nested Diamonds
```
           ┌──▶ B ──┐       ┌──▶ E ──┐
       A ──┤        ├──▶ D ─┤        ├──▶ G
           └──▶ C ──┘       └──▶ F ──┘
```
**Assertions:**
- Correct ready task progression
- D waits for B and C
- G waits for E and F
- Total ordering: A < {B,C} < D < {E,F} < G

#### 2.2 Multiple Independent Chains
```
   A1 ──▶ A2 ──▶ A3
   B1 ──▶ B2 ──▶ B3
```
**Assertions:**
- Both A1 and B1 are initially ready
- Chains are independent (no cross-dependencies)
- Can complete in any interleaving

#### 2.3 Complex Real-World Pattern (Provision DAG)
```
   create_database ────┬──▶ run_migrations ──┬──▶ seed_roles ──┐
                       │                     │                 │
   create_s3_bucket ───┴─────────────────────┴─────────────────┴──▶ finalize
```
**Assertions:**
- Root tasks: create_database, create_s3_bucket
- run_migrations depends only on create_database
- seed_roles depends on run_migrations
- finalize depends on all previous tasks

### 3. Rollback Graph Tests

#### 3.1 Basic Rollback Pairing
```rust
#[task(dag = TestDag)]
async fn create_resource(...) -> TaskResult { ... }

#[task(dag = TestDag, rollback_for = create_resource)]
async fn delete_resource(...) -> TaskResult { ... }
```
**Assertions:**
- delete_resource is linked to create_resource
- Rollback task has `rollback_for = Some("create_resource")`
- delete_resource has no explicit dependencies

#### 3.2 Rollback Graph Reversal
Forward:
```
   A ──▶ B ──▶ C
```
If C fails after A and B complete:
```
Rollback: delete_B ──▶ delete_A
```
**Assertions:**
- Rollback order is reversed
- Only completed tasks are rolled back
- delete_B runs before delete_A

#### 3.3 Partial Rollback (Some Tasks Have No Rollback)
Forward:
```
   create_db ──▶ run_migrations ──▶ finalize
```
Only create_db has rollback (delete_db). run_migrations is idempotent.
**Assertions:**
- If finalize fails: only delete_db is executed
- run_migrations has no rollback (skipped)
- Rollback graph contains only tasks with rollback_for

#### 3.4 Diamond Rollback
Forward:
```
       ┌──▶ B ──┐
   A ──┤        ├──▶ D
       └──▶ C ──┘
```
All have rollbacks. D fails.
```
Rollback: delete_D ──┬──▶ delete_B ──┐
                     │              ├──▶ delete_A
                     └──▶ delete_C ──┘
```
**Assertions:**
- delete_D runs first (it completed last in forward)
- delete_B and delete_C can run in parallel
- delete_A runs last (after both delete_B and delete_C)

### 4. Payload Tests

#### 4.1 Context Field Access
```rust
#[task(dag = TestDag)]
#[payload(tenant_id = ctx.tenant_id)]
async fn task_with_payload(...) -> TaskResult { ... }
```
**Assertions:**
- Payload factory produces `{"tenant_id": <value>}`
- Value matches ctx.tenant_id

#### 4.2 Nested Field Access
```rust
#[task(dag = TestDag)]
#[payload(db_name = ctx.config.database.name)]
async fn task_with_nested(...) -> TaskResult { ... }
```
**Assertions:**
- Supports arbitrary nesting depth
- Payload factory accesses nested fields correctly

#### 4.3 Mixed Payload (Context + Literals)
```rust
#[task(dag = TestDag)]
#[payload(tenant_id = ctx.tenant_id, resource_type = "database", priority = 5)]
async fn task_with_mixed(...) -> TaskResult { ... }
```
**Assertions:**
- Payload includes both ctx values and literals
- Types are preserved (string, int, bool)

#### 4.4 Empty Payload (Default)
```rust
#[task(dag = TestDag)]
async fn task_no_payload(...) -> TaskResult { ... }
```
**Assertions:**
- Payload factory produces `{}`
- No error when #[payload] is omitted

### 5. Validation Tests (Compile-Time)

#### 5.1 Version Format
```rust
#[dag(name = "test", version = "1.0")]   // OK
#[dag(name = "test", version = "1")]     // ERROR: missing minor
#[dag(name = "test", version = "1.0.0")] // ERROR: too many parts
#[dag(name = "test", version = "a.b")]   // ERROR: non-numeric
```

#### 5.2 Async Requirement
```rust
#[task(dag = TestDag)]
fn sync_task(...) -> TaskResult { ... }  // ERROR: must be async
```

#### 5.3 Rollback/Depends Conflict
```rust
#[task(dag = TestDag, rollback_for = task_a, depends_on = [task_b])]
async fn invalid_task(...) -> TaskResult { ... }  // ERROR: can't have both
```

### 6. DAG Validation Tests (Runtime)

#### 6.1 Cycle Detection
```rust
#[task(dag = TestDag, depends_on = [task_b])]
async fn task_a(...) -> TaskResult { ... }

#[task(dag = TestDag, depends_on = [task_a])]
async fn task_b(...) -> TaskResult { ... }
```
**Assertions:**
- `dag.validate()` returns `CycleDetected` error
- Error message identifies the cycle

#### 6.2 Unknown Dependency
```rust
#[task(dag = TestDag, depends_on = [nonexistent_task])]
async fn task_a(...) -> TaskResult { ... }
```
**Assertions:**
- Panic or error at DAG build time
- Error identifies unknown task name

#### 6.3 Retry Without Safety
```rust
#[dag(name = "test", version = "1.0", retry = 3)]  // retry > 1
struct UnsafeDag { ... }
// No rollbacks, not idempotent
```
**Assertions:**
- `dag.validate()` returns warning or error
- Must have rollbacks OR be idempotent for retry > 1

### 7. Graph Reconstruction Tests

#### 7.1 DAG to Model (Forward Serialization)
```rust
let dag = TestDag { value: "test".into() }.into_dag();
let model = DagModel::from_dag(&dag);
```
**Assertions:**
- Model contains all tasks with names
- Model contains all dependencies as edges
- Model preserves task metadata (retry_config, rollback_for)
- Model can be serialized to JSON/DB

#### 7.2 Model to DAG (Backward Reconstruction)
```rust
let model = load_dag_model_from_db(execution_id);
let dag = model.reconstruct_dag()?;
```
**Assertions:**
- Reconstructed DAG has same task count
- Dependencies match original
- Task execution order is preserved
- Can resume execution from saved state

#### 7.3 State Recovery
```rust
// Save state mid-execution
let state = ExecutionState {
    completed: vec!["task_a", "task_b"],
    failed: vec!["task_c"],
    pending: vec!["task_d"],
};

// Reconstruct and resume
let dag = reconstruct_dag_with_state(&model, &state)?;
```
**Assertions:**
- Completed tasks are marked complete
- Failed tasks trigger rollback path
- Pending tasks are schedulable
- No re-execution of completed tasks

#### 7.4 Version Compatibility Check
```rust
let stored_version = "1.0";
let current_version = "2.0";  // Breaking change

let result = check_version_compatibility(stored_version, current_version);
```
**Assertions:**
- Same major version → OK
- Different major version → Error
- Error provides migration guidance

### 8. Integration Test Structure

```rust
// libs/orchestrator/tests/dag_integration_test.rs

mod basic_structure {
    // Tests 1.1 - 1.5
}

mod complex_topology {
    // Tests 2.1 - 2.3
}

mod rollback_graph {
    // Tests 3.1 - 3.4
}

mod payload {
    // Tests 4.1 - 4.4
}

mod runtime_validation {
    // Tests 6.1 - 6.3
}

mod graph_reconstruction {
    // Tests 7.1 - 7.4
}
```

---

## Open Questions

1. **Context sharing**: DAG struct must be `Clone` (macro enforces this)
2. **Payload expressions**: Just field access (`ctx.tenant_id`) or arbitrary expressions?
3. **Testing**: How to test individual tasks without running full DAG?

---

## Implementation Checklist

**Feature:** [EPIC001-F0] DAG Definition Types

| Task | Description | Status |
|------|-------------|--------|
| EPIC001-F0-01 | Create pergamini-orchestrator crate with core types | ✅ Done |
| EPIC001-F0-02 | Implement EventSender for mid-task messages | ✅ Done |
| EPIC001-F0-03 | Implement TaskRegistration and inventory collection | ✅ Done |
| EPIC001-F0-04 | Implement #[dag] proc macro | ✅ Done |
| EPIC001-F0-05 | Implement #[task] proc macro | ✅ Done |
| EPIC001-F0-06 | Implement #[payload] attribute | ✅ Done |
| EPIC001-F0-07 | Add compile-time validation | ✅ Done |
| EPIC001-F0-08 | Integration tests with example DAG | ✅ Done |

---

## References

- [ADR-003: Orchestrator](../adr/003-orchestrator.md)
- [inventory crate](https://docs.rs/inventory/) - runtime plugin registration
- [linkme crate](https://docs.rs/linkme/) - link-time distributed slices
