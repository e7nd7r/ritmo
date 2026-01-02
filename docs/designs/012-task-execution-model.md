---
title: "DES-012: Task Execution Model"
date: 2025-12-16
status: completed
iteration: 2
author: Pergamini Team
tags: [design, orchestrator, task, execution, refactoring]
priority: high
epic: EPIC-004
feature: EPIC004-F1
related_adrs: [ADR-003]
related_designs: [DES-005, DES-011]
changelog:
  - 2025-01-02 (v2): Added epic/feature fields, updated Implementation Checklist nomenclature
  - 2025-12-16 (v1): Initial design - extracted from DES-011 cancellation work
---

# DES-012: Task Execution Model

## Overview

This document defines a cleaner architecture for task definition and execution in the orchestrator. The goal is to:

1. **Clarify naming**: Replace confusing names like `TaskExecutionInput` with clearer concepts
2. **Separate concerns**: Registration-time data vs execution-time data
3. **Enable cancellation**: Allow passing `CancellationToken` to tasks
4. **Remove dead code**: Clean up types that serve no purpose

---

## Problem Statement

### Current Architecture Issues

The current architecture has evolved organically and has several problems:

#### 1. Confusing Naming

`TaskExecutionInput` is poorly named - it contains execution context, not just "input":

```rust
pub struct TaskExecutionInput {
    pub dag_context: Arc<dyn Any + Send + Sync>,  // DAG struct
    pub events: EventSender,                       // Event channel
    pub input: serde_json::Value,                  // ← This is the actual "input"
    pub execution_id: Uuid,                        // Execution metadata
    pub dag_name: String,
    pub dag_version: String,
    pub task_name: String,
    pub attempt: u32,
    pub max_attempts: u32,
}
```

The name suggests it's task input data, but it's really an **execution context builder**.

#### 2. Placeholder Values in Macro

The `#[dag]` macro creates `TaskExecutionInput` with **placeholder values**:

```rust
// In orchestrator-macros/src/dag.rs
move |events| {
    let input = TaskExecutionInput {
        dag_context: task_ctx.clone(),
        events,
        input: serde_json::json!({}),      // ← Placeholder!
        execution_id: uuid::Uuid::nil(),   // ← Placeholder!
        dag_name: String::new(),           // ← Placeholder!
        dag_version: String::new(),        // ← Placeholder!
        task_name: String::new(),          // ← Placeholder!
        attempt: 0,                        // ← Placeholder!
        max_attempts: 0,                   // ← Placeholder!
    };
    factory(input)
}
```

The closure only receives `EventSender`, so it can't access the real execution context. This means:
- Real `execution_id`, `attempt`, `input` come from... nowhere
- The macro fills them with nil/empty placeholders
- The design is fundamentally broken

#### 3. Two Parallel Execution APIs

There are two APIs that don't connect:

| API | Used By | Signature |
|-----|---------|-----------|
| `TaskExecutor` | `Task.execute()`, Worker | `Fn(EventSender) -> BoxFuture` |
| `TaskFactory` | `#[task]` macro | `fn(TaskExecutionInput) -> BoxFuture` |

The `#[dag]` macro wraps `TaskFactory` in a `TaskExecutor` closure, but this wrapper can't pass execution context properly.

#### 4. CancellationToken Can't Be Passed

The Worker creates a `CancellationToken` for cooperative cancellation (DES-011), but there's no way to pass it to the task because:

1. `TaskExecutor` only receives `EventSender`
2. `TaskExecutionInput` doesn't have a token field
3. Even if it did, the macro creates it with placeholders

---

## Proposed Architecture

### Core Insight

The DAG registry should contain **TaskDefinitions** - recipes that the Worker uses to build executable tasks. A TaskDefinition is an incomplete builder that gets finalized at execution time with:

- Execution ID
- Attempt number
- Task input (from dependencies)
- CancellationToken
- EventSender

### New Type Hierarchy

```
┌─────────────────────────────────────────────────────────────┐
│                     REGISTRATION TIME                        │
│  (DAG definition, macro expansion, inventory collection)     │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  TaskDefinition                                              │
│  ├── dag_context: Arc<D>          (from DAG struct)         │
│  ├── task_name: &'static str      (from macro)              │
│  ├── retry_config: RetryConfig    (from macro)              │
│  ├── rollback_task: Option<...>   (from macro)              │
│  └── factory: TaskFactory         (from macro)              │
│                                                              │
└─────────────────────────────────────────────────────────────┘
                              │
                              │ Worker calls definition.build(ctx)
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                      EXECUTION TIME                          │
│  (Worker has execution context, ready to run task)           │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  ExecutionContext (provided by Worker)                       │
│  ├── execution_id: Uuid           (from scheduler)          │
│  ├── dag_name: String             (from execution)          │
│  ├── dag_version: String          (from execution)          │
│  ├── task_name: String            (from assignment)         │
│  ├── attempt: u32                 (from task state)         │
│  ├── max_attempts: u32            (from retry config)       │
│  ├── events: EventSender          (from worker)             │
│  ├── input: serde_json::Value     (from dependencies)       │
│  └── cancellation_token: CancellationToken (from worker)    │
│                                                              │
│            │                                                 │
│            ▼                                                 │
│                                                              │
│  TaskContext<D> (passed to user's task function)            │
│  ├── All fields from ExecutionContext                       │
│  ├── dag: Arc<D>  (downcasted from TaskDefinition)          │
│  └── is_cancelled() method                                  │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

### New Types

#### TaskDefinition (replaces confusing parts of Task)

```rust
/// Definition of a task - a recipe for building executable tasks.
///
/// Created at DAG registration time by the `#[task]` macro.
/// The Worker uses this to build an executable task at execution time.
pub struct TaskDefinition {
    /// Human-readable name for this task.
    pub name: String,

    /// The DAG context (type-erased).
    pub dag_context: Arc<dyn Any + Send + Sync>,

    /// Retry configuration for this task.
    pub retry_config: RetryConfig,

    /// The rollback task for this forward task.
    pub rollback_task: Option<String>,

    /// Factory function that creates the task's future.
    ///
    /// Takes ExecutionContext, returns a future that produces TaskResult.
    pub factory: TaskFactory,

    // ... other fields from current Task (is_idempotent, etc.)
}

impl TaskDefinition {
    /// Build an executable task with the given execution context.
    ///
    /// Called by the Worker when ready to execute.
    pub fn build(&self, ctx: ExecutionContext) -> BoxFuture<'static, TaskResult<serde_json::Value>> {
        (self.factory)(ctx, Arc::clone(&self.dag_context))
    }
}
```

#### ExecutionContext (replaces TaskExecutionInput)

```rust
/// Context provided by the Worker at execution time.
///
/// Contains all runtime information needed to execute a task:
/// - Execution metadata (execution_id, attempt, etc.)
/// - Communication (events)
/// - Input data (from dependencies)
/// - Cancellation token
pub struct ExecutionContext {
    /// Unique identifier for this DAG execution instance.
    pub execution_id: Uuid,

    /// Name of the DAG being executed.
    pub dag_name: String,

    /// Version of the DAG being executed.
    pub dag_version: String,

    /// Name of this task within the DAG.
    pub task_name: String,

    /// Current attempt number (1-indexed).
    pub attempt: u32,

    /// Maximum number of attempts allowed.
    pub max_attempts: u32,

    /// Event sender for emitting messages.
    pub events: EventSender,

    /// Input JSON from dependency outputs.
    pub input: serde_json::Value,

    /// Cancellation token for cooperative cancellation.
    pub cancellation_token: CancellationToken,
}
```

#### Updated TaskFactory Signature

```rust
/// Factory function signature for creating task futures.
///
/// Takes:
/// - ExecutionContext: Runtime info from Worker
/// - Arc<dyn Any>: DAG context (to be downcasted)
///
/// Returns a future that produces TaskResult.
pub type TaskFactory = fn(
    ExecutionContext,
    Arc<dyn Any + Send + Sync>,
) -> BoxFuture<'static, TaskResult<serde_json::Value>>;
```

#### Updated task_factory! Macro

```rust
#[macro_export]
macro_rules! task_factory {
    ($dag_type:ty, $task_fn:path) => {
        |ctx: $crate::ExecutionContext, dag_any: std::sync::Arc<dyn std::any::Any + Send + Sync>|
         -> futures::future::BoxFuture<'static, $crate::TaskResult<serde_json::Value>> {
            Box::pin(async move {
                // Downcast DAG context
                let dag = dag_any
                    .downcast::<$dag_type>()
                    .expect("Invalid DAG context type");

                // Build TaskContext with all execution info including cancellation
                let task_ctx = $crate::TaskContext::new(
                    ctx.execution_id,
                    ctx.dag_name,
                    ctx.dag_version,
                    ctx.task_name,
                    ctx.attempt,
                    ctx.max_attempts,
                    dag,
                    ctx.events,
                    ctx.input,
                ).with_cancellation_token(ctx.cancellation_token);

                // Call user's task function
                $task_fn(task_ctx)
                    .await
                    .map(|output| serde_json::to_value(output).expect("Failed to serialize output"))
            })
        }
    };
}
```

---

## Updated Workflow

### 1. DAG Definition (Registration Time)

```rust
#[dag]
pub struct ProvisionDag {
    pub tenant_id: String,
}

#[task(dag = ProvisionDag, depends_on = [create_database])]
async fn run_migrations(ctx: TaskContext<ProvisionDag>) -> TaskResult<MigrationOutput> {
    // Check cancellation
    if ctx.is_cancelled() {
        return Err(TaskError::cancelled("task cancelled"));
    }

    // Do work...
    Ok(MigrationOutput { success: true })
}
```

The `#[dag]` macro generates:

```rust
impl ProvisionDag {
    pub fn into_dag(self) -> Dag {
        let dag_context: Arc<dyn Any + Send + Sync> = Arc::new(self);
        let mut dag = Dag::new("ProvisionDag");

        // For each registered task, create TaskDefinition
        for reg in get_registrations_for::<ProvisionDag>() {
            let definition = TaskDefinition {
                name: reg.task_name.to_string(),
                dag_context: Arc::clone(&dag_context),
                retry_config: (reg.retry_config)(),
                rollback_task: reg.rollback_task.map(String::from),
                factory: reg.factory,
                // ... other fields
            };

            dag.add_task_definition(definition);
        }

        dag
    }
}
```

### 2. Task Scheduling (Scheduler)

```rust
// Scheduler.tick() finds ready tasks and dispatches to executor
let ctx = WorkerTaskContext {
    execution_id,
    dag_name: execution.dag_name.clone(),
    dag_version: execution.dag_version.clone(),
    task_name: task.name.clone(),
    attempt: task_state.attempt,
    max_attempts: task.retry_config.max_attempts,
    input: assembled_input,  // From dependency outputs
};

executor.execute(&dag, &task.name, ctx).await?;
```

### 3. Task Execution (Worker)

```rust
impl Worker {
    async fn handle_executing(&self, ctx: WorkerTaskContext, stream: &mut EventStream) -> WorkerState {
        // Create cancellation token for this task
        let cancellation_token = CancellationToken::new();

        // Build the DAG from registry
        let dag = self.registry.build_dag(&ctx.dag_name, &ctx.execution_payload)?;

        // Find the task definition
        let task_def = dag.get_task_definition(&ctx.task_name)?;

        // Create EventSender
        let events = EventSender::new(/* ... */);

        // Build ExecutionContext with ALL runtime info
        let execution_ctx = ExecutionContext {
            execution_id: ctx.execution_id,
            dag_name: ctx.dag_name.clone(),
            dag_version: ctx.dag_version.clone(),
            task_name: ctx.task_name.clone(),
            attempt: ctx.attempt,
            max_attempts: ctx.max_attempts,
            events,
            input: ctx.input.clone(),
            cancellation_token: cancellation_token.clone(),
        };

        // Execute with cancellation support
        tokio::select! {
            result = task_def.build(execution_ctx) => {
                // Handle result...
            }
            Some(Ok(Event::TaskCancel { .. })) = stream.next() => {
                // Signal cancellation
                cancellation_token.cancel();
                // ...
            }
        }
    }
}
```

### 4. Task Checks Cancellation

```rust
#[task(dag = ProvisionDag)]
async fn long_running_task(ctx: TaskContext<ProvisionDag>) -> TaskResult<Output> {
    for item in items {
        // Cooperative cancellation check
        if ctx.is_cancelled() {
            cleanup().await;
            return Err(TaskError::cancelled("task cancelled"));
        }

        process(item).await?;
    }
    Ok(output)
}
```

---

## Unified Execution Path

### Before: Two Parallel APIs

```
┌─────────────────────────────────────────────────────────────────────┐
│  CURRENT: Confusing dual-path execution                             │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  Path 1: TaskExecutor (what Worker uses)                            │
│  ─────────────────────────────────────────                          │
│  type TaskExecutor = Fn(EventSender) -> BoxFuture                   │
│                         ↑                                            │
│                         └── Only receives EventSender!              │
│                                                                      │
│  Path 2: TaskFactory (what macro generates)                         │
│  ──────────────────────────────────────────                         │
│  type TaskFactory = fn(TaskExecutionInput) -> BoxFuture             │
│                        ↑                                             │
│                        └── Has execution context but...             │
│                                                                      │
│  Bridge: #[dag] macro wraps TaskFactory in TaskExecutor closure     │
│  ────────────────────────────────────────────────────────────────   │
│  move |events| {                                                     │
│      let input = TaskExecutionInput {                               │
│          input: json!({}),           // ← PLACEHOLDER!              │
│          execution_id: Uuid::nil(),  // ← PLACEHOLDER!              │
│          ...                                                         │
│      };                                                              │
│      factory(input)                                                  │
│  }                                                                   │
│                                                                      │
│  RESULT: Dependency data lost in bridge!                            │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### After: Single Unified Path

```
┌─────────────────────────────────────────────────────────────────────┐
│  NEW: Single execution path via TaskDefinition                      │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  1. Registration Time (#[task] macro)                               │
│  ────────────────────────────────────                               │
│  TaskRegistration {                                                  │
│      factory: TaskFactory,  // fn(ExecutionContext, Arc<dyn Any>)   │
│      ...                                                             │
│  }                                                                   │
│                                                                      │
│  2. DAG Build Time (#[dag] macro via into_dag())                    │
│  ───────────────────────────────────────────────                    │
│  TaskDefinition {                                                    │
│      dag_context: Arc<D>,   // Type-erased DAG struct               │
│      factory: TaskFactory,  // Direct reference, NO CLOSURE         │
│      ...                                                             │
│  }                                                                   │
│                                                                      │
│  3. Execution Time (Worker)                                         │
│  ──────────────────────────                                         │
│  let ctx = ExecutionContext {                                       │
│      input: context.payload,         // ← REAL assembled input!     │
│      execution_id: context.exec_id,  // ← REAL execution ID!        │
│      cancellation_token: token,      // ← Cancellation support!     │
│      ...                                                             │
│  };                                                                  │
│  task_def.build(ctx)  // Factory called with full context           │
│                                                                      │
│  RESULT: All data flows through cleanly!                            │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Types to Remove

| Type | Reason |
|------|--------|
| `TaskExecutor` | Replaced by direct `TaskFactory` calls |
| `TaskExecutionInput` | Replaced by `ExecutionContext` |
| `Task` (with executor closure) | Replaced by `TaskDefinition` |

---

## Types to Keep/Update

| Type | Purpose | Changes |
|------|---------|---------|
| `TaskContext<D>` | User-facing context in tasks | Already has `cancellation_token` |
| `TaskRegistration` | Inventory registration | Update `factory` field signature |
| `Dag` | DAG structure | Hold `TaskDefinition` instead of `Task` |
| `TaskFactory` | Factory function type | New signature: `fn(ExecutionContext, Arc<dyn Any>) -> BoxFuture` |

---

## Migration Path

### Phase 1: Add New Types

1. Create `ExecutionContext` struct
2. Update `TaskFactory` signature
3. Update `task_factory!` macro
4. Create `TaskDefinition` struct

### Phase 2: Update Worker

1. Worker creates `ExecutionContext` with cancellation token
2. Worker calls `task_def.build(ctx)` instead of `task.execute(events)`

### Phase 3: Update DAG Macro

1. `#[dag]` macro creates `TaskDefinition` instead of wrapping in closure
2. Remove placeholder value creation

### Phase 4: Clean Up

1. Remove `TaskExecutionInput`
2. Remove `TaskExecutor` type alias
3. Update all tests

---

## Naming Summary

| Old Name | New Name | Why |
|----------|----------|-----|
| `TaskExecutionInput` | `ExecutionContext` | It's execution context, not "input" |
| `TaskExecutor` | `TaskFactory` | It creates tasks, not executes them |
| `Task` (with executor) | `TaskDefinition` | It defines a task, doesn't execute |
| `Task.execute()` | `TaskDefinition.build()` | It builds an executable, not executes |

---

## Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| TaskDefinition vs TaskBuilder | `TaskDefinition` | "Builder" implies a builder pattern with methods; this is a static definition |
| Separate ExecutionContext | Yes | Clean separation of what's known at registration vs execution time |
| Keep TaskContext<D> | Yes | User-facing API shouldn't change; TaskContext provides typed DAG access |
| Factory takes two args | `(ExecutionContext, Arc<dyn Any>)` | Keeps DAG context separate for payload generation |

---

## Files to Modify

| File | Changes |
|------|---------|
| `task_registry.rs` | Add `ExecutionContext`, update `TaskFactory`, remove `TaskExecutionInput` |
| `dag.rs` | Replace `Task` with `TaskDefinition`, update `Dag` |
| `task_context.rs` | Already has cancellation support |
| `worker/execution.rs` | Create `ExecutionContext`, call `build()` |
| `orchestrator-macros/src/dag.rs` | Update to create `TaskDefinition` properly |
| `orchestrator-macros/src/task.rs` | Update factory signature |

---

## Implementation Checklist

**Epic:** [EPIC-004] Task Model
**Feature:** [EPIC004-F1] Execution Refactor

| Task | Description | Status |
|------|-------------|--------|
| EPIC004-F1-01 | Add ExecutionContext struct | ✅ Done |
| EPIC004-F1-02 | Update TaskFactory signature | ✅ Done |
| EPIC004-F1-03 | Update task_factory! macro | ✅ Done |
| EPIC004-F1-04 | Create TaskDefinition struct | ✅ Done |
| EPIC004-F1-05 | Update Worker to use new model | ✅ Done |
| EPIC004-F1-06 | Update #[dag] macro | ✅ Done |
| EPIC004-F1-07 | Remove old types | ✅ Done |
| EPIC004-F1-08 | Update tests | ✅ Done |

---

## Open Questions

1. **Should TaskDefinition be generic on DAG type?**
   - Pro: Type safety for dag_context
   - Con: Complicates storage in Dag (would need trait object)
   - Tentative: Keep type-erased for simplicity

2. **Should we unify with executor::ExecutionContext?**
   - There's already an `ExecutionContext` in `executor/mod.rs` (DES-005)
   - Need to reconcile or rename one of them
   - Tentative: Rename executor's to `DispatchContext` (used for dispatch, not execution)

---

## References

- [DES-005: Executor](./005-executor.md) - Executor trait and Worker
- [DES-011: Scheduler Cancellation](./011-cancellation.md) - Cancellation signaling
- [ADR-003: Orchestrator](../adr/003-orchestrator.md) - Overall architecture
