---
title: "DES-007: Task Input/Output Model"
date: 2025-12-10
status: complete
iteration: 1
author: Pergamini Team
tags: [design, pctl, orchestrator, tasks, payload, input, output]
priority: high
related_adrs: [ADR-003]
related_designs: [DES-005, DES-006]
changelog:
  - 2025-12-11 (v12): Marked all implementation tasks as complete; status changed to complete
  - 2025-12-10 (v11): Simplified dispatch API - dag_name via impl ToString (supports &str, String, enums)
  - 2025-12-10 (v10): Added TriggerReceiver trait for pluggable trigger receiving
  - 2025-12-10 (v9): Added DispatchTransport trait for pluggable dispatch transport
  - 2025-12-10 (v8): Decided Q5 - Adapt existing schema validation for input deserialization errors
  - 2025-12-10 (v7): Decided Q4 - Schema derived from output type; added complete workflow documentation
  - 2025-12-10 (v6): Clarified Q3 - Multiple triggers use Option<T>, only fired trigger is Some
  - 2025-12-10 (v5): Refined Q2 - Dispatcher/Scheduler architecture; added BackgroundTrigger future consideration
  - 2025-12-10 (v4): Decided Q3 - Root tasks always have input (resolved by Q2)
  - 2025-12-10 (v3): Decided Q2 - Trigger abstraction with Input/Output types
  - 2025-12-10 (v2): Decided Q1 - Namespaced outputs by task name
  - 2025-12-10 (v1): Initial design - typed Input<T> extractors for task dependencies
---

# DES-007: Task Input/Output Model

## Overview

This document defines how tasks receive input from their dependencies and produce output for downstream tasks. The goal is a type-safe, ergonomic model using Axum-style extractors.

**Key principle:** Tasks declare their input/output types explicitly, enabling compile-time validation and clear data contracts between tasks.

**Reference:** [ADR-003: Orchestrator](../adr/003-orchestrator.md), [DES-006: K8sExecutor](./006-k8s-executor.md)

---

## Goals

1. **Type-safe inputs**: Tasks declare expected input shape via `Input<T>` extractor
2. **Typed outputs**: Tasks return typed results that serialize to JSON
3. **Dependency resolution**: Input is merged from completed dependency outputs
4. **Schema validation**: Optional runtime validation against declared schemas
5. **Ergonomic API**: Clean task signatures with minimal boilerplate

---

## Current Model

**Current task signature:**
```rust
async fn my_task(ctx: &MyDag, events: EventSender) -> TaskResult {
    Ok(json!({"result": "value"}))
}
```

**Current data flow:**
1. `PayloadFactory` creates initial payload from DAG context
2. Task executes, returns `Result<serde_json::Value, TaskError>`
3. Output stored in execution state
4. Downstream tasks... how do they access this?

**Gap:** No explicit mechanism for tasks to receive outputs from dependencies.

---

## Proposed Model

### Task Signature

```rust
#[task]
async fn process_data(
    ctx: TaskContext<MyDag>,        // Task metadata + DAG context
    Input(input): Input<ProcessInput>,  // Typed input from dependencies
    Dep(db): Dep<DbPool>,           // Infrastructure dependency
) -> TaskResult<ProcessOutput> {    // Typed output
    let result = db.query(&input.query).await?;
    Ok(ProcessOutput { rows: result })
}

#[derive(Deserialize)]
struct ProcessInput {
    query: String,
    limit: Option<u32>,
}

#[derive(Serialize)]
struct ProcessOutput {
    rows: Vec<Row>,
}
```

### Input<T> Extractor

```rust
/// Extractor for typed task input.
///
/// Deserializes the merged output from dependency tasks into type T.
pub struct Input<T>(pub T);

impl<T: DeserializeOwned> FromTaskContext for Input<T> {
    type Rejection = InputError;

    fn from_context(ctx: &TaskContextData) -> Result<Self, Self::Rejection> {
        let merged = ctx.merged_dependency_outputs();
        let value: T = serde_json::from_value(merged)?;
        Ok(Input(value))
    }
}
```

### Output Flow

```
┌─────────────┐     output: {"db_url": "..."}
│   Task A    │──────────────────────────────┐
└─────────────┘                              │
                                             ▼
┌─────────────┐     output: {"port": 5432}   ┌──────────────────┐
│   Task B    │─────────────────────────────▶│  Merge outputs   │
└─────────────┘                              │  from A + B      │
                                             └────────┬─────────┘
                                                      │
                                                      ▼
                                             {"db_url": "...", "port": 5432}
                                                      │
                                                      ▼
                                             ┌─────────────┐
                                             │   Task C    │
                                             │ Input<T>    │
                                             └─────────────┘
```

### Typed Output

```rust
/// Task result with typed output.
pub type TaskResult<T = serde_json::Value> = Result<T, TaskError>;

// Task with typed output
#[task]
async fn create_db(ctx: TaskContext<MyDag>) -> TaskResult<DbInfo> {
    Ok(DbInfo { url: "postgres://...", port: 5432 })
}

#[derive(Serialize)]
struct DbInfo {
    url: String,
    port: u32,
}
```

---

## Design Decisions

### 1. Namespaced Outputs ✅

**Decision:** Outputs are namespaced by task name. No merging, explicit access.

**Output structure:**
```json
{
  "create_database": {"db_url": "postgres://...", "port": 5432},
  "setup_user": {"username": "admin", "role": "owner"}
}
```

**Input type mirrors structure:**
```rust
#[derive(Deserialize)]
struct MigrationInput {
    create_database: DbOutput,  // Field name = task name
    setup_user: UserOutput,     // Field name = task name
}

#[task(depends_on = [create_database, setup_user])]
async fn run_migrations(
    ctx: TaskContext<MyDag>,
    Input(input): Input<MigrationInput>,
) -> TaskResult<MigrationOutput> {
    // Explicit access - no ambiguity
    let db_url = &input.create_database.db_url;
    let user = &input.setup_user.username;
    // ...
}
```

**Task naming:**
```rust
// Task name defaults to function name
#[task]
async fn create_database(...) -> TaskResult<DbOutput> { ... }
// Output key: "create_database"

// Task name can be explicit
#[task(name = "provision_db")]
async fn create_database(...) -> TaskResult<DbOutput> { ... }
// Output key: "provision_db"
```

**Rationale:**
- No conflicts: task names are unique within DAG
- Explicit: clear where each value comes from
- Type-safe: struct fields match task names, compile-time checked
- Refactor-friendly: renaming a task breaks downstream Input types (good!)

---

### 2. Trigger Abstraction ✅

**Decision:** Triggers are executable abstractions that produce output, merged with DAG and task context for root tasks.

**Trigger trait:**
```rust
#[async_trait]
trait Trigger: Sized {
    type Input: DeserializeOwned;   // External request
    type Output: Serialize;          // Fed to root tasks

    async fn execute(
        input: Self::Input,
        ctx: TriggerContext,
    ) -> Result<Self::Output, TriggerError>;
}
```

**Implementation:**
```rust
struct CreateAccountTrigger;

impl Trigger for CreateAccountTrigger {
    type Input = CreateAccountRequest;
    type Output = CreateAccountOutput;

    async fn execute(
        input: CreateAccountRequest,
        ctx: TriggerContext,
    ) -> Result<CreateAccountOutput, TriggerError> {
        // Validate, enrich, generate IDs
        let account_id = Uuid::now_v7();
        Ok(CreateAccountOutput {
            account_id,
            account_name: input.name,
            region: input.region,
        })
    }
}
```

**DAG associated with trigger:**
```rust
#[dag(trigger = CreateAccountTrigger)]
struct ProvisionAccountDag {
    tenant_id: TenantId,
}
```

**Endpoint usage:**
```rust
async fn create_account(
    State(scheduler): State<Scheduler>,
    Json(req): Json<CreateAccountRequest>,
) -> Result<Json<Account>, ApiError> {
    let execution = scheduler
        .trigger::<ProvisionAccountDag>(req)
        .await?;

    Ok(Json(Account {
        id: execution.id,
        status: "provisioning",
    }))
}
```

**Root task input structure:**
```json
{
  "_trigger": {"account_id": "...", "account_name": "...", "region": "..."},
  "_dag": {"tenant_id": "..."},
  "_ctx": {"execution_id": "...", "attempt": 1}
}
```

**Root task access:**
```rust
#[derive(Deserialize)]
struct RootInput {
    _trigger: CreateAccountOutput,
    _dag: DagContext,
}

#[task]
async fn create_database(
    ctx: TaskContext<ProvisionAccountDag>,
    Input(input): Input<RootInput>,
    Dep(cloud): Dep<CloudProvider>,
) -> TaskResult<DbOutput> {
    let db = cloud.create_db(&input._trigger.region).await?;
    Ok(DbOutput { url: db.url, port: db.port })
}
```

**Flow:**
```
External Request
       │
       ▼
┌──────────────────┐
│     Trigger      │ ─── validate, enrich, generate IDs
│ CreateAccount    │
└────────┬─────────┘
         │ output
         ▼
┌──────────────────┐
│   Merge inputs   │ ─── _trigger + _dag + _ctx
└────────┬─────────┘
         │
         ▼
┌──────────────────┐
│   Root Task(s)   │
└──────────────────┘
```

**Architecture:**

```
┌─────────────────────────────────────────────────────────────────┐
│                        APPLICATION                               │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│  │ HTTP Handler │  │ Kafka Consumer│  │ Cron Job    │          │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘          │
│         └────────────────┬┴─────────────────┘                   │
│                          ▼                                      │
│                   ┌──────────────┐                              │
│                   │  Dispatcher  │  ← Application concern       │
│                   └──────┬───────┘                              │
└──────────────────────────┼──────────────────────────────────────┘
                           │ TriggerEvent
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│                        SCHEDULER                                  │
│                   ┌──────────────┐                               │
│                   │ Trigger Chan │  ← Scheduler listens          │
│                   └──────┬───────┘                               │
│         ┌────────────────┼────────────────┐                     │
│         ▼                ▼                ▼                     │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐             │
│  │ DAG A       │  │ DAG B       │  │ DAG C       │             │
│  │ triggers:   │  │ triggers:   │  │ triggers:   │             │
│  │ - CreateAcct│  │ - PaymentRcv│  │ - DailyRpt  │             │
│  └─────────────┘  └─────────────┘  └─────────────┘             │
└──────────────────────────────────────────────────────────────────┘
```

**Separation of concerns:**
- **Trigger**: Pure transformation (Input → Output), no source knowledge
- **DAG**: Registers which triggers can activate it (compile-time validation)
- **Scheduler**: Listens to trigger channel, executes trigger, starts DAG
- **Dispatcher**: Application bridges external sources → scheduler channel, **specifies which DAG to trigger**

#### Trigger → DAG Relationship

A trigger can be registered with **multiple DAGs**, and a DAG can have **multiple triggers**:

```rust
// CreateAccountTrigger used by two different DAGs
#[dag(name = "provision_standard", triggers = [CreateAccountTrigger])]
struct ProvisionStandardDag { ... }

#[dag(name = "provision_enterprise", triggers = [CreateAccountTrigger])]
struct ProvisionEnterpriseDag { ... }

// A DAG with multiple triggers
#[dag(name = "provision", triggers = [CreateAccountTrigger, ImportAccountTrigger])]
struct ProvisionDag { ... }
```

Because of this many-to-many relationship, the **Dispatcher must specify which DAG to execute** using the `dag_name` parameter. The Scheduler cannot infer the DAG from the trigger name alone.

#### TriggerEvent Structure

The `TriggerEvent` carries all information needed for cross-process communication:

```rust
pub struct TriggerEvent {
    /// Unique identifier for this execution.
    pub execution_id: ExecutionId,

    /// Name of the DAG to execute.
    pub dag_name: String,

    /// Name of the trigger type.
    pub trigger_name: String,

    /// Serialized trigger input as JSON.
    pub input: serde_json::Value,

    /// Channel to send the dispatch result back to the caller.
    pub response_tx: oneshot::Sender<Result<(), DispatchError>>,
}
```

**Dispatcher API:**
```rust
pub struct Dispatcher<T: DispatchTransport> {
    transport: T,
}

impl<T: DispatchTransport> Dispatcher<T> {
    /// Dispatch a trigger for a specific DAG.
    ///
    /// - `dag_name` - Name of the DAG to execute (accepts &str, String, or enums with Display)
    /// - `Tr: Trigger` - The trigger type, provides Input/Output types
    ///
    /// The Trigger type parameter provides compile-time validation of the input type.
    /// The dag_name is validated at runtime by the Scheduler.
    pub async fn dispatch<Tr: Trigger>(
        &self,
        dag_name: impl ToString,
        input: Tr::Input,
    ) -> Result<ExecutionId, DispatchError>
    where
        Tr::Input: Serialize;
}
```

**Usage with strings:**
```rust
// HTTP handler with string literal
async fn create_standard_account(
    State(dispatcher): State<Dispatcher<impl DispatchTransport>>,
    Json(req): Json<CreateAccountRequest>,
) -> Result<Json<ExecutionId>, ApiError> {
    let id = dispatcher
        .dispatch::<CreateAccountTrigger>("provision_standard", req)
        .await?;
    Ok(Json(id))
}
```

**Usage with enum (type-safe DAG names):**
```rust
/// Application-defined enum for DAG names.
/// Provides compile-time safety for DAG name typos.
#[derive(Debug, Clone, Copy)]
enum DagName {
    ProvisionStandard,
    ProvisionEnterprise,
}

impl std::fmt::Display for DagName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DagName::ProvisionStandard => write!(f, "provision_standard"),
            DagName::ProvisionEnterprise => write!(f, "provision_enterprise"),
        }
    }
}

// HTTP handler with enum - no typos possible!
async fn create_enterprise_account(
    State(dispatcher): State<Dispatcher<impl DispatchTransport>>,
    Json(req): Json<CreateAccountRequest>,
) -> Result<Json<ExecutionId>, ApiError> {
    let id = dispatcher
        .dispatch::<CreateAccountTrigger>(DagName::ProvisionEnterprise, req)
        .await?;
    Ok(Json(id))
}
```

**DAG trigger registration (compile-time validation):**
```rust
// Via macro - validates trigger implements Trigger trait
#[dag(triggers = [CreateAccountTrigger, ImportAccountTrigger])]
struct ProvisionAccountDag { ... }
```

The `triggers = [...]` attribute serves two purposes:
1. **Compile-time validation**: Ensures each trigger type implements `Trigger` trait
2. **Runtime registration**: Creates `TriggerRegistration` entries for each (trigger, DAG) pair

**Logging:**

```rust
// In Scheduler when processing TriggerEvent
tracing::info!(
    dag_name = %event.dag_name,
    trigger = %event.trigger_name,
    "Processing trigger event"
);
```

**Rationale:**
- Simple dispatch: `dispatch::<TriggerType>(dag_name, input)` - dag_name as string
- String names are human-readable and debuggable
- Trigger type parameter provides compile-time validation of input type
- DAG name validated at runtime by Scheduler (against registry)
- Trigger encapsulates validation/transformation logic
- Clear separation: external input → trigger → DAG
- Trigger output persisted with execution (for recovery)
- Compile-time validation: macro generates assertion that trigger implements `Trigger` trait
- Cross-process compatible: TriggerEvent carries all needed information as strings/JSON

> **TODO:** Enforce non-empty triggers array when attribute is present. `triggers = []` should error; omitting `triggers` entirely is valid for programmatic/sub-DAGs.

#### DispatchTransport Trait

The Dispatcher needs a transport abstraction to support both in-process (channels) and cross-process (gRPC, Redis, etc.) communication. This is separate from `EventTransport` (DES-005) which handles task execution events.

**Trait definition:**
```rust
/// Transport for sending trigger events from Dispatcher to Scheduler.
#[async_trait]
pub trait DispatchTransport: Clone + Send + Sync + 'static {
    /// Send a trigger event to the scheduler.
    async fn send(&self, event: TriggerEvent) -> Result<(), DispatchError>;
}
```

**Dispatcher is generic over transport:**
```rust
pub struct Dispatcher<T: DispatchTransport> {
    transport: T,
}

impl<T: DispatchTransport> Dispatcher<T> {
    pub fn new(transport: T) -> Self { ... }

    pub async fn dispatch<Tr: Trigger>(
        &self,
        dag_name: impl ToString,
        input: Tr::Input,
    ) -> Result<ExecutionId, DispatchError>
    where
        Tr::Input: Serialize,
    { ... }
}
```

**Built-in implementations:**

| Transport | Use Case | Infrastructure |
|-----------|----------|----------------|
| `ChannelDispatch` | In-process (API + Scheduler same binary) | None |
| `GrpcDispatch` | Cross-process (separate services) | gRPC endpoint |
| `RedisDispatch` | Distributed with pub/sub | Redis |

**ChannelDispatch (in-process):**
```rust
pub struct ChannelDispatch {
    tx: mpsc::Sender<TriggerEvent>,
}

impl ChannelDispatch {
    pub fn new(tx: mpsc::Sender<TriggerEvent>) -> Self { ... }

    /// Create channel pair (dispatch, receiver)
    pub fn channel(buffer: usize) -> (Self, mpsc::Receiver<TriggerEvent>) { ... }
}

#[async_trait]
impl DispatchTransport for ChannelDispatch {
    async fn send(&self, event: TriggerEvent) -> Result<(), DispatchError> {
        self.tx.send(event).await.map_err(|_| DispatchError::ChannelClosed)
    }
}
```

**Usage:**
```rust
// In-process (single binary)
let (dispatch, rx) = ChannelDispatch::channel(100);
let dispatcher = Dispatcher::new(dispatch);
// Pass rx to Scheduler

// Cross-process (separate services) - future
let dispatch = GrpcDispatch::connect("http://scheduler:50051").await?;
let dispatcher = Dispatcher::new(dispatch);
```

**Separation from EventTransport:**
- `DispatchTransport`: Application → Scheduler (trigger events, one-way)
- `EventTransport`: Worker ↔ Scheduler (task events, bidirectional)

Different concerns, different traits. Both can use similar infrastructure (gRPC, Redis) but with different semantics.

#### TriggerReceiver Trait

The Scheduler needs a corresponding abstraction for receiving trigger events. While `DispatchTransport` handles the sending side (Dispatcher → Scheduler), `TriggerReceiver` handles the receiving side.

**Trait definition:**
```rust
/// Trait for receiving trigger events on the scheduler side.
#[async_trait]
pub trait TriggerReceiver: Send + 'static {
    /// Receive the next trigger event.
    async fn recv(&mut self) -> Option<TriggerEvent>;
}
```

**Scheduler is generic over receiver:**
```rust
pub struct Scheduler<B: StorageBackend, R: TriggerReceiver = NoTriggerReceiver> {
    backend: B,
    config: SchedulerConfig,
    message_tx: Option<mpsc::Sender<Event>>,
    trigger_rx: R,
}
```

**Built-in implementations:**

| Receiver | Use Case | Pairing |
|----------|----------|---------|
| `NoTriggerReceiver` | No triggers (default) | None |
| `ChannelTriggerReceiver` | In-process | `ChannelDispatch` |
| `GrpcTriggerReceiver` | Cross-process (future) | `GrpcDispatch` |

**NoTriggerReceiver (default):**
```rust
/// No-op receiver that never receives events.
pub struct NoTriggerReceiver;

impl TriggerReceiver for NoTriggerReceiver {
    async fn recv(&mut self) -> Option<TriggerEvent> {
        None  // Never receives anything
    }
}
```

**ChannelTriggerReceiver (in-process):**
```rust
pub struct ChannelTriggerReceiver {
    rx: mpsc::Receiver<TriggerEvent>,
}

impl TriggerReceiver for ChannelTriggerReceiver {
    async fn recv(&mut self) -> Option<TriggerEvent> {
        self.rx.recv().await
    }
}
```

**Usage:**
```rust
// Create channel pair
let (dispatch, trigger_rx) = ChannelDispatch::channel(100);

// Dispatcher for application
let dispatcher = Dispatcher::new(dispatch);

// Scheduler with trigger receiver (type inferred)
let scheduler = Scheduler::with_backend(InMemoryBackend::new())
    .with_trigger_receiver(trigger_rx);
```

**Rationale:**
- Symmetric design: `DispatchTransport` for sending, `TriggerReceiver` for receiving
- Default `NoTriggerReceiver` allows schedulers without triggers (programmatic DAG execution)
- Type-changing builder pattern for `with_trigger_receiver()` preserves type safety

---

### 3. Root Tasks Always Have Input ✅

**Decision:** Resolved by Q2. Root tasks always receive input from trigger + dag + ctx.

**Single trigger - input structure:**
```json
{
  "_trigger_create_account": { ... },  // Trigger::Output (Some)
  "_dag": { ... },                      // DAG struct fields
  "_ctx": { ... }                       // Task context metadata
}
```

**Multiple triggers - only one is Some:**

When a DAG has multiple triggers, each trigger output is optional. Only the one that fired will be `Some`.

```rust
#[dag(triggers = [CreateAccountTrigger, ImportAccountTrigger])]
struct ProvisionAccountDag { ... }

// Root task input - trigger fields are Option<T>
#[derive(Deserialize)]
struct RootInput {
    _trigger_create_account: Option<CreateAccountOutput>,
    _trigger_import_account: Option<ImportAccountOutput>,
}

#[task]
async fn create_database(
    ctx: TaskContext<ProvisionAccountDag>,
    Input(input): Input<RootInput>,
) -> TaskResult<DbOutput> {
    // Task decides how to handle each trigger type
    let account_id = if let Some(create) = input._trigger_create_account {
        create.account_id
    } else if let Some(import) = input._trigger_import_account {
        import.account_id
    } else {
        unreachable!("one trigger must be present")
    };
    // ...
}
```

**Naming convention:** `_trigger_{snake_case_trigger_name}`

**Non-root task input:**
```json
{
  "create_database": { ... },  // Output from dep
  "setup_network": { ... }     // Output from dep
}
```

---

### 4. Schema Derived from Output Type ✅

**Decision:** Remove manual `output_schema = { ... }` DSL. Schema is derived from output type.

**Before (current macro):**
```rust
#[task(
    dag = MyDag,
    output_schema = { db_url: string, port: number },  // Manual DSL - can drift
    idempotent = true
)]
async fn create_database(ctx: &MyDag, events: EventSender) -> TaskResult {
    Ok(json!({ "db_url": "...", "port": 5432 }))  // Untyped Value
}
```

**After (new macro):**
```rust
#[derive(Serialize, TaskOutput)]  // Schema derived via proc macro
struct DbOutput {
    db_url: String,
    port: u32,
}

#[task(dag = MyDag, idempotent = true)]
async fn create_database(
    ctx: TaskContext<MyDag>,
    Dep(cloud): Dep<CloudProvider>,
) -> TaskResult<DbOutput> {  // Typed output
    Ok(DbOutput { db_url: "...", port: 5432 })
}
```

**`#[derive(TaskOutput)]` generates:**
- `OutputSchema` from struct fields
- Mapping: `String` → `string`, `u32/i32/f64` → `number`, `bool` → `boolean`
- `Vec<T>` → `[T]`, `Option<T>` → optional field
- Nested structs → nested objects

**Rationale:**
- Single source of truth (Rust type)
- Compile-time type safety
- Schema and output can't drift
- Removes redundant DSL

---

### 5. Input Deserialization Errors - Adapt Existing Logic ✅

**Decision:** Adapt existing `validate_result_schemas()` pattern for input validation.

**Current logic (already implemented):**
```rust
// scheduler/orchestration.rs

// 1. Validate completed tasks exist in new DAG version
validate_compatibility(&task_states, &dag, "1.0", "1.5")?;
// Returns: Err(SchedulerError::IncompatibleVersion)

// 2. Validate completed results match current output schema
validate_result_schemas(&task_states, &dag)?;
// Returns: Err(SchedulerError::IncompatibleResultSchema)

// 3. Or get tasks to re-run instead of failing
let mismatched = get_schema_mismatch_tasks(&task_states, &dag);
// Used when: dag.rerun_on_schema_mismatch = true
```

**Extended for Input<T>:**

The same validation applies to input schemas. Before executing a task:
1. Assemble input JSON from dependency outputs
2. Validate against `Input<T>` schema (derived from type)
3. If mismatch: fail with `IncompatibleInputSchema` or mark deps for re-run

```rust
// New validation function
fn validate_input_schemas(task_states: &[TaskState], dag: &Dag) -> Result<(), SchedulerError> {
    for task in dag.tasks.values() {
        if let Some(input_schema) = &task.input_schema {
            let input_json = assemble_input_for_task(task, task_states);
            input_schema.validate(&input_json).map_err(|e| {
                SchedulerError::incompatible_input_schema(&task.name, e.to_string())
            })?;
        }
    }
    Ok(())
}
```

**Error handling options (configured per DAG):**

| Mode | Behavior |
|------|----------|
| `rerun_on_schema_mismatch = false` | Fail with `IncompatibleInputSchema` error |
| `rerun_on_schema_mismatch = true` | Mark upstream tasks for re-run |

**Rationale:**
- Consistent with existing output schema validation
- Validation happens at resume time (before execution)
- Clear error messages with task name and schema path
- Option to auto-recover by re-running affected tasks

---

## Complete Workflow

This section documents the full type definitions and runtime execution flow.

### Part 1: Type Definitions (Compile-Time)

```rust
// ============================================================
// TRIGGER TYPES
// ============================================================

/// External request (from HTTP, Kafka, etc.)
#[derive(Deserialize)]
struct CreateAccountRequest {
    name: String,
    region: String,
}

/// Trigger output (fed to root tasks)
#[derive(Serialize, TriggerOutput)]
struct CreateAccountOutput {
    account_id: Uuid,
    name: String,
    region: String,
}

/// Trigger implementation
struct CreateAccountTrigger;

impl Trigger for CreateAccountTrigger {
    type Input = CreateAccountRequest;
    type Output = CreateAccountOutput;

    async fn execute(
        input: CreateAccountRequest,
        _ctx: TriggerContext,
    ) -> Result<CreateAccountOutput, TriggerError> {
        Ok(CreateAccountOutput {
            account_id: Uuid::now_v7(),
            name: input.name,
            region: input.region,
        })
    }
}

// ============================================================
// DAG DEFINITION
// ============================================================

/// DAG context (shared across all tasks)
#[dag(triggers = [CreateAccountTrigger])]
struct ProvisionAccountDag {
    tenant_id: TenantId,
}

// ============================================================
// TASK A: ROOT TASK (receives trigger output)
// ============================================================

/// Task A output type
#[derive(Serialize, TaskOutput)]
struct DbOutput {
    db_url: String,
    port: u32,
}

/// Task A input (from trigger)
#[derive(Deserialize)]
struct CreateDbInput {
    _trigger_create_account: Option<CreateAccountOutput>,
}

#[task(dag = ProvisionAccountDag, idempotent = true)]
async fn create_database(
    ctx: TaskContext<ProvisionAccountDag>,
    Input(input): Input<CreateDbInput>,
    Dep(cloud): Dep<CloudProvider>,
) -> TaskResult<DbOutput> {
    let trigger = input._trigger_create_account.unwrap();
    let db = cloud.create_db(&trigger.region).await?;
    Ok(DbOutput {
        db_url: db.connection_string,
        port: db.port,
    })
}

// ============================================================
// TASK B: DEPENDS ON TASK A
// ============================================================

/// Task B output type
#[derive(Serialize, TaskOutput)]
struct MigrationOutput {
    tables_created: u32,
    success: bool,
}

/// Task B input (from task A)
#[derive(Deserialize)]
struct RunMigrationsInput {
    create_database: DbOutput,  // Field name = task name
}

#[task(dag = ProvisionAccountDag, depends_on = [create_database], idempotent = true)]
async fn run_migrations(
    ctx: TaskContext<ProvisionAccountDag>,
    Input(input): Input<RunMigrationsInput>,
    Dep(migrator): Dep<Migrator>,
) -> TaskResult<MigrationOutput> {
    let db = &input.create_database;
    let result = migrator.run(&db.db_url).await?;
    Ok(MigrationOutput {
        tables_created: result.count,
        success: true,
    })
}

// ============================================================
// TASK C: DEPENDS ON TASK A AND B
// ============================================================

/// Task C output type
#[derive(Serialize, TaskOutput)]
struct SetupCompleteOutput {
    ready: bool,
}

/// Task C input (from tasks A and B)
#[derive(Deserialize)]
struct FinalizeInput {
    create_database: DbOutput,
    run_migrations: MigrationOutput,
}

#[task(dag = ProvisionAccountDag, depends_on = [create_database, run_migrations], idempotent = true)]
async fn finalize_setup(
    ctx: TaskContext<ProvisionAccountDag>,
    Input(input): Input<FinalizeInput>,
) -> TaskResult<SetupCompleteOutput> {
    // Access outputs from both dependencies
    let _db_url = &input.create_database.db_url;
    let _tables = input.run_migrations.tables_created;
    Ok(SetupCompleteOutput { ready: true })
}
```

### Part 2: Runtime Execution Flow

```
┌─────────────────────────────────────────────────────────────────────┐
│ STEP 1: HTTP Request                                                │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│   POST /accounts                                                    │
│   Content-Type: application/json                                    │
│                                                                     │
│   { "name": "Acme Corp", "region": "us-east-1" }                   │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────┐
│ STEP 2: Dispatcher                                                  │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│   // Application endpoint                                           │
│   async fn create_account(                                          │
│       State(dispatcher): State<Dispatcher>,                         │
│       Json(req): Json<CreateAccountRequest>,                        │
│   ) -> Result<Json<ExecutionId>, ApiError> {                       │
│       let id = dispatcher                                           │
│           .dispatch::<CreateAccountTrigger>("provision_account", req)│
│           .await?;                                                  │
│       Ok(Json(id))                                                  │
│   }                                                                 │
│                                                                     │
│   Sends TriggerEvent to scheduler channel                           │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────┐
│ STEP 3: Scheduler receives trigger, executes Trigger::execute()     │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│   Input:  CreateAccountRequest { name: "Acme Corp", region: "..." } │
│                                                                     │
│   Trigger::execute() runs...                                        │
│                                                                     │
│   Output: CreateAccountOutput {                                     │
│       account_id: "550e8400-e29b-41d4-a716-446655440000",          │
│       name: "Acme Corp",                                            │
│       region: "us-east-1"                                           │
│   }                                                                 │
│                                                                     │
│   Stored as JSON, execution starts                                  │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────┐
│ STEP 4: Root Task (create_database) executes                        │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│   Input JSON assembled:                                             │
│   {                                                                 │
│     "_trigger_create_account": {                                    │
│       "account_id": "550e8400-...",                                │
│       "name": "Acme Corp",                                          │
│       "region": "us-east-1"                                         │
│     },                                                              │
│     "_dag": { "tenant_id": "tenant-123" },                         │
│     "_ctx": { "execution_id": "...", "attempt": 1 }                │
│   }                                                                 │
│                                                                     │
│   Deserialized to: CreateDbInput {                                  │
│       _trigger_create_account: Some(CreateAccountOutput { ... })    │
│   }                                                                 │
│                                                                     │
│   Task executes...                                                  │
│                                                                     │
│   Output: DbOutput { db_url: "postgres://...", port: 5432 }        │
│                                                                     │
│   Serialized and stored under task name "create_database"           │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────┐
│ STEP 5: Dependent Task (run_migrations) executes                    │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│   Input JSON assembled from completed dependencies:                 │
│   {                                                                 │
│     "create_database": {                                            │
│       "db_url": "postgres://...",                                  │
│       "port": 5432                                                  │
│     }                                                               │
│   }                                                                 │
│                                                                     │
│   Deserialized to: RunMigrationsInput {                            │
│       create_database: DbOutput { db_url: "...", port: 5432 }      │
│   }                                                                 │
│                                                                     │
│   Task executes...                                                  │
│                                                                     │
│   Output: MigrationOutput { tables_created: 10, success: true }    │
│                                                                     │
│   Serialized and stored under task name "run_migrations"            │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────┐
│ STEP 6: Final Task (finalize_setup) executes                        │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│   Input JSON assembled from ALL dependencies:                       │
│   {                                                                 │
│     "create_database": {                                            │
│       "db_url": "postgres://...",                                  │
│       "port": 5432                                                  │
│     },                                                              │
│     "run_migrations": {                                             │
│       "tables_created": 10,                                         │
│       "success": true                                               │
│     }                                                               │
│   }                                                                 │
│                                                                     │
│   Deserialized to: FinalizeInput {                                 │
│       create_database: DbOutput { ... },                           │
│       run_migrations: MigrationOutput { ... }                      │
│   }                                                                 │
│                                                                     │
│   Task executes...                                                  │
│                                                                     │
│   Output: SetupCompleteOutput { ready: true }                      │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────┐
│ STEP 7: DAG Complete                                                │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│   All outputs stored:                                               │
│   {                                                                 │
│     "create_database": { "db_url": "...", "port": 5432 },         │
│     "run_migrations": { "tables_created": 10, "success": true },   │
│     "finalize_setup": { "ready": true }                            │
│   }                                                                 │
│                                                                     │
│   DagCompleted event emitted                                        │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### Part 3: Type Conversion Summary

| Stage | Type | Serialization |
|-------|------|---------------|
| HTTP Request | `CreateAccountRequest` | JSON → Rust (deserialize) |
| Trigger Output | `CreateAccountOutput` | Rust → JSON (serialize) |
| Root Task Input | `CreateDbInput` | JSON → Rust (deserialize) |
| Task A Output | `DbOutput` | Rust → JSON (serialize) |
| Task B Input | `RunMigrationsInput` | JSON → Rust (deserialize) |
| Task B Output | `MigrationOutput` | Rust → JSON (serialize) |
| Task C Input | `FinalizeInput` | JSON → Rust (deserialize) |
| Task C Output | `SetupCompleteOutput` | Rust → JSON (serialize) |

**Key insight:** JSON is the interchange format between tasks. Each task:
1. Receives JSON input → deserializes to `Input<T>`
2. Produces typed output → serializes to JSON
3. Output stored under task name for downstream tasks

---

## Integration with Existing Types

### TaskContext Enhancement

```rust
pub struct TaskContext<D> {
    // Existing
    execution_id: Uuid,
    dag_name: String,
    dag_version: String,
    task_name: String,
    attempt: u32,
    dag: Arc<D>,
    events: EventSender,

    // New: raw input for Input<T> extractor
    input: serde_json::Value,
}

impl<D> TaskContext<D> {
    /// Raw input from dependencies (merged JSON)
    pub fn input_raw(&self) -> &serde_json::Value {
        &self.input
    }
}
```

### TaskRegistration Changes

```rust
pub struct TaskRegistration {
    // Existing fields...

    /// Input type name for debugging/schema generation
    pub input_type: Option<&'static str>,

    /// Output type name for debugging/schema generation
    pub output_type: Option<&'static str>,
}
```

---

## Implementation Tasks

### Design Decisions (Complete)

| Task | Description | Status |
|------|-------------|--------|
| DES007-D01 | Decide merge strategy for dependency outputs | ✅ Namespaced by task name |
| DES007-D02 | Decide initial input source for root tasks | ✅ Trigger abstraction |
| DES007-D03 | Decide root task input structure | ✅ `_trigger_*`, `_dag`, `_ctx` |
| DES007-D04 | Decide schema derivation approach | ✅ Derive from output type |
| DES007-D05 | Decide input deserialization error handling | ✅ Adapt existing validation |

### Implementation Tasks

#### Core Types

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES007-01 | Define `Trigger` trait with Input/Output types | High | ✅ Done |
| DES007-02 | Define `TriggerContext` and `TriggerError` | High | ✅ Done (in DES007-01) |
| DES007-03 | Define `Dispatcher` struct with trigger channel | High | ✅ Done |
| DES007-04 | Define `TaskContext<D>` struct (replaces `&D`) | High | ✅ Done |
| DES007-05 | Define `Input<T>` extractor with `FromTaskContext` trait | High | ✅ Done |
| DES007-06 | Define `TaskResult<T>` type alias | High | ✅ Done |

#### Dispatch Transport

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES007-24 | Define `DispatchTransport` trait | High | ✅ Done |
| DES007-25 | Implement `ChannelDispatch` transport | High | ✅ Done |
| DES007-26 | Make `Dispatcher` generic over `DispatchTransport` | High | ✅ Done |
| DES007-27 | Implement `GrpcDispatch` transport (future) | Low | 📋 Planning |

#### Trigger Receiver

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES007-28 | Define `TriggerReceiver` trait | High | ✅ Done |
| DES007-29 | Implement `NoTriggerReceiver` (default) | High | ✅ Done |
| DES007-30 | Implement `ChannelTriggerReceiver` | High | ✅ Done |
| DES007-31 | Make `Scheduler` generic over `TriggerReceiver` | High | ✅ Done |
| DES007-32 | Implement `GrpcTriggerReceiver` (future) | Low | 📋 Planning |

#### Dependency Injection

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES007-07 | Define `FromDeps<S>` trait (Axum-style) | High | ✅ Done |
| DES007-08 | Define `Dep<T>` extractor | High | ✅ Done |
| DES007-09 | Implement `FromDeps` for common types | Medium | ✅ Done |

#### Proc Macros

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES007-10 | Create `#[derive(TaskOutput)]` macro for schema derivation | High | ✅ Done |
| DES007-11 | Create `#[derive(TriggerOutput)]` macro | High | ✅ Done |
| DES007-12 | Update `#[task]` macro for new signature | High | ✅ Done |
| DES007-13 | Update `#[dag]` macro with `triggers = [...]` | High | ✅ Done |
| DES007-14 | Remove `output_schema = {...}` DSL support | Medium | ✅ Done |

#### Scheduler Integration

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES007-15 | Add trigger receiver to Scheduler | High | ✅ Done |
| DES007-16 | Implement trigger → DAG matching | High | ✅ Done |
| DES007-17 | Implement input assembly from dependency outputs | High | ✅ Done |
| DES007-18 | Add `validate_input_schemas()` function | High | ✅ Done |

#### Tests

| Task | Description | Priority | Status |
|------|-------------|----------|--------|
| DES007-19 | Unit tests for `Input<T>` extractor | High | ✅ Done |
| DES007-20 | Unit tests for `Dep<T>` extractor | High | ✅ Done |
| DES007-21 | Unit tests for trigger dispatch | High | ✅ Done |
| DES007-22 | Integration tests with full DAG flow | High | ✅ Done |
| DES007-23 | Schema validation tests | Medium | ✅ Done |

---

## Examples

### Complete Task Example

```rust
#[derive(Deserialize)]
struct MigrationInput {
    db_url: String,
    schema_version: u32,
}

#[derive(Serialize)]
struct MigrationOutput {
    tables_created: u32,
    success: bool,
}

#[task(depends_on = [create_database])]
async fn run_migrations(
    ctx: TaskContext<ProvisionDag>,
    Input(input): Input<MigrationInput>,
    Dep(migrator): Dep<Migrator>,
) -> TaskResult<MigrationOutput> {
    let result = migrator.run(&input.db_url, input.schema_version).await?;

    Ok(MigrationOutput {
        tables_created: result.tables,
        success: true,
    })
}
```

### Root Task (No Dependencies)

```rust
#[derive(Serialize)]
struct DbConfig {
    db_url: String,
    port: u32,
}

#[task]
async fn create_database(
    ctx: TaskContext<ProvisionDag>,
    Dep(cloud): Dep<CloudProvider>,
) -> TaskResult<DbConfig> {
    // No Input<T> - this is a root task
    // Gets config from DAG context instead
    let db = cloud.create_db(&ctx.dag().tenant_id).await?;

    Ok(DbConfig {
        db_url: db.connection_string,
        port: db.port,
    })
}
```

---

## Future Considerations

### Self-Contained Background Triggers

Some triggers are self-contained - they run their own background listener that generates events (e.g., Kafka consumer, WebSocket listener, file watcher). Rather than the application managing these listeners, the scheduler could manage them.

**Concept:**
```rust
/// Marker trait for triggers that run as background services.
trait BackgroundTrigger: Trigger {
    /// Run the background listener, dispatching events to the channel.
    async fn run(self, dispatcher: Dispatcher, deps: Self::Deps) -> Result<(), TriggerError>;
}

/// Kafka trigger that manages its own consumer
struct KafkaPaymentTrigger {
    topic: String,
    group_id: String,
}

impl Trigger for KafkaPaymentTrigger {
    type Input = PaymentEvent;
    type Output = PaymentContext;

    async fn execute(input: PaymentEvent, ctx: TriggerContext) -> Result<PaymentContext, TriggerError> {
        // Transform payment event
    }
}

impl BackgroundTrigger for KafkaPaymentTrigger {
    type Deps = KafkaClient;  // Injected via FromDeps

    async fn run(self, dispatcher: Dispatcher, Dep(kafka): Dep<KafkaClient>) -> Result<(), TriggerError> {
        let consumer = kafka.consumer(&self.topic, &self.group_id).await?;
        while let Some(msg) = consumer.next().await {
            let event: PaymentEvent = serde_json::from_slice(&msg.payload)?;
            dispatcher.dispatch::<Self>(event).await?;
        }
        Ok(())
    }
}
```

**Scheduler manages background triggers:**
```rust
// DAG registers background trigger
#[dag(background_triggers = [KafkaPaymentTrigger::new("payments", "processor")])]
struct ProcessPaymentDag { ... }

// Scheduler spawns background listeners at startup
impl Scheduler {
    async fn start(&self) {
        for trigger in self.background_triggers() {
            let deps = trigger.resolve_deps(&self.state).await?;
            tokio::spawn(trigger.run(self.dispatcher.clone(), deps));
        }
        self.run_main_loop().await;
    }
}
```

**Benefits:**
- Scheduler has full visibility into all event sources
- DI pattern (FromDeps) provides dependencies to background triggers
- Unified lifecycle management (start/stop with scheduler)

**Deferred:** This is a future enhancement. For now, application manages external listeners and dispatches via `Dispatcher`.
