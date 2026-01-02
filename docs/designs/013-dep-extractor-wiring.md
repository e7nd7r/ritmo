---
title: "DES-013: Wire Dep<T> Extractors from DAG to Worker"
date: 2025-12-19
status: completed
iteration: 2
author: Pergamini Team
tags: [design, orchestrator, extractors, dependency-injection, worker]
priority: high
epic: EPIC-004
feature: EPIC004-F2
related_adrs: [ADR-003]
related_designs: [DES-007, DES-012]
changelog:
  - 2025-01-02 (v2): Added epic/feature fields, updated Implementation Checklist nomenclature
  - 2025-12-23 (v1.2): Implementation complete (PR #149, #156, #157)
  - 2025-12-21 (v1.1): Design approved
  - 2025-12-19 (v1): Initial design
---

# DES-013: Wire Dep<T> Extractors from DAG to Worker

## Overview

This document describes how to complete the `Dep<T>` infrastructure dependency injection feature. The runtime types exist (`FromDeps<S>`, `Dep<T>`) and the macro parses `Dep<T>` parameters, but the wiring is incomplete—the factory doesn't generate extraction code and worker state isn't passed through the execution pipeline.

**Goal:** Enable Axum-style dependency injection for infrastructure dependencies in task functions:

```rust
#[task(dag = ProvisionDag)]
async fn create_database(
    ctx: TaskContext<ProvisionDag>,
    Dep(cloud): Dep<CloudProvider>,
    Dep(db): Dep<DbPool>,
) -> TaskResult<DbOutput> {
    // cloud and db extracted from worker state
    cloud.create_instance(...).await
}
```

---

## Current State

### What Exists

| Component | Location | Status |
|-----------|----------|--------|
| `FromDeps<S>` trait | `extractors.rs:163` | ✅ Complete |
| `Dep<T>` extractor | `extractors.rs:229` | ✅ Complete |
| Unit tests for `Dep<T>` | `extractors.rs:912-1588` | ✅ Complete |
| Macro parses `Dep<T>` params | `task.rs:75-77` | ✅ Parsed |
| `dep_extractors` field | `task.rs:23-24` | ❌ Has `#[allow(dead_code)]` |
| Factory generates Dep extraction | `task.rs:709-776` | ❌ Not implemented |
| `ExecutionContext.worker_state` | `task_registry.rs:34` | ❌ Missing field |
| `Worker.state` | `worker/execution.rs:127` | ❌ Missing field |

### The Gap

The macro parses `Dep<T>` parameters but doesn't generate extraction code:

```rust
// task.rs:23-24 - Parsed but unused
#[allow(dead_code)]
dep_extractors: Vec<ExtractorParam>,
```

The generated factory only handles `Input<T>`:

```rust
// task.rs:717-731 - Only Input<T> extraction generated
let input_extractions: Vec<TokenStream> = params
    .input_extractors
    .iter()
    .map(|extractor| { /* ... */ })
    .collect();
```

---

## Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                              Worker                                      │
│  ┌─────────┐  ┌──────────┐  ┌─────────────────────────────────────────┐ │
│  │transport│  │ registry │  │ state: Arc<dyn Any + Send + Sync>      │ │
│  └─────────┘  └──────────┘  │   (ProvisionWorkerState, etc.)         │ │
│                             └─────────────────────────────────────────┘ │
│                                            │                             │
│                                            ▼                             │
│                              ┌─────────────────────────┐                │
│                              │    ExecutionContext     │                │
│                              │  + worker_state: Option │                │
│                              └────────────┬────────────┘                │
│                                           │                             │
│                                           ▼                             │
│                              ┌─────────────────────────┐                │
│                              │   Task Factory (macro)  │                │
│                              │                         │                │
│                              │  1. Downcast DAG ctx    │                │
│                              │  2. Downcast state      │                │
│                              │  3. Extract Dep<T>s     │                │
│                              │  4. Extract Input<T>s   │                │
│                              │  5. Call user function  │                │
│                              └─────────────────────────┘                │
└─────────────────────────────────────────────────────────────────────────┘
```

### Type Flow

```
Worker<T, S>  ───┐
    │            │
    │ state: S   │  (concrete type known at Worker creation)
    │            │
    ▼            ▼
ExecutionContext { worker_state: Arc<dyn Any> }  (type-erased)
    │
    ▼
Task Factory  ───┐
    │            │
    │ downcast   │  (state type from #[dag(state = S)])
    │            │
    ▼            ▼
Dep<T>::from_deps(&state)  (S: AsRef<T>)
```

---

## Implementation Plan

### Phase 1: Add `state` attribute to `#[dag]` macro

**File:** `libs/orchestrator-macros/src/dag.rs`

Add optional `state` attribute to specify the worker state type:

```rust
#[dag(name = "provision", version = "1.0", state = ProvisionWorkerState)]
struct ProvisionDag {
    tenant_id: String,
}
```

**Changes to `DagArgs`:**

```rust
pub struct DagArgs {
    // ... existing fields ...
    /// Worker state type for Dep<T> extraction.
    /// If specified, tasks can use Dep<T> parameters.
    pub state: Option<Path>,
}
```

**Storage:** The state type needs to be associated with the DAG for later use by task macros. Options:

1. **Compile-time trait** (preferred): Generate a trait impl that tasks can query
   ```rust
   pub trait DagStateType {
       type State;
   }
   impl DagStateType for ProvisionDag {
       type State = ProvisionWorkerState;
   }
   ```

2. **TypeId at runtime**: Store TypeId for runtime matching

### Phase 2: Add `worker_state` to `ExecutionContext`

**File:** `libs/orchestrator/src/task_registry.rs`

```rust
pub struct ExecutionContext {
    // ... existing fields ...

    /// Worker state for infrastructure dependency injection.
    ///
    /// Contains the worker's state (database pools, cloud providers, etc.)
    /// type-erased as `Arc<dyn Any>`. Task factories downcast to the
    /// concrete type declared in `#[dag(state = T)]`.
    pub worker_state: Option<Arc<dyn Any + Send + Sync>>,
}
```

### Phase 3: Add state to `Worker`

**File:** `libs/orchestrator/src/worker/execution.rs`

```rust
pub struct Worker<T: ClientTransport, S = ()> {
    transport: T,
    registry: Arc<DagRegistry>,
    config: WorkerConfig,
    /// Infrastructure state for Dep<T> extraction.
    state: Option<Arc<S>>,
}

impl<T: ClientTransport> Worker<T, ()> {
    /// Create worker without state (no Dep<T> support).
    pub fn new(transport: T, registry: Arc<DagRegistry>) -> Self { ... }
}

impl<T: ClientTransport, S: Send + Sync + 'static> Worker<T, S> {
    /// Create worker with state for Dep<T> extraction.
    pub fn with_state(transport: T, registry: Arc<DagRegistry>, state: S) -> Self {
        Self {
            transport,
            registry,
            config: WorkerConfig::default(),
            state: Some(Arc::new(state)),
        }
    }
}
```

Update `handle_executing` to pass state:

```rust
let execution_ctx = ExecutionContext {
    // ... existing fields ...
    worker_state: self.state.clone().map(|s| s as Arc<dyn Any + Send + Sync>),
};
```

### Phase 4: Update `#[task]` macro factory generation

**File:** `libs/orchestrator-macros/src/task.rs`

Generate `Dep<T>` extraction code in `generate_new_style_factory`:

```rust
fn generate_new_style_factory(
    params: &ParsedTaskParams,
    fn_name: &syn::Ident,
    task_name: &str,
) -> TokenStream {
    let dag_type = &params.dag_type;

    // Generate Input<T> extractions (existing)
    let input_extractions = /* ... existing code ... */;

    // Generate Dep<T> extractions (new)
    let dep_extractions: Vec<TokenStream> = params
        .dep_extractors
        .iter()
        .map(|extractor| {
            let binding = &extractor.binding;
            let inner_type = &extractor.inner_type;
            quote! {
                let #binding = {
                    // Get state type from DAG trait (compile error if DAG has no state)
                    type __StateType = <#dag_type as pergamini_orchestrator::HasWorkerState>::State;

                    // Get worker state from execution context
                    let __state_any = __exec_ctx.worker_state
                        .as_ref()
                        .expect(concat!(
                            "Task '", #task_name, "' uses Dep<", stringify!(#inner_type),
                            "> but worker has no state. Create worker with Worker::with_state()."
                        ));

                    // Downcast to concrete state type
                    let __state = __state_any
                        .downcast_ref::<__StateType>()
                        .expect(concat!(
                            "Worker state type mismatch for task '", #task_name,
                            "'. Expected ", stringify!(__StateType)
                        ));

                    // Extract the dependency
                    <pergamini_orchestrator::Dep<#inner_type>
                        as pergamini_orchestrator::FromDeps<__StateType>>::from_deps(__state)
                        .await?
                        .into_inner()
                };
            }
        })
        .collect();

    // Build function call with both Input and Dep args
    let fn_args: Vec<TokenStream> = std::iter::once(quote! { __ctx })
        .chain(params.input_extractors.iter().map(|e| { /* ... */ }))
        .chain(params.dep_extractors.iter().map(|e| {
            let binding = &e.binding;
            let inner_type = &e.inner_type;
            quote! { pergamini_orchestrator::Dep::<#inner_type>(#binding) }
        }))
        .collect();

    quote! {
        |__exec_ctx: pergamini_orchestrator::ExecutionContext,
         __dag_any: std::sync::Arc<dyn std::any::Any + Send + Sync>|
            -> futures::future::BoxFuture<'static, pergamini_orchestrator::TaskResult<serde_json::Value>> {
            Box::pin(async move {
                // Downcast DAG context
                let __dag = __dag_any.downcast::<#dag_type>()
                    .expect(concat!("Invalid DAG context type for task ", #task_name));

                // Create TaskContext
                let __ctx = pergamini_orchestrator::TaskContext::new(/* ... */);

                // Extract Dep<T> parameters (new)
                #(#dep_extractions)*

                // Extract Input<T> parameters
                #(#input_extractions)*

                // Call task function
                let __result = #fn_name(#(#fn_args),*).await?;

                Ok(serde_json::to_value(__result).expect("serialization failed"))
            })
        }
    }
}
```

### Phase 5: Update `#[rollback_task]` macro

**File:** `libs/orchestrator-macros/src/rollback_task.rs`

Apply same changes as Phase 4 for rollback task factories.

### Phase 6: Add `HasWorkerState` trait

**File:** `libs/orchestrator/src/lib.rs`

```rust
/// Trait to associate a DAG with its worker state type.
///
/// Generated by `#[dag(state = T)]` macro. Enables `#[task]` to know
/// what type to downcast worker state to for `Dep<T>` extraction.
///
/// Only DAGs that declare a state type implement this trait.
/// Tasks using `Dep<T>` require this trait bound at compile time.
pub trait HasWorkerState {
    /// The worker state type for this DAG.
    type State: Send + Sync + 'static;
}
```

**Generated by `#[dag(state = T)]`:**

```rust
#[dag(name = "provision", state = ProvisionWorkerState)]
struct ProvisionDag { ... }

// Macro generates:
impl HasWorkerState for ProvisionDag {
    type State = ProvisionWorkerState;
}
```

**Compile-time enforcement:**

The `#[task]` macro only generates `HasWorkerState` trait usage when the task has `Dep<T>` parameters:

```rust
// Task WITHOUT Dep<T> - no trait bound, works with any DAG
#[task(dag = SimpleDag)]
async fn simple_task(ctx: TaskContext<SimpleDag>) -> TaskResult<()> { ... }
// ✅ Compiles even if SimpleDag has no state

// Task WITH Dep<T> - requires HasWorkerState bound
#[task(dag = SimpleDag)]
async fn needs_deps(ctx: TaskContext<SimpleDag>, Dep(db): Dep<DbPool>) { ... }
// ❌ Compile error: "the trait bound `SimpleDag: HasWorkerState` is not satisfied"
// Fix: Add `state = StateType` to #[dag] attribute
```

This provides clear compile-time errors when state is missing, without requiring nightly Rust.

### Phase 7: Add `#[derive(FromDeps)]` macro

**File:** `libs/orchestrator-macros/src/from_deps.rs`

Add a derive macro (similar to Axum's `FromRef`) that auto-generates `AsRef<T>` implementations
for each field in the worker state struct:

```rust
use pergamini_orchestrator::FromDeps;

#[derive(Clone, FromDeps)]
struct ProvisionWorkerState {
    db: DbPool,
    cloud: CloudProvider,
}
```

**Generated code:**

```rust
impl AsRef<DbPool> for ProvisionWorkerState {
    fn as_ref(&self) -> &DbPool {
        &self.db
    }
}

impl AsRef<CloudProvider> for ProvisionWorkerState {
    fn as_ref(&self) -> &CloudProvider {
        &self.cloud
    }
}
```

**Implementation:**

```rust
// libs/orchestrator-macros/src/from_deps.rs

use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, DeriveInput, Data, Fields};

pub fn expand_from_deps(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;
    let generics = &input.generics;
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();

    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => &fields.named,
            _ => panic!("FromDeps only supports structs with named fields"),
        },
        _ => panic!("FromDeps only supports structs"),
    };

    let impls = fields.iter().map(|field| {
        let field_name = field.ident.as_ref().unwrap();
        let field_type = &field.ty;

        quote! {
            impl #impl_generics AsRef<#field_type> for #name #ty_generics #where_clause {
                fn as_ref(&self) -> &#field_type {
                    &self.#field_name
                }
            }
        }
    });

    let expanded = quote! {
        #(#impls)*
    };

    TokenStream::from(expanded)
}
```

**Export in lib.rs:**

```rust
// libs/orchestrator-macros/src/lib.rs
mod from_deps;

#[proc_macro_derive(FromDeps)]
pub fn derive_from_deps(input: TokenStream) -> TokenStream {
    from_deps::expand_from_deps(input)
}
```

---

## Error Handling

### Compile-Time Errors

| Scenario | Error Message |
|----------|---------------|
| Task uses `Dep<T>` but DAG has no `state` | `the trait bound 'MyDag: HasWorkerState' is not satisfied` |
| State type doesn't impl `AsRef<T>` | `the trait bound 'MyState: AsRef<DbPool>' is not satisfied` (add `#[derive(FromDeps)]` or impl manually) |

### Runtime Errors

| Scenario | Error Message |
|----------|---------------|
| Worker created without state but task needs it | `"Task 'X' requires worker state but none provided. Use Worker::with_state()."` |
| State type mismatch | `"Worker state type mismatch for task 'X'. Expected MyState."` |

---

## Example Usage

### Worker State Definition

**With `#[derive(FromDeps)]` (recommended):**

```rust
use std::sync::Arc;
use pergamini_orchestrator::FromDeps;

#[derive(Clone)]
struct DbPool(Arc<PoolInner>);

#[derive(Clone)]
struct CloudProvider(Arc<CloudInner>);

// FromDeps generates AsRef<T> for each field
#[derive(Clone, FromDeps)]
struct ProvisionWorkerState {
    db: DbPool,
    cloud: CloudProvider,
}
```

**Without macro (manual `AsRef` implementations):**

```rust
use std::sync::Arc;

#[derive(Clone)]
struct DbPool(Arc<PoolInner>);

#[derive(Clone)]
struct CloudProvider(Arc<CloudInner>);

#[derive(Clone)]
struct ProvisionWorkerState {
    db: DbPool,
    cloud: CloudProvider,
}

impl AsRef<DbPool> for ProvisionWorkerState {
    fn as_ref(&self) -> &DbPool { &self.db }
}

impl AsRef<CloudProvider> for ProvisionWorkerState {
    fn as_ref(&self) -> &CloudProvider { &self.cloud }
}
```

### DAG Declaration

```rust
#[dag(name = "provision", version = "1.0", state = ProvisionWorkerState)]
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProvisionDag {
    tenant_id: String,
}
```

### Task Using Dependencies

```rust
#[task(dag = ProvisionDag)]
async fn create_database(
    ctx: TaskContext<ProvisionDag>,
    Dep(cloud): Dep<CloudProvider>,
    Dep(db): Dep<DbPool>,
) -> TaskResult<DbOutput> {
    let instance = cloud.create_instance(&ctx.dag().tenant_id).await?;
    let conn = db.connect().await?;
    // ...
    Ok(DbOutput { url: instance.url })
}
```

### Worker Setup

```rust
let state = ProvisionWorkerState {
    db: DbPool::new(pool_config),
    cloud: CloudProvider::new(cloud_config),
};

let worker = Worker::with_state(transport, registry, state);
worker.run().await?;
```

### Manual API (Without Macros)

For users who prefer not to use macros, or need more control, the same functionality
is available through the programmatic API. The `state` attribute on `#[dag]` is just
compile-time information for code generation—at runtime, state flows through
`ExecutionContext.worker_state`.

```rust
use std::sync::Arc;
use pergamini_orchestrator::{
    Dag, TaskDefinition, ExecutionContext, TaskResult, RetryConfig,
};
use futures::future::BoxFuture;
use serde_json::json;

// 1. Define worker state (same as macro version)
struct MyWorkerState {
    db: DbPool,
    cloud: CloudProvider,
}

impl AsRef<DbPool> for MyWorkerState {
    fn as_ref(&self) -> &DbPool { &self.db }
}

impl AsRef<CloudProvider> for MyWorkerState {
    fn as_ref(&self) -> &CloudProvider { &self.cloud }
}

// 2. Define DAG context struct (no macro needed)
#[derive(Clone)]
struct ProvisionDag {
    tenant_id: String,
}

// 3. Write factory function with manual extraction
fn create_database_factory(
    exec_ctx: ExecutionContext,
    dag_any: Arc<dyn std::any::Any + Send + Sync>,
) -> BoxFuture<'static, TaskResult<serde_json::Value>> {
    Box::pin(async move {
        // Downcast DAG context
        let dag = dag_any
            .downcast_ref::<ProvisionDag>()
            .expect("wrong dag type");

        // Extract worker state (manual downcast)
        let state = exec_ctx.worker_state
            .as_ref()
            .expect("task requires worker state")
            .downcast_ref::<MyWorkerState>()
            .expect("wrong state type");

        // Extract dependencies via AsRef
        let cloud: CloudProvider = state.as_ref::<CloudProvider>().clone();
        let db: DbPool = state.as_ref::<DbPool>().clone();

        // Execute task logic
        let instance = cloud.create_instance(&dag.tenant_id).await?;
        let _conn = db.connect().await?;

        Ok(json!({ "url": instance.url }))
    })
}

// 4. Build DAG programmatically
fn build_provision_dag(ctx: ProvisionDag) -> Dag {
    let dag_context = Arc::new(ctx);

    let mut dag = Dag::new("provision").with_version("1.0");

    dag.add_task(TaskDefinition::new(
        "create_database",
        dag_context.clone(),
        json!({}),
        RetryConfig::default(),
        None,  // no rollback
        create_database_factory,
    ));

    dag
}

// 5. Create worker with state (same as macro version)
let state = MyWorkerState {
    db: DbPool::new(config),
    cloud: CloudProvider::new(config),
};

let worker = Worker::with_state(transport, registry, state);
worker.run().await?;
```

**Key differences from macro API:**
- No `#[dag(state = T)]` attribute needed—you write the downcast yourself
- Factory function explicitly handles `ExecutionContext.worker_state`
- Same `Worker::with_state()` call—state flows the same way at runtime
- Multiple DAGs can share the same state type without any declaration

---

## Testing Strategy

### Unit Tests

| Test | Location | Description |
|------|----------|-------------|
| `test_dag_state_attribute_parsing` | `dag.rs` | Verify `state = T` is parsed correctly |
| `test_dep_extraction_code_generation` | `task.rs` | Verify generated extraction code |
| `test_execution_context_with_state` | `task_registry.rs` | Verify state field works |
| `test_worker_with_state` | `worker/execution.rs` | Verify state is passed through |

### Integration Tests

| Test | File | Description |
|------|------|-------------|
| `test_dep_extraction_integration` | `tests/dep_extraction.rs` | Full flow with real state |
| `test_multiple_deps_same_task` | `tests/dep_extraction.rs` | Task with multiple `Dep<T>` params |
| `test_mixed_input_and_deps` | `tests/dep_extraction.rs` | Task with both `Input<T>` and `Dep<T>` |
| `test_worker_without_state_error` | `tests/dep_extraction.rs` | Verify runtime error message |

### Example Integration Test

```rust
#[tokio::test]
async fn test_dep_extraction_full_flow() {
    // Setup mock infrastructure
    let db = MockDbPool::new();
    let cloud = MockCloudProvider::new();

    let state = TestWorkerState { db, cloud };

    // Create worker with state
    let worker = Worker::with_state(transport, registry, state);

    // Execute task that uses Dep<T>
    let result = worker.run_once(
        "test_dag",
        "create_database",
        execution_id,
        task_id,
        json!({}),
    ).await;

    // Verify dependencies were used
    assert!(result.is_ok());
    assert!(cloud.was_called());
}
```

---

## Migration

### Backward Compatibility

- Workers without state continue to work for tasks without `Dep<T>`
- DAGs without `state` attribute work as before
- Only tasks using `Dep<T>` require the new infrastructure

### Migration Steps

1. Define worker state type with `AsRef<T>` impls
2. Add `state = StateType` to `#[dag]` attribute
3. Create worker with `Worker::with_state()`
4. Add `Dep<T>` parameters to task functions

---

## Implementation Checklist

**Epic:** [EPIC-004] Task Model
**Feature:** [EPIC004-F2] Dep<T> Extractors

| Task | Description | Status |
|------|-------------|--------|
| EPIC004-F2-01 | Add `state` attribute to `#[dag]` macro | ✅ Done |
| EPIC004-F2-02 | Add `worker_state` to ExecutionContext | ✅ Done |
| EPIC004-F2-03 | Add state to Worker struct | ✅ Done |
| EPIC004-F2-04 | Generate Dep<T> extraction in task macro | ✅ Done |
| EPIC004-F2-05 | Update rollback_task macro for Dep<T> | ✅ Done |
| EPIC004-F2-06 | Add HasWorkerState trait | ✅ Done |
| EPIC004-F2-07 | Add #[derive(FromDeps)] macro | ✅ Done |
| EPIC004-F2-08 | Integration tests for Dep<T> extraction | ✅ Done |

---

## Open Questions

### Q1: Stable vs Nightly Rust for DagStateType

**Options:**
1. Use `HasWorkerState` trait (stable) - DAGs must explicitly impl
2. Use default impl (nightly) - all DAGs have State = () by default

**Decision:** Use stable approach with `HasWorkerState` trait.

### Q2: Worker Generic Parameter

**Options:**
1. `Worker<T, S>` - state type in generic
2. `Worker<T>` with `Option<Arc<dyn Any>>` - type-erased state

**Decision:** Use `Worker<T, S>` for compile-time safety. The state type is known at worker creation time.

---

## References

- [DES-007: Task Input/Output Model](./007-task-io.md)
- [DES-012: Task Execution Model](./012-task-execution-model.md)
- [extractors.rs](../../../libs/orchestrator/src/extractors.rs)
- [Axum FromRequest pattern](https://docs.rs/axum/latest/axum/extract/trait.FromRequest.html)
