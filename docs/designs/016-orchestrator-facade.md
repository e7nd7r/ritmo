---
title: "DES-016: Orchestrator Facade"
date: 2025-01-11
status: draft
author: Pergamini Team
tags: [design, orchestrator, api, facade]
epic: EPIC-005
---

# DES-016: Orchestrator Facade

## Problem

The orchestrator library currently exposes `Scheduler` directly to consumers. This has issues:

1. **Leaky abstraction** - Internal methods like `tick()`, `find_incomplete()`, `reset_interrupted_tasks()` are exposed
2. **Configuration scattered** - Each consumer (CLI, Console) configures Scheduler, Executor, Backend separately
3. **Tight coupling** - Consumers depend on implementation details

## Solution

Introduce an `Orchestrator` facade that:

1. Provides a clean, consumer-focused API
2. Hides Scheduler, Executor, Backend internals
3. Uses a builder pattern for configuration

## API Design

### Configuration Structs

```rust
// Backend configs
pub struct PostgresConfig {
    pub url: String,
    pub max_connections: u32,
    pub acquire_timeout: Duration,
}

pub struct InMemoryConfig;

// Executor configs
pub struct LocalExecutorConfig {
    pub max_concurrency: usize,
    pub default_timeout: Duration,
}

// Future
pub struct K8sExecutorConfig {
    pub namespace: String,
    pub image: String,
    pub service_account: Option<String>,
}
```

### OrchestratorBuilder (Typestate Pattern)

Uses a single generic struct with marker types for compile-time state tracking:

```rust
// Zero-sized marker types for unset state
pub struct NoBackend;
pub struct NoExecutor;

// Single builder struct with generic state parameters
pub struct OrchestratorBuilder<B, E> {
    backend: B,
    executor: E,
    config: SchedulerConfig,
    registry: Arc<DagRegistry>,
}

// Initial state: OrchestratorBuilder<NoBackend, NoExecutor>
impl OrchestratorBuilder<NoBackend, NoExecutor> {
    pub fn new() -> Self;
}

// Backend methods - only available when no backend is set
impl<E> OrchestratorBuilder<NoBackend, E> {
    pub async fn with_postgres(self, config: PostgresConfig)
        -> Result<OrchestratorBuilder<PostgresBackend, E>>;

    pub fn with_memory(self) -> OrchestratorBuilder<InMemoryBackend, E>;
}

// Executor methods - only available when backend IS set but executor is NOT
impl<B: StorageBackend> OrchestratorBuilder<B, NoExecutor> {
    pub async fn with_local_executor(self, config: LocalExecutorConfig)
        -> Result<OrchestratorBuilder<B, LocalExecutor>>;

    // Future
    pub async fn with_k8s_executor(self, config: K8sExecutorConfig)
        -> Result<OrchestratorBuilder<B, K8sExecutor>>;
}

// build() - only available when BOTH backend and executor are set
impl<B: StorageBackend, E: Executor> OrchestratorBuilder<B, E> {
    pub fn build(self) -> Orchestrator<B, E>;
}
```

This pattern provides:
- **Single struct type** instead of multiple builder types
- **Zero runtime cost** - marker types are zero-sized
- **Compile-time guarantees** - invalid builder states won't compile

### Orchestrator

The orchestrator is thread-safe and cloneable. It manages its own background tick loop via an internal `JoinHandle`:

```rust
pub struct Orchestrator<B, E>
where
    B: StorageBackend + Send + Sync,
    E: Executor + Send + Sync,
{
    inner: Arc<OrchestratorInner<B, E>>,
}

struct OrchestratorInner<B, E>
where
    B: StorageBackend + Send + Sync,
    E: Executor + Send + Sync,
{
    scheduler: Scheduler<B, E>,
    cancellation_token: CancellationToken,
    event_tx: mpsc::Sender<Event>,
    handle: Mutex<Option<JoinHandle<Result<()>>>>,  // Tick loop handle
}

// Cloneable - shares the same inner state
impl<B, E> Clone for Orchestrator<B, E>
where
    B: StorageBackend + Send + Sync,
    E: Executor + Send + Sync,
{
    fn clone(&self) -> Self {
        Self { inner: Arc::clone(&self.inner) }
    }
}

impl<B, E> Orchestrator<B, E>
where
    B: StorageBackend + Send + Sync,
    E: Executor + Send + Sync,
{
    // Lifecycle
    pub fn start(&self);                     // Spawn tick loop, store JoinHandle internally
    pub async fn shutdown(&self);            // Signal shutdown + await JoinHandle

    // Schedule a DAG (returns execution ID)
    pub async fn schedule(&self, dag_name: &str, payload: Value) -> Result<Uuid>;

    // Resume a failed/timed-out execution
    pub async fn resume(&self, execution_id: Uuid) -> Result<Uuid>;

    // Cancel a running execution
    pub async fn cancel(&self, execution_id: Uuid) -> Result<()>;

    // Query execution status
    pub async fn status(&self, execution_id: Uuid) -> Result<Option<Execution>>;

    // Query task-level states
    pub async fn task_states(&self, execution_id: Uuid) -> Result<Vec<TaskState>>;

    // List available DAGs from registry
    pub fn list_dags(&self) -> Vec<DagInfo>;
}
```

### Service Example

Full example of a service with graceful shutdown handling:

```rust
use tokio::signal::unix::{signal, SignalKind};

#[tokio::main]
async fn main() -> Result<()> {
    // Build orchestrator
    let orchestrator = OrchestratorBuilder::new()
        .with_postgres(PostgresConfig {
            url: std::env::var("DATABASE_URL")?,
            max_connections: 10,
            acquire_timeout: Duration::from_secs(30),
        })
        .await?
        .with_local_executor(LocalExecutorConfig {
            max_concurrency: 4,
            default_timeout: Duration::from_secs(300),
        })
        .await?
        .build()
        .await?;

    // Start the tick loop (non-blocking, spawns internal task)
    orchestrator.start();
    println!("Orchestrator running...");

    // Wait for shutdown signal
    let mut sigterm = signal(SignalKind::terminate()).unwrap();
    tokio::select! {
        _ = sigterm.recv() => println!("Received SIGTERM"),
        _ = tokio::signal::ctrl_c() => println!("Received SIGINT"),
    }

    // Graceful shutdown (signals cancellation + awaits JoinHandle)
    println!("Shutting down...");
    orchestrator.shutdown().await;

    println!("Shutdown complete");
    Ok(())
}
```

This handles:
- **SIGTERM** - Docker stop, Kubernetes pod termination
- **SIGINT** - Ctrl+C during local development

The `start()` method spawns the tick loop and stores the `JoinHandle` internally. The `shutdown()` method:
1. Signals the cancellation token
2. Takes the `JoinHandle` from the `Mutex`
3. Awaits it to ensure clean termination

## Configuration Separation

The library provides the builder and config structs. Consumers own their config and the mapping:

```rust
// Consumer defines their config (loaded from env, JSON, CLI args, etc.)
struct PlaygroundConfig {
    db_url: Option<String>,
    db_max_connections: u32,
    max_parallelism: usize,
    task_timeout_secs: u64,
}

impl PlaygroundConfig {
    fn from_env() -> Self { /* ... */ }
    fn from_file(path: &str) -> Self { /* ... */ }
}

// Consumer maps to library config structs
impl PlaygroundConfig {
    fn postgres_config(&self) -> Option<PostgresConfig> {
        self.db_url.as_ref().map(|url| PostgresConfig {
            url: url.clone(),
            max_connections: self.db_max_connections,
            acquire_timeout: Duration::from_secs(30),
        })
    }

    fn executor_config(&self) -> LocalExecutorConfig {
        LocalExecutorConfig {
            max_concurrency: self.max_parallelism,
            default_timeout: Duration::from_secs(self.task_timeout_secs),
        }
    }
}

// Consumer builds orchestrator
let config = PlaygroundConfig::from_env();

let orchestrator = if let Some(pg_config) = config.postgres_config() {
    OrchestratorBuilder::new()
        .with_postgres(pg_config).await?
        .with_local_executor(config.executor_config()).await?
        .build().await?
} else {
    OrchestratorBuilder::new()
        .with_memory(InMemoryConfig)
        .with_local_executor(config.executor_config()).await?
        .build().await?
};
```

The library is config-source agnostic. JSON, env vars, CLI args - not the library's concern.

## What's Hidden

The facade hides:

- `Scheduler` and its internal methods (`tick()`, `find_incomplete()`, etc.)
- `Executor` implementation details
- `StorageBackend` direct access
- Transport/Worker internals
- Event channel setup
- Tick loop spawning and `JoinHandle` management

## What's Exposed

Only what consumers need:

- Clean CRUD-like operations on executions
- DAG listing
- Lifecycle management (build, shutdown)
- Configuration via builder

## Implementation Location

```
libs/orchestrator/src/
├── runtime/
│   ├── mod.rs           # pub use
│   ├── orchestrator.rs  # Orchestrator struct
│   ├── builder.rs       # OrchestratorBuilder<B, E> + markers
│   ├── config.rs        # PostgresConfig, LocalExecutorConfig, etc.
│   └── error.rs         # OrchestratorError
└── lib.rs               # pub mod runtime; pub use runtime::*;
```

This allows both import styles:
- `use pergamini_orchestrator::{Orchestrator, OrchestratorBuilder};`
- `use pergamini_orchestrator::runtime::*;`

## Migration

1. Create `runtime` module in `libs/orchestrator`
2. Update `apps/orchestrator-playground` to use `Orchestrator`
3. Remove `Runner` from playground (replaced by `Orchestrator`)
4. Future: Console service uses same `Orchestrator`
