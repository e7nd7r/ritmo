# ritmo

A DAG executor for Rust. Define workflows as ordinary async functions, wire them
together with attribute macros, and let the scheduler handle ordering, retries,
rollback and crash recovery.

```toml
[dependencies]
ritmo = "0.1"
```

## Example

```rust
use ritmo::{dag, task, Input, TaskContext, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[dag(name = "provision", version = "1.0")]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProvisionDag {
    pub account: String,
}

#[task(dag = ProvisionDag, idempotent = true)]
async fn create_database(ctx: TaskContext<ProvisionDag>) -> TaskResult<Value> {
    Ok(json!({ "database": format!("db_{}", ctx.dag().account) }))
}

#[derive(Debug, Deserialize)]
struct MigrateInput {
    create_database: DbOutput,
}

#[derive(Debug, Deserialize)]
struct DbOutput {
    database: String,
}

#[task(dag = ProvisionDag, depends_on = [create_database])]
async fn run_migrations(
    _ctx: TaskContext<ProvisionDag>,
    Input(input): Input<MigrateInput>,
) -> TaskResult<Value> {
    Ok(json!({ "migrated": input.create_database.database }))
}
```

Tasks are registered at startup, so building an orchestrator is all it takes to
run them:

```rust
use ritmo::{LocalExecutorConfig, OrchestratorBuilder};

let orchestrator = OrchestratorBuilder::new()
    .with_worker_state(state)
    .with_memory()
    .with_local_executor(LocalExecutorConfig::default())
    .await?
    .build();
```

## What you get

**Typed data flow.** A task declares what it needs from upstream tasks as a
struct and receives it through `Input<T>`. Deserialization failures surface as
task errors instead of panics deep in the graph.

**Dependency injection.** `Dep<T>` pulls infrastructure — connection pools,
cloud clients — out of worker state, the same way Axum's `FromRequest` pulls
from app state.

**Rollback.** A forward task names its compensating task with
`#[task(rollback = ...)]`. When a DAG fails, completed tasks are unwound in
reverse dependency order. The macro checks at compile time that the target is
actually a `#[rollback_task]`.

**Retries and idempotency.** Per-task retry with exponential backoff. Tasks
marked `idempotent = true` are safe to re-run after a crash mid-execution.

**Crash recovery.** Execution state is persisted every transition. Restart the
process and in-flight DAGs resume from where they stopped.

**Cancellation.** Cooperative cancellation through tokio cancellation tokens,
with a forceful path for tasks that will not yield.

**Pluggable storage.** `InMemoryBackend` for tests, `PostgresBackend` behind the
`postgres-backend` feature for production. The `StorageBackend` trait is the
whole surface if you want to add your own.

**Observability.** Structured `tracing` spans across scheduler and workers, plus
`metrics` counters, gauges and histograms under a configurable prefix.

## Feature flags

| Flag | Default | Effect |
|---|---|---|
| `postgres-backend` | off | Enables `PostgresBackend` and pulls in `sqlx` |
| `integration` | off | Implies `postgres-backend`; enables tests that need a live database |

## Playground

`crates/ritmo-playground` is a CLI that runs a set of demo DAGs — diamonds,
fan-out, flaky tasks, rollback chains, typed I/O — against either backend. It is
the fastest way to see the scheduler work and to reproduce a topology you are
debugging.

```bash
cargo run -p ritmo-playground -- list
cargo run -p ritmo-playground -- run simple_pipeline
cargo run -p ritmo-playground -- status <execution-id>
```

It also ships a bench command and a docker-compose observability stack
(Prometheus, Tempo, Grafana) under `crates/ritmo-playground/infrastructure/`.

## Postgres backend

The `postgres-backend` feature stores execution state in an `orchestrator`
schema. Migrations live in `crates/ritmo/migrations`:

```bash
sqlx migrate run --source crates/ritmo/migrations
```

## Documentation

Design documents covering the scheduler, executor, storage abstraction, task
I/O model, rollback coordination and cancellation are in [`docs/`](./docs).
Start with [`docs/architecture.md`](./docs/architecture.md).

## License

MIT
