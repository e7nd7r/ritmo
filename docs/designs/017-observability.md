---
title: "DES-017: Orchestrator Observability"
date: 2026-02-06
status: approved
iteration: 1
author: Team
tags: [design, orchestrator, observability, tracing, metrics, opentelemetry]
priority: high
related_adrs: []
related_designs: [DES-008]
trackId: EPIC005-F7
changelog:
  - 2026-02-06 (v1): Initial draft
---

# DES-017: Orchestrator Observability

## Overview

Add structured logging, distributed tracing, and metrics to `pergamini-orchestrator`. The library currently uses `eprintln!` for error output and has no instrumentation. This design adds vendor-agnostic observability using `tracing` (library-level) and OpenTelemetry (consumer-level), supporting any backend (Grafana stack, Datadog, Elastic, etc.) via OTLP.

## Goals

1. Replace all `eprintln!` with structured `tracing` calls in the orchestrator library
2. Add `#[instrument]` spans on key methods for distributed tracing
3. Define metrics (counters, gauges, histograms) for scheduler, executor, and DAG/task lifecycle
4. Keep the library backend-agnostic — no exporter choice in the library
5. Provide a reference setup in the playground using OpenTelemetry + Grafana stack
6. Support both pull-based (Prometheus `/metrics`) and push-based (OTLP) metric export

## Non-Goals

- Production-grade Grafana dashboards (playground is for evaluation)
- Custom tracing propagation across network boundaries (future: distributed workers)
- Alerting rules or SLO definitions
- Application Performance Monitoring (APM) integration

---

## Problem Analysis

### Current State

The orchestrator has three observability gaps:

**1. No structured logging**

The tick loop in `orchestrator.rs` uses `eprintln!`:

```rust
// orchestrator.rs:148
if let Err(e) = inner.scheduler.process_events().await {
    eprintln!("[orchestrator] error processing events: {e}");
}
```

This provides no log levels, no structured fields (execution_id, dag_name), no filtering, and no export capability.

**2. No metrics**

There are no counters, gauges, or histograms anywhere. Key questions are unanswerable:
- How long does a tick take?
- How many DAGs are running concurrently?
- What's the task failure rate?
- What's the p95 task execution duration?

**3. No distributed tracing**

Operations span multiple async tasks (scheduler tick → dependency resolution → task dispatch → worker execution) but there's no way to correlate them. Debugging a slow DAG requires manual log correlation.

### Event Stream Exists But Isn't Enough

The orchestrator already emits `Event` variants (DagStarted, TaskCompleted, etc.) via an mpsc channel. While consumers can derive metrics from events, this approach:
- Misses internal operations (tick duration, dependency resolution time)
- Requires each consumer to re-implement metric derivation
- Doesn't provide tracing spans for request correlation

### Dependency Status

| Crate | Current Status | Needed Change |
|-------|---------------|---------------|
| `tracing` | Optional (behind `postgres-backend`) | Make non-optional |
| `tracing-subscriber` | In playground only | Keep in playground |
| `metrics` | Not used | Add to library |
| `opentelemetry` | Not used | Add to playground |

---

## Architecture Patterns Analysis

### Pattern 1: Event-Stream Derived Metrics

> **DISCARDED**: Misses internal operations (tick duration, dependency resolution). Requires every consumer to re-implement metric derivation. Doesn't support tracing spans.

Consumers listen to the existing `Event` mpsc channel and derive counters/histograms from event timestamps. No library changes needed.

**Pros**: Zero library changes, maximum flexibility
**Cons**: Can't measure internal operations, duplicated effort per consumer, no tracing

### Pattern 2: `tracing` Only (Spans + Events → Metrics)

> **DISCARDED**: Deriving metrics from spans is fragile and requires complex `tracing` layer configuration. The `metrics` crate is purpose-built for metrics and simpler to use correctly.

Use `tracing` for everything: structured logs, spans, and derive metrics from span durations using `tracing-opentelemetry`.

**Pros**: Single dependency, spans naturally become metrics
**Cons**: Metric semantics tied to span structure, harder to add ad-hoc counters/gauges

### Pattern 3: `tracing` + `metrics` (CHOSEN)

Use `tracing` for structured logging and distributed tracing spans. Use `metrics` for explicit counters, gauges, and histograms. Consumer chooses exporters for both.

**Pros**: Each tool does what it's best at, explicit metric definitions, standard Rust ecosystem
**Cons**: Two dependencies in the library

---

## Chosen Approach: `tracing` + `metrics`

### Two Concerns, Two Crates

```
┌─────────────────────────────────────────────────────────┐
│              pergamini-orchestrator (library)            │
│                                                         │
│  tracing::{info, warn, error, debug, instrument}        │
│  ├── Structured log events with context fields          │
│  └── #[instrument] spans on key methods                 │
│                                                         │
│  metrics::{counter!, gauge!, histogram!}                │
│  ├── Counters: dag_executions_total, task_failures_total│
│  ├── Gauges: scheduler_active_dags, executor_running    │
│  └── Histograms: tick_duration, task_duration           │
└──────────────────────┬──────────────────────────────────┘
                       │
          Consumer chooses exporters
                       │
┌──────────────────────▼──────────────────────────────────┐
│           orchestrator-playground (consumer)             │
│                                                         │
│  tracing-subscriber                                     │
│  ├── fmt layer (console: pretty or JSON)                │
│  └── OpenTelemetryLayer (OTLP → collector)              │
│                                                         │
│  metrics-exporter-prometheus (pull: /metrics endpoint)   │
│  metrics-exporter-opentelemetry (push: OTLP → collector)│
│                                                         │
│  Collector (Grafana Alloy / OTel Collector)             │
│  ├── Logs  → Loki                                       │
│  ├── Traces → Tempo                                     │
│  └── Metrics → Mimir / Prometheus                       │
└─────────────────────────────────────────────────────────┘
```

### Why This Works for Any Stack

The library uses `tracing` macros and `metrics` macros. These are **facade crates** — they define the API but not the implementation. The consumer installs a **subscriber** (for tracing) and a **recorder** (for metrics) that routes signals to any backend:

| Backend | Traces | Metrics | Logs |
|---------|--------|---------|------|
| Grafana (Tempo/Mimir/Loki) | OTLP | OTLP or Prometheus | OTLP |
| Datadog | OTLP | OTLP | OTLP |
| Elastic | OTLP | OTLP | OTLP |
| Jaeger | OTLP | — | — |
| AWS CloudWatch | OTLP via collector | OTLP via collector | OTLP via collector |
| Console (dev) | fmt layer | prometheus /metrics | fmt layer |

---

## Implementation Structure

### 1. Structured Log Architecture

Structured fields come from **three layers**, each adding its own context:

```
┌────────────────────────────────────────────────────────────────────────────┐
│ Layer 1: Library spans (#[instrument])                                      │
│ Added by pergamini-orchestrator at method boundaries                        │
│ Fields: execution_id, dag_name, task_name, attempt                         │
│                                                                            │
│ These propagate to ALL events within the span — any info!(), warn!(),      │
│ error!() inside an instrumented method automatically inherits these fields │
├────────────────────────────────────────────────────────────────────────────┤
│ Layer 2: Subscriber fmt layer (tracing-subscriber)                          │
│ Added automatically by the consumer's subscriber configuration              │
│ Fields: timestamp, level, target, span chain                                │
├────────────────────────────────────────────────────────────────────────────┤
│ Layer 3: OpenTelemetry resource + layer (tracing-opentelemetry)             │
│ Added by OTLP exporter configuration                                        │
│ Fields: service.name, service.version, service.instance.id,                │
│         trace_id, span_id, deployment.environment                           │
└────────────────────────────────────────────────────────────────────────────┘
```

**JSON log output example** (all three layers combined):

```json
{
  "timestamp": "2026-02-06T10:30:00.123Z",
  "level": "INFO",
  "target": "pergamini_orchestrator::scheduler::execution",
  "message": "task dispatched",
  "execution_id": "019c3255-7291-7b21-bef4-a430c71490b8",
  "dag_name": "order_workflow",
  "task_name": "validate_order",
  "attempt": 1,
  "max_attempts": 3,
  "span": "tick_running",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "span_id": "00f067aa0ba902b7",
  "service.name": "orchestrator-playground",
  "service.version": "0.1.0"
}
```

**Pretty log output example** (dev console, same event):

```
2026-02-06T10:30:00.123Z  INFO tick_running{execution_id=019c3255… dag_name=order_workflow}: task dispatched task_name=validate_order attempt=1
```

#### How Fields Flow Through Spans

```rust
// Layer 1: Library creates nested spans with domain context
#[instrument(skip(self, execution), fields(
    execution_id = %execution_id,
    dag_name = %execution.dag_name,
))]
async fn tick_running(&self, execution_id: &ExecutionId, execution: DagExecution) {
    // Everything inside this method inherits execution_id + dag_name

    #[instrument(skip(self, execution, dag, task_states), fields(
        task_name = %task.name,
        attempt = task_state.current_attempt,
    ))]
    async fn dispatch_task(&self, ...) {
        // Inherits execution_id + dag_name from parent span
        // Adds task_name + attempt from this span
        info!("task dispatched");
        // Log output includes: execution_id, dag_name, task_name, attempt
    }
}
```

#### Consumer: Subscriber Configuration

```rust
// Layer 2 + 3: Consumer configures what wraps the library's tracing calls
fn init_observability(config: &ObservabilityConfig) {
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,pergamini_orchestrator=debug"));

    // Layer 2: fmt layer adds timestamp, level, target
    let fmt_layer = match config.log_format {
        LogFormat::Json => tracing_subscriber::fmt::layer()
            .json()                          // JSON output
            .with_span_list(true)            // Include span chain
            .with_current_span(true)         // Include current span fields
            .with_target(true)               // Include module path
            .boxed(),
        LogFormat::Pretty => tracing_subscriber::fmt::layer()
            .with_target(false)
            .boxed(),
    };

    let mut registry = tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt_layer);

    // Layer 3: OpenTelemetry adds trace_id, span_id, resource attributes
    if let Some(endpoint) = &config.otlp_endpoint {
        let resource = opentelemetry_sdk::Resource::new(vec![
            KeyValue::new("service.name", config.service_name.clone()),
            KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
            KeyValue::new("deployment.environment", config.environment.clone()),
        ]);

        let tracer = opentelemetry_otlp::new_pipeline()
            .tracing()
            .with_exporter(opentelemetry_otlp::new_exporter().tonic().with_endpoint(endpoint))
            .with_trace_config(
                opentelemetry_sdk::trace::Config::default().with_resource(resource)
            )
            .install_batch(opentelemetry_sdk::runtime::Tokio)
            .expect("failed to install OTLP tracer");

        let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);
        registry.with(otel_layer).init();
    } else {
        registry.init();
    }
}
```

#### Field Reference by Source

| Field | Source | Added By |
|-------|--------|----------|
| `timestamp` | Subscriber | `tracing-subscriber::fmt` (automatic) |
| `level` | Subscriber | `tracing-subscriber::fmt` (automatic) |
| `target` | Subscriber | `tracing-subscriber::fmt` (module path, automatic) |
| `message` | Library | `info!("task dispatched")` |
| `execution_id` | Library | `#[instrument(fields(execution_id = ...))]` |
| `dag_name` | Library | `#[instrument(fields(dag_name = ...))]` |
| `task_name` | Library | `#[instrument(fields(task_name = ...))]` or event field |
| `attempt` | Library | Event field or span field |
| `duration_ms` | Library | Computed and added as event field |
| `error` | Library | Event field on failures |
| `trace_id` | OpenTelemetry | `tracing-opentelemetry` layer (automatic) |
| `span_id` | OpenTelemetry | `tracing-opentelemetry` layer (automatic) |
| `service.name` | OpenTelemetry | OTLP Resource attribute (configured by consumer) |
| `service.version` | OpenTelemetry | OTLP Resource attribute (configured by consumer) |
| `deployment.environment` | OpenTelemetry | OTLP Resource attribute (configured by consumer) |

### 2. Span Tree Design

Spans form a hierarchy — child spans inherit all fields from their parents. This means
`execution_id` set in `scheduler.tick` automatically appears in every log inside
`dispatch_task`, `process_events`, etc.

#### Orchestrator Span Tree (Scheduler side)

```
orchestrator::tick_loop                                    (long-lived, root)
│
├── scheduler::process_events                              (per cycle)
│   └── handlers::handle_task_event{execution_id, dag_name, task_name}
│       ├── INFO  "task completed" duration_ms=507
│       ├── WARN  "task failed" error="timeout" attempt=2 max_attempts=3
│       └── INFO  "task retrying" attempt=3 delay_ms=1000
│
├── scheduler::tick{execution_id, dag_name}                (per execution)
│   ├── DEBUG "tick started" status="Running" task_count=5
│   ├── orchestration::find_ready_tasks
│   │   └── TRACE "dependency check" task_name="transform" deps_satisfied=true
│   │
│   ├── scheduler::dispatch_task{task_name, attempt}       (per task)
│   │   ├── orchestration::assemble_task_input
│   │   │   └── TRACE "input assembled" input_keys=["fetch_data", "_ctx"]
│   │   ├── executor::execute                              (hand off to executor)
│   │   │   └── DEBUG "task dispatched" worker_id="w-abc123"
│   │   └── INFO  "task scheduled" attempt=1 max_attempts=3
│   │
│   ├── scheduler::dispatch_task{task_name="validate", attempt=1}
│   │   └── INFO  "task scheduled"
│   │
│   └── DEBUG "tick completed" work_done=true tasks_dispatched=2
│
├── scheduler::tick{execution_id="019c..b8", dag_name="diamond"}
│   └── ...
│
└── scheduler::update_status_and_emit{execution_id, dag_name}
    ├── INFO  "dag started"
    ├── INFO  "dag completed" duration_ms=1091 tasks_completed=3
    └── ERROR "dag failed" failed_tasks=["validate_order"]
```

**Key design**: The `tick{execution_id, dag_name}` span is the **correlation boundary**.
Every event inside it — dependency resolution, task dispatch, state updates — automatically
carries `execution_id` and `dag_name`. If a task fails, the error log includes the full
context without the caller needing to pass it explicitly.

#### Worker Span Tree (Execution side — separate process possible)

The Worker runs tasks. In local mode (same process), it shares the `tracing` subscriber.
In remote mode (separate machine), it has its own subscriber and correlates via
`execution_id` + `trace_id` propagation.

```
worker::run_once{execution_id, dag_name, task_name, attempt}    (root per task)
│
├── INFO  "task started"
├── worker::execute_task_fn                                      (user's function)
│   ├── ... (user code logs appear here with full context)
│   └── events::message{message_type="progress"}                 (task messages)
│       └── DEBUG "message sent" payload={"percent": 50}
│
├── INFO  "task completed" duration_ms=507
│   OR
├── ERROR "task failed" error="connection refused"
│   OR
└── WARN  "task timed out" timeout_secs=300
```

**Worker has its own root span** — it doesn't nest under the scheduler's span tree.
This is intentional:

1. Workers may run on different machines (K8s pods, remote agents)
2. Workers may run in different processes even locally
3. The correlation happens via shared fields (`execution_id`, `dag_name`, `task_name`)

#### Trace Context Propagation (Future: Remote Workers)

For local execution, both scheduler and worker share the same subscriber → same
`trace_id` automatically. For remote workers, trace context propagation is needed:

```
Scheduler                          Transport                    Worker
    │                                  │                           │
    │  dispatch_task (span active)     │                           │
    │──── inject trace_id ────────────>│                           │
    │     into TaskAssignment event    │── TaskAssignment ────────>│
    │                                  │   (carries trace_id)      │
    │                                  │                           │── extract trace_id
    │                                  │                           │   create child span
    │                                  │<── TaskCompleted ─────────│
    │<─── event with trace_id ────────│                           │
```

This is a **future concern** (not in scope for Phase 1). The `execution_id` provides
correlation for now. When we add remote workers, we'll propagate W3C Trace Context
via the `Event` payload or transport headers.

#### Implementation: Span Annotations

```rust
// orchestrator.rs — tick loop gets a long-lived span
pub fn start(&self) {
    let handle = tokio::spawn(async move {
        let span = tracing::info_span!("orchestrator::tick_loop");
        let _guard = span.enter();

        loop {
            if token.is_cancelled() {
                break;
            }

            if let Err(e) = inner.scheduler.process_events().await {
                error!(error = %e, "failed to process executor events");
            }

            let executions = match inner.scheduler.list_non_terminal().await {
                Ok(execs) => execs,
                Err(e) => {
                    error!(error = %e, "failed to list non-terminal executions");
                    Vec::new()
                }
            };

            for execution in &executions {
                // Each execution gets its own span with correlation fields
                let tick_span = tracing::debug_span!(
                    "scheduler::tick",
                    execution_id = %execution.id,
                    dag_name = %execution.dag_name,
                );
                let _tick_guard = tick_span.enter();

                match inner.scheduler.tick(&execution.id).await {
                    Ok(did_work) => work_done |= did_work,
                    Err(e) => {
                        // execution_id and dag_name are already in scope
                        error!(error = %e, "tick failed");
                    }
                }
            }
            // ...
        }
    });
}

// execution.rs — dispatch_task inherits tick's span
#[instrument(
    name = "scheduler::dispatch_task",
    skip(self, execution, dag, task_states),
    fields(task_name = %task.name, attempt = task_state.current_attempt)
)]
async fn dispatch_task(&self, ...) -> DagResult<()> {
    // execution_id + dag_name inherited from parent span
    info!("task scheduled");
    // Log output: scheduler::tick{execution_id=019c… dag_name=order_workflow}
    //               > scheduler::dispatch_task{task_name=validate_order attempt=1}
    //               : INFO task scheduled
}

// handlers.rs — event processing
#[instrument(
    name = "handlers::handle_task_event",
    skip(self),
    fields(execution_id = %event.execution_id, dag_name, task_name)
)]
async fn handle_task_event(&self, event: &Event) -> DagResult<()> {
    match event {
        Event::TaskCompleted { task_name, .. } => {
            info!(duration_ms = duration.as_millis() as u64, "task completed");
        }
        Event::TaskFailed { task_name, error, attempt, max_attempts, .. } => {
            warn!(error = %error, attempt, max_attempts, "task failed");
        }
        // ...
    }
}

// worker/execution.rs — independent root span
#[instrument(
    name = "worker::run_once",
    fields(
        execution_id = %execution_id,
        dag_name = %dag_name,
        task_name = %task_name,
        attempt = attempt,
    )
)]
pub async fn run_once(&self, ...) {
    info!("task started");
    // ... execute task function ...
    match result {
        Ok(output) => info!(duration_ms = elapsed.as_millis() as u64, "task completed"),
        Err(e) => error!(error = %e, "task failed"),
    }
}
```

#### Key log events (with span context)

All events below automatically include fields from their parent spans.
`execution_id` and `dag_name` are always present via the `scheduler::tick` span.

| Event | Level | Span | Own Fields |
|-------|-------|------|------------|
| DAG scheduled | info | `scheduler::schedule` | execution_id, dag_name, task_count |
| Tick started | debug | `scheduler::tick` | status, task_count |
| Tick completed | debug | `scheduler::tick` | work_done, tasks_dispatched |
| Task scheduled | info | `scheduler::dispatch_task` | task_name, attempt, max_attempts |
| Task completed | info | `handlers::handle_task_event` | task_name, duration_ms |
| Task failed | warn | `handlers::handle_task_event` | task_name, error, attempt, max_attempts |
| Task retrying | info | `handlers::handle_task_event` | task_name, attempt, delay_ms |
| Task timed out | warn | `handlers::handle_task_event` | task_name, timeout_secs |
| DAG started | info | `scheduler::update_status` | — (execution_id, dag_name from span) |
| DAG completed | info | `scheduler::update_status` | duration_ms, tasks_completed |
| DAG failed | error | `scheduler::update_status` | failed_tasks |
| Process events error | error | `orchestrator::tick_loop` | error |
| Executor at capacity | debug | `scheduler::tick` | running, max_concurrency |
| Worker: task started | info | `worker::run_once` | — (all fields from span) |
| Worker: task completed | info | `worker::run_once` | duration_ms |
| Worker: task failed | error | `worker::run_once` | error |
| Worker: message sent | debug | `worker::run_once` | message_type |

### 4. Library: Metrics

Add explicit metrics using the `metrics` crate facade:

```rust
// libs/orchestrator/src/metrics.rs

use metrics::{counter, gauge, histogram};

/// Metrics recorder with configurable namespace prefix.
///
/// The prefix is set during orchestrator initialization via `OrchestratorBuilder`.
/// All metric names are formatted as `{prefix}.{metric_name}`.
///
/// # Example
///
/// ```ignore
/// let metrics = MetricsRecorder::new("myapp");
/// metrics.record_tick(duration, 5);
/// // Emits: myapp.tick.duration_seconds, myapp.tick.total, myapp.active_dags
/// ```
#[derive(Debug, Clone)]
pub struct MetricsRecorder {
    prefix: String,
}

impl Default for MetricsRecorder {
    fn default() -> Self {
        Self { prefix: "orchestrator".to_string() }
    }
}

impl MetricsRecorder {
    /// Create a new MetricsRecorder with the given namespace prefix.
    pub fn new(prefix: impl Into<String>) -> Self {
        Self { prefix: prefix.into() }
    }

    fn name(&self, metric: &str) -> String {
        format!("{}.{}", self.prefix, metric)
    }

    /// Record a scheduler tick.
    pub fn record_tick(&self, duration: std::time::Duration, active_dags: usize) {
        histogram!(self.name("tick.duration_seconds")).record(duration.as_secs_f64());
        counter!(self.name("tick.total")).increment(1);
        gauge!(self.name("active_dags")).set(active_dags as f64);
    }

    /// Record a DAG started.
    pub fn record_dag_started(&self, dag_name: &str) {
        counter!(self.name("dag.started_total"), "dag" => dag_name.to_string()).increment(1);
    }

    /// Record a DAG completed.
    pub fn record_dag_completed(&self, dag_name: &str, duration: std::time::Duration) {
        counter!(self.name("dag.completed_total"), "dag" => dag_name.to_string()).increment(1);
        histogram!(self.name("dag.duration_seconds"), "dag" => dag_name.to_string())
            .record(duration.as_secs_f64());
    }

    /// Record a DAG failed.
    pub fn record_dag_failed(&self, dag_name: &str) {
        counter!(self.name("dag.failed_total"), "dag" => dag_name.to_string()).increment(1);
    }

    /// Record a task dispatched.
    pub fn record_task_dispatched(&self, dag_name: &str, task_name: &str) {
        counter!(self.name("task.dispatched_total"),
            "dag" => dag_name.to_string(),
            "task" => task_name.to_string()
        ).increment(1);
    }

    /// Record a task completed.
    pub fn record_task_completed(&self, dag_name: &str, task_name: &str, duration: std::time::Duration) {
        counter!(self.name("task.completed_total"),
            "dag" => dag_name.to_string(),
            "task" => task_name.to_string()
        ).increment(1);
        histogram!(self.name("task.duration_seconds"),
            "dag" => dag_name.to_string(),
            "task" => task_name.to_string()
        ).record(duration.as_secs_f64());
    }

    /// Record a task failed.
    pub fn record_task_failed(&self, dag_name: &str, task_name: &str) {
        counter!(self.name("task.failed_total"),
            "dag" => dag_name.to_string(),
            "task" => task_name.to_string()
        ).increment(1);
    }

    /// Record a task retrying.
    pub fn record_task_retrying(&self, dag_name: &str, task_name: &str) {
        counter!(self.name("task.retries_total"),
            "dag" => dag_name.to_string(),
            "task" => task_name.to_string()
        ).increment(1);
    }

    /// Record executor state.
    pub fn record_executor_state(&self, running: usize, max_concurrency: usize) {
        gauge!(self.name("executor.running_tasks")).set(running as f64);
        gauge!(self.name("executor.max_concurrency")).set(max_concurrency as f64);
    }
}
```

**Builder integration:**

```rust
// In OrchestratorBuilder:
let orchestrator = OrchestratorBuilder::new()
    .with_memory()
    .with_local_executor(LocalExecutorConfig::default()).await?
    .with_metrics_prefix("pergamini")  // Optional, defaults to "orchestrator"
    .build();
```

The `MetricsRecorder` is stored in the `Scheduler` and passed to internal methods that emit metrics.

### 5. Metrics Summary

All metric names are prefixed with the configurable namespace (default: `orchestrator`). Shown below with `{prefix}`:

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `{prefix}.tick.duration_seconds` | Histogram | — | Time per scheduler tick |
| `{prefix}.tick.total` | Counter | — | Total tick cycles |
| `{prefix}.active_dags` | Gauge | — | Currently running DAGs |
| `{prefix}.dag.started_total` | Counter | dag | DAGs started |
| `{prefix}.dag.completed_total` | Counter | dag | DAGs completed |
| `{prefix}.dag.failed_total` | Counter | dag | DAGs failed |
| `{prefix}.dag.duration_seconds` | Histogram | dag | DAG end-to-end duration |
| `{prefix}.task.dispatched_total` | Counter | dag, task | Tasks dispatched |
| `{prefix}.task.completed_total` | Counter | dag, task | Tasks completed |
| `{prefix}.task.failed_total` | Counter | dag, task | Tasks failed |
| `{prefix}.task.retries_total` | Counter | dag, task | Retry attempts |
| `{prefix}.task.duration_seconds` | Histogram | dag, task | Task execution duration |
| `{prefix}.executor.running_tasks` | Gauge | — | Currently running tasks |
| `{prefix}.executor.max_concurrency` | Gauge | — | Executor capacity |

### 6. Library: Cargo.toml Changes

```toml
# libs/orchestrator/Cargo.toml

# Make tracing non-optional (was behind postgres-backend feature)
tracing = "0.1"

# New: metrics facade for counters, gauges, histograms
metrics = "0.24"
```

No exporters in the library — just the two facade crates.

### 7. Consumer: Playground Setup

**Cargo.toml additions (playground):**

```toml
# Observability
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }
tracing-opentelemetry = "0.28"
opentelemetry = "0.27"
opentelemetry_sdk = { version = "0.27", features = ["rt-tokio"] }
opentelemetry-otlp = { version = "0.27", features = ["tonic"] }

# Metrics export
metrics-exporter-prometheus = "0.16"
```

**Subscriber initialization (playground server):**

```rust
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

fn init_observability(otlp_endpoint: Option<&str>) {
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,pergamini_orchestrator=debug"));

    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_target(false);

    let registry = tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt_layer);

    if let Some(endpoint) = otlp_endpoint {
        // OTLP export for traces
        let tracer = opentelemetry_otlp::new_pipeline()
            .tracing()
            .with_exporter(opentelemetry_otlp::new_exporter().tonic().with_endpoint(endpoint))
            .install_batch(opentelemetry_sdk::runtime::Tokio)
            .expect("failed to install OTLP tracer");

        let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);
        registry.with(otel_layer).init();
    } else {
        registry.init();
    }

    // Prometheus metrics exporter (always available at /metrics)
    let prometheus_handle = metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
        .expect("failed to install Prometheus recorder");

    // Store handle for the /metrics HTTP endpoint
    // (passed to axum router)
}
```

**HTTP /metrics endpoint:**

```rust
async fn metrics_handler(
    State(handle): State<PrometheusHandle>,
) -> String {
    handle.render()
}

// In router setup:
let app = Router::new()
    .route("/health", get(|| async { "OK" }))
    .route("/ready", get(|| async { "READY" }))
    .route("/metrics", get(metrics_handler))
    .with_state(prometheus_handle);
```

### 8. Infrastructure: Docker Compose

Add optional observability stack to playground infrastructure:

```yaml
# apps/orchestrator-playground/infrastructure/docker-compose.observability.yml
services:
  alloy:
    image: grafana/alloy:latest
    container_name: playground-alloy
    ports:
      - "4317:4317"   # OTLP gRPC
      - "4318:4318"   # OTLP HTTP
    volumes:
      - ./alloy-config.alloy:/etc/alloy/config.alloy
    command: ["run", "/etc/alloy/config.alloy"]

  loki:
    image: grafana/loki:3.0.0
    container_name: playground-loki
    ports:
      - "3100:3100"

  tempo:
    image: grafana/tempo:latest
    container_name: playground-tempo
    ports:
      - "3200:3200"   # Tempo API
    command: ["-config.file=/etc/tempo.yaml"]
    volumes:
      - ./tempo.yaml:/etc/tempo.yaml

  prometheus:
    image: prom/prometheus:v2.53.0
    container_name: playground-prometheus
    ports:
      - "9090:9090"
    volumes:
      - ./prometheus.yml:/etc/prometheus/prometheus.yml

  grafana:
    image: grafana/grafana:11.0.0
    container_name: playground-grafana
    ports:
      - "3000:3000"
    environment:
      - GF_SECURITY_ADMIN_PASSWORD=admin
      - GF_AUTH_ANONYMOUS_ENABLED=true
      - GF_AUTH_ANONYMOUS_ORG_ROLE=Admin
    volumes:
      - ./grafana/datasources:/etc/grafana/provisioning/datasources
      - ./grafana/dashboards:/etc/grafana/provisioning/dashboards
```

---

## File Structure

```
libs/orchestrator/
├── Cargo.toml                    # Add: tracing (non-optional), metrics
└── src/
    ├── metrics.rs                # NEW: metric recording helpers
    ├── lib.rs                    # Export metrics module
    ├── runtime/
    │   └── orchestrator.rs       # MODIFY: replace eprintln!, add spans
    └── scheduler/
        ├── execution.rs          # MODIFY: add spans, emit metrics
        └── handlers.rs           # MODIFY: add tracing to event processing

apps/orchestrator-playground/
├── Cargo.toml                    # Add: OTLP, prometheus exporter crates
├── src/
│   └── server/
│       └── mod.rs                # MODIFY: init_observability(), /metrics endpoint
└── infrastructure/
    ├── docker-compose.observability.yml  # NEW: Grafana stack
    ├── alloy-config.alloy               # NEW: Alloy OTLP receiver config
    ├── tempo.yaml                       # NEW: Tempo config
    ├── prometheus.yml                   # NEW: Prometheus scrape config
    └── grafana/
        ├── datasources/
        │   └── datasources.yml          # NEW: Loki, Tempo, Prometheus sources
        └── dashboards/
            ├── dashboards.yml           # NEW: Dashboard provisioning
            └── orchestrator.json        # NEW: Pre-built dashboard
```

---

## Implementation Plan

### Phase 1: Library Instrumentation (tracing + metrics)

1. Make `tracing` a non-optional dependency in `libs/orchestrator/Cargo.toml`
2. Add `metrics` crate to `libs/orchestrator/Cargo.toml`
3. Create `libs/orchestrator/src/metrics.rs` with recording helpers
4. Replace all `eprintln!` in `orchestrator.rs` with `tracing::{error, debug}`
5. Add `#[instrument]` spans to `tick()`, `tick_running()`, `dispatch_task()`, `schedule()`
6. Add `tracing` log events in `execution.rs` for task dispatch, completion, failure
7. Call `metrics::` helpers at each measurement point
8. Add metric recording in `handlers.rs` for event processing
9. Update `lib.rs` to export the metrics module
10. Run existing tests — instrumentation should be invisible without a subscriber

### Phase 2: Playground Observability Setup

1. Add OTLP + Prometheus exporter crates to playground `Cargo.toml`
2. Refactor `server/mod.rs` to use layered `tracing-subscriber`
3. Add `--otlp-endpoint` CLI flag (optional, enables OTLP export)
4. Install Prometheus recorder and add `/metrics` HTTP endpoint
5. Test: `curl localhost:8080/metrics` returns Prometheus format
6. Test: run DAGs and verify structured logs with execution_id fields

### Phase 3: Infrastructure (Grafana Stack)

1. Create `docker-compose.observability.yml` with Alloy, Loki, Tempo, Prometheus, Grafana
2. Write Alloy config: receive OTLP, forward to Loki/Tempo
3. Write Prometheus config: scrape playground `/metrics`
4. Write Grafana datasource provisioning
5. Create basic Grafana dashboard (tick latency, DAG throughput, task durations)
6. Add justfile commands: `playground-observability-up`, `playground-observability-down`
7. Document usage in playground README

---

## Open Questions

1. **Metric namespace prefix**: DECIDED: Configurable via `OrchestratorBuilder`.
   - The builder accepts a `metrics_prefix` (e.g., `"myapp"`) which gets prepended to all metric names.
   - Default: `"orchestrator"` → metrics like `orchestrator.tick.duration_seconds`
   - Custom: `"pergamini"` → metrics like `pergamini.tick.duration_seconds`
   - The `MetricsRecorder` struct holds the prefix and is passed into the Scheduler.

2. **Histogram buckets**: DECIDED: Use default exporter buckets, let consumers customize via exporter config.
   - Histogram buckets are an exporter concern, not a library concern.
   - The `metrics` crate records raw values; the exporter (Prometheus, OTLP) decides bucket boundaries.
   - Consumers can override via `PrometheusBuilder::set_buckets_for_metric()` if needed.

3. **Process metrics**: DECIDED: Leave to the collector.
   - Process metrics (CPU, memory, open FDs) are infrastructure concerns, not application concerns.
   - Grafana Alloy / OTel Collector can scrape `/proc` or use node_exporter for these.
   - Avoids adding the `metrics-process` crate dependency to the library.

4. **Log format toggle**: DECIDED: Add `--log-format json|pretty` CLI flag to the playground.
   - Default: `pretty` (developer-friendly console output)
   - JSON mode: useful for log aggregation (Loki, CloudWatch, etc.)
   - The `RUST_LOG` env var controls log levels independently (e.g., `RUST_LOG=info,pergamini_orchestrator=debug`).

---

## References

- [tracing crate](https://docs.rs/tracing)
- [metrics crate](https://docs.rs/metrics)
- [OpenTelemetry Rust](https://opentelemetry.io/docs/languages/rust/)
- [Grafana Alloy](https://grafana.com/docs/alloy/)
- [DES-008: Playground Design](./008-playground.md) — Original metrics specification

## Related Documents

- [DES-008: Playground](./008-playground.md)
- [EPIC005-F7: Metrics & Observability](https://trello.com/c/z7ZJJACe)
