---
title: "DES-008: Orchestrator Playground CLI"
date: 2025-12-12
status: in_progress
iteration: 1
author: Pergamini Team
tags: [design, pctl, orchestrator, testing, playground, cli]
priority: high
related_adrs: [ADR-003]
related_designs: [DES-003, DES-005, DES-007]
changelog:
  - 2025-12-23 (v1): Phase 1 complete (DES008-01 to 05)
  - 2025-12-12 (v1): Initial design for playground CLI
---

# DES-008: Orchestrator Playground CLI

## Overview

This document defines a playground application to test the orchestrator in multiple operational modes before building the console service. The playground exercises all orchestrator features and validates the Dispatcher/Trigger API design (DES-007).

**Purpose:**
- Validate orchestrator functionality end-to-end
- Test three operational modes (CLI, Server, Pub/Sub)
- Validate Dispatcher/Trigger API design (DES-007)
- **Evaluate API ergonomics** - Is the API easy to use? Are patterns intuitive?
- **Stress test DAG versioning** - Resume with new version, compatibility checks, deprecation
- Identify concurrency issues, race conditions, and edge cases
- Test recovery scenarios (crash, resume, retry)
- Serve as a reference implementation for console service integration

**Reference:** [ADR-003: Orchestrator](../adr/003-orchestrator.md), [DES-007: Task I/O](./007-task-io.md)

---

## Operational Modes

The playground supports three distinct operational modes to test different integration patterns:

### Mode 1: CLI Mode (One-Shot)

Direct DAG execution from command line. Scheduler runs for a single DAG, then exits.

```
playground run <dag> [--payload '{}']
```

**Use case:** Development, debugging, CI/CD pipelines, cron jobs

**Architecture:**
```
┌──────────────────────────────────────────────┐
│                    CLI                        │
│  playground run my_dag --payload '{...}'     │
└──────────────────┬───────────────────────────┘
                   │
                   ▼
┌──────────────────────────────────────────────┐
│              Scheduler                        │
│  - Runs tick() loop until DAG completes      │
│  - Exits when done                           │
└──────────────────────────────────────────────┘
```

### Mode 2: Server Mode (gRPC)

Long-running service with gRPC API. Accepts commands, runs multiple DAGs concurrently.

```
playground server [--port 50051]
```

**Use case:** Microservice deployment, API-driven orchestration

**Architecture:**
```
┌─────────────────────────────────────────────────────────┐
│                      gRPC Server                         │
│  - ScheduleDAG(dag_name, payload) → execution_id        │
│  - GetStatus(execution_id) → status                     │
│  - CancelExecution(execution_id) → ok                   │
│  - StreamEvents(execution_id) → stream<Event>           │
└────────────────────────┬────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────┐
│                     Scheduler                            │
│  - Continuous tick() loop                               │
│  - Multiple concurrent DAG executions                   │
│  - Receives triggers via Dispatcher                     │
└─────────────────────────────────────────────────────────┘
```

### Mode 3: Pub/Sub Mode (Async Messaging)

Event-driven architecture using message queues. Other services publish triggers, subscribe to events.

```
playground pubsub [--broker nats://localhost:4222]
```

**Use case:** Event-driven architecture, decoupled services, high-throughput

**Architecture:**
```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  External Svc A │     │  External Svc B │     │  External Svc C │
└────────┬────────┘     └────────┬────────┘     └────────┬────────┘
         │ publish               │ publish               │ subscribe
         ▼                       ▼                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Message Broker (NATS)                       │
│  triggers.* (incoming)          events.* (outgoing)             │
└───────────────────────┬─────────────────────┬───────────────────┘
                        │                     ▲
                        ▼                     │
┌─────────────────────────────────────────────────────────────────┐
│                     Playground Service                           │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────────────┐  │
│  │  Trigger    │───▶│  Dispatcher │───▶│     Scheduler       │  │
│  │  Listener   │    │             │    │                     │  │
│  └─────────────┘    └─────────────┘    └──────────┬──────────┘  │
│                                                    │             │
│                                        ┌──────────▼──────────┐  │
│                                        │   Event Publisher   │  │
│                                        └─────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

---

## Trigger & Dispatcher Validation

A key goal is validating the Dispatcher/Trigger API from DES-007. The playground tests both internal and external trigger sources.

### Trigger Types

| Type | Source | Example |
|------|--------|---------|
| **Internal/Managed** | Orchestration service owns the trigger | Cron schedule, file watcher, webhook endpoint |
| **External** | Other services fire triggers | Order service fires `order.created`, payment service fires `payment.completed` |

### Dispatcher Flow

```
External Service                    Playground Service
      │                                    │
      │  POST /triggers/order.created      │
      │  {order_id: "123", items: [...]}   │
      │ ──────────────────────────────────▶│
      │                                    │
      │                         ┌──────────▼──────────┐
      │                         │     Dispatcher      │
      │                         │  - Match trigger    │
      │                         │  - Find DAG         │
      │                         │  - Build payload    │
      │                         └──────────┬──────────┘
      │                                    │
      │                         ┌──────────▼──────────┐
      │                         │     Scheduler       │
      │                         │  - Execute DAG      │
      │                         └──────────┬──────────┘
      │                                    │
      │  Event: execution.started          │
      │ ◀──────────────────────────────────│
      │                                    │
      │  Event: task.completed (×N)        │
      │ ◀──────────────────────────────────│
      │                                    │
      │  Event: execution.completed        │
      │ ◀──────────────────────────────────│
```

### Questions to Validate

1. **Trigger → DAG mapping**: Is the current `#[dag(triggers = [...])]` attribute sufficient?
2. **Payload transformation**: How does trigger input become task input?
3. **Multiple DAGs per trigger**: Should one trigger be able to start multiple DAGs?
4. **Trigger acknowledgment**: Should triggers be ack'd before or after DAG completes?
5. **Dead letter queue**: What happens to triggers that fail to match a DAG?
6. **Idempotency**: How to handle duplicate triggers?

### Test Scenarios for Triggers

| Scenario | Description | Validates |
|----------|-------------|-----------|
| Simple trigger | External trigger starts a DAG | Basic trigger → DAG flow |
| Trigger with payload | Trigger payload passed to first task | Payload transformation |
| Unknown trigger | Trigger type not registered | Error handling, DLQ |
| Duplicate trigger | Same trigger ID sent twice | Idempotency handling |
| High-throughput triggers | 100 triggers/second | Dispatcher performance |
| Trigger timeout | DAG takes too long to start | Trigger acknowledgment |
| Multiple DAG triggers | One trigger starts 3 different DAGs | Fan-out pattern |

---

## Goals

1. **Comprehensive testing**: Exercise all orchestrator features
2. **Failure injection**: Simulate realistic failure scenarios
3. **Observability**: Real-time visibility into DAG execution
4. **Reproducibility**: Repeatable test scenarios for debugging
5. **Production-like**: Uses PostgresBackend for realistic persistence testing

---

## Test Scenarios

### 1. Basic Execution

| Scenario | Description | Validates |
|----------|-------------|-----------|
| Linear DAG | A → B → C (3 sequential tasks) | Dependency resolution, sequential execution |
| Diamond DAG | A → B,C → D (parallel branches merge) | Parallel execution, join handling |
| Wide fanout | A → B1..B10 → C (1 → 10 → 1) | Concurrency limits, parallel task handling |
| Deep chain | 20 sequential tasks | Long-running DAGs, state management |
| Single task | DAG with one task | Edge case: minimal DAG |

### 2. Failure & Recovery

| Scenario | Description | Validates |
|----------|-------------|-----------|
| Task failure | Task throws error, DAG should fail | Error propagation, dependent task cancellation |
| Resume from failure | Restart failed DAG, skip completed tasks | Resume logic, state persistence |
| Retry exhaustion | Task fails N times, then DAG fails | Retry configuration, max attempts |
| Exponential backoff | Verify retry delays increase correctly | RetryStrategy, delay_for() |
| Manual retry | User retries a failed DAG | Retry API, state reset |
| Scheduler crash | Kill scheduler mid-execution, restart | Crash recovery, state reconstruction |
| Partial completion | Some tasks complete, then failure | Mixed state handling |
| DAG-level retry | DAG fails, entire DAG retries | DagRetryConfig, max_attempts |
| Rollback on failure | Task fails, rollback tasks execute | `#[rollback_task]`, rollback flow |
| Rollback chain | Multiple rollback tasks in order | Rollback dependency order |
| Idempotent task resume | Resume, idempotent task re-runs safely | `is_idempotent` flag |
| Non-idempotent skip | Resume, non-idempotent task skipped | Skip completed non-idempotent |
| Always rerun task | Task with `always_rerun` re-executes | `always_rerun` flag |

### 3. Concurrency Issues

| Scenario | Description | Validates |
|----------|-------------|-----------|
| Multiple DAGs | Run 5 different DAGs simultaneously | Cross-DAG isolation, resource sharing |
| Same DAG × N | Trigger same DAG 10 times | Execution isolation, no state bleeding |
| Task timeout | Task exceeds timeout while others run | Timeout enforcement, partial failure |
| Cancel running | Cancel DAG mid-execution | Cancellation propagation, cleanup |
| Race: complete vs cancel | Task completes while being cancelled | Race condition handling |
| Concurrent state updates | Multiple tasks complete simultaneously | State consistency, locking |

### 4. Data Flow

| Scenario | Description | Validates |
|----------|-------------|-----------|
| Output → Input | Task A output becomes Task B input | Data passing between tasks |
| Large payload | 10MB JSON passed between tasks | Payload size handling |
| Output schema mismatch | Task outputs wrong type | Output schema validation |
| Input schema mismatch | Task receives wrong input type | Input schema validation |
| Missing dependency | Task expects input that doesn't exist | Dependency validation |
| Dep<T> extractor | Extract typed dependency output | `Dep<T>` extractor |
| Multiple Dep<T> | Task with multiple typed dependencies | Multi-dependency extraction |
| TaskContext access | Task accesses execution metadata | `TaskContext<D>` extractor |

### 5. Events & Messaging

| Scenario | Description | Validates |
|----------|-------------|-----------|
| DAG lifecycle events | DagStarted, DagCompleted, DagFailed emitted | DAG event emission |
| Task lifecycle events | TaskStarted, TaskCompleted, TaskFailed emitted | Task event emission |
| TaskRetrying event | Event emitted before retry delay | Retry event flow |
| TaskMessage custom | Task sends progress message | `EventSender.message()` |
| Event acknowledgment | Message acked by handler | `AcknowledgedEvent` |
| Ack timeout | Handler doesn't ack in 30s | `AckError::Timeout` |
| Event streaming | Stream events to client in real-time | StreamEvents RPC |

### 6. Edge Cases

| Scenario | Description | Validates |
|----------|-------------|-----------|
| Empty payload | DAG triggered with `{}` | Default handling |
| Circular dependency | A → B → A (should fail at registration) | Cycle detection |
| Orphan task | Task with no dependents or dependencies | Standalone task execution |
| All tasks fail | Every task in DAG fails | Total failure handling |
| Duplicate task names | Two tasks with same name | Name uniqueness enforcement |
| Task requires rollback | Non-idempotent without rollback | DagValidationError |

### 7. DAG Versioning

| Scenario | Description | Validates |
|----------|-------------|-----------|
| Resume with same version | Fail DAG, resume with unchanged code | Basic resume flow |
| Resume with compatible change | Add new task, resume old execution | Compatibility validation |
| Resume with incompatible change | Remove task that was pending, resume | Should fail with clear error |
| Deprecated task warning | Task marked `#[deprecated]`, run DAG | Warning emitted, still runs |
| Deprecated task in resume | Resume execution with newly deprecated task | Warning + continues |
| Version mismatch detection | Change task signature, try resume | Schema validation catches it |
| Multiple versions in flight | V1 running, deploy V2, trigger new DAG | Both run correctly, isolated |
| Rollback scenario | V2 fails, redeploy V1, resume | Handles version rollback |
| Task graph hash change | Structural change detected | task_graph_hash comparison |
| Get latest version | Registry returns highest version | `get_latest()` |
| Get latest minor | Registry returns latest minor for major | `get_latest_minor()` |

### 8. API Ergonomics

| Scenario | Description | Validates |
|----------|-------------|-----------|
| Define simple DAG | 3-task linear DAG with macros | Macro usability |
| Define DAG with typed I/O | Tasks with Input<T>, Dep<T> extractors | Type system ergonomics |
| Define trigger-activated DAG | DAG with `#[dag(triggers = [...])]` | Trigger binding pattern |
| Define rollback task | Task with `#[rollback_task]` | Rollback macro |
| Error handling in task | Task returns error, check message quality | Error ergonomics |
| Retryable vs Fatal errors | TaskError variants behave correctly | `TaskError` API |
| Debug failing DAG | Use status/logs to find failure | Debugging experience |
| Add new task to existing DAG | Modify DAG, redeploy | Development workflow |

### 9. Storage & Persistence

| Scenario | Description | Validates |
|----------|-------------|-----------|
| Execution persisted | DAG execution saved to Postgres | PostgresBackend |
| Task states persisted | Task states survive restart | State persistence |
| Query executions | Filter by status, DAG name | `query()` with Filter |
| Transaction rollback | Failed operation rolls back | StorageTransaction |
| Distributed lock | Two schedulers, one wins lock | StorageLock, LockGuard |
| Lock contention | Lock held, second waits/fails | Concurrent access |

### 10. Executor & Workers

| Scenario | Description | Validates |
|----------|-------------|-----------|
| LocalExecutor basic | Tasks run in tokio tasks | LocalExecutor |
| Concurrency limit | Max 4 tasks, 5th waits | `max_concurrency` |
| Task timeout | Task exceeds timeout, killed | `default_timeout` |
| Cancellation token | Task checks is_cancelled() | Cooperative cancel |
| Force cancel | Task doesn't respond, aborted | `cancel_task()` |
| Worker event flow | Worker → Transport → Executor | Transport layer |

### 11. Performance & Stress

| Scenario | Description | Validates |
|----------|-------------|-----------|
| Long-running DAG | DAG that takes 5+ minutes | Memory stability, no leaks |
| High throughput | 100 DAGs triggered in 1 minute | Scheduler performance |
| Tick latency | Measure time per tick() under load | Performance baseline |
| Memory profile | Monitor RSS over extended run | Memory leak detection |

---

## CLI Design

```
playground <command> [options]

DAEMON COMMANDS (start a service):
  server                 Start gRPC server (Server mode)
    --port 50051         gRPC port (default: 50051)
    --http-port 8080     HTTP port for health/metrics (default: 8080)
    --host 0.0.0.0       Bind address (default: 0.0.0.0)

  pubsub                 Start pub/sub listener (Pub/Sub mode)
    --broker <url>       Broker URL (default: nats://localhost:4222)
    --trigger-subject    Subject for incoming triggers (default: triggers.>)
    --event-subject      Subject for outgoing events (default: events.>)

CLIENT COMMANDS (work locally or against server):
  list                   List available test DAGs
  run <dag>              Run a DAG and watch progress
    --payload '{}'       JSON payload for the DAG
  status <run-id>        Show execution status
  resume <run-id>        Resume a failed execution
  cancel <run-id>        Cancel a running execution
  history                Show recent executions
  trigger <name>         Fire a trigger
    --payload '{}'       Trigger payload

EXECUTION MODE (for client commands):
  --mode local           Execute locally (default) - runs scheduler in-process
  --mode server          Execute via gRPC server
    --host localhost     Server host (default: localhost)
    --port 50051         Server port (default: 50051)

TEST SUITES (run grouped test scenarios from section "Test Scenarios"):
  test basic             Run basic execution scenarios (5 tests)
  test recovery          Run failure/recovery scenarios (13 tests)
  test concurrency       Run concurrency scenarios (6 tests)
  test triggers          Run trigger/dispatcher scenarios (7 tests)
  test events            Run event/messaging scenarios (7 tests)
  test versioning        Run DAG versioning scenarios (11 tests)
  test storage           Run storage/persistence scenarios (6 tests)
  test executor          Run executor/worker scenarios (6 tests)
  test ergonomics        Run API ergonomics scenarios (8 tests, interactive)
  test all               Run all test scenarios (~85 tests)
    --mode local|server  Run tests locally or against server

STRESS/CHAOS:
  chaos <scenario>       Run chaos test (inject failures)
  stress <scenario>      Run stress test (high load)

GLOBAL OPTIONS:
  -v, --verbose          Show detailed output
  --json                 Output in JSON format
  --no-color             Disable colored output
  --db <url>             Database URL (default: from DATABASE_URL env)
```

### Execution Modes

| Mode | Description | Use Case |
|------|-------------|----------|
| `--mode local` | Runs scheduler in-process, exits when done | Development, CI/CD, debugging |
| `--mode server` | Sends commands to running gRPC server | Integration testing, production-like |

**Key insight:** All DAGs are registered at compile time. Both local and server modes use the same DAG definitions - only the execution transport differs.

```bash
# Same DAG, different execution modes:

# Local: scheduler runs in CLI process
$ playground run order_workflow --payload '{"order_id": "123"}'

# Server: sends gRPC request to running server
$ playground run order_workflow --payload '{"order_id": "123"}' --mode server

# Server with custom host/port
$ playground run order_workflow --mode server --host 10.0.0.5 --port 9000
```

### Example Usage

#### CLI Mode (One-Shot)

```bash
# List available DAGs
$ playground list
Available DAGs:
  simple_pipeline   3 tasks, linear (A → B → C)
  diamond           4 tasks, diamond pattern
  wide_fanout       12 tasks, fan-out/fan-in
  order_workflow    5 tasks, triggered by order.created
  flaky_task        3 tasks, middle task fails 50%

# Run a DAG directly
$ playground run simple_pipeline
Starting DAG: simple_pipeline
Execution ID: 01234567-89ab-cdef-0123-456789abcdef

[00:00.0] ● task_a: Running...
[00:01.2] ✓ task_a: Completed (1.2s)
[00:01.2] ● task_b: Running...
[00:02.5] ✓ task_b: Completed (1.3s)
[00:02.5] ● task_c: Running...
[00:03.8] ✓ task_c: Completed (1.3s)

DAG completed successfully in 3.8s

# Run with payload
$ playground run order_workflow --payload '{"order_id": "ORD-123"}'
```

#### Server Mode (gRPC)

```bash
# Start the gRPC server
$ playground server --port 50051
Starting gRPC server on 0.0.0.0:50051
Starting HTTP server on 0.0.0.0:8080 (health + metrics)
Scheduler started, tick interval: 100ms
Ready to accept requests...

# In another terminal, use grpcurl or a client:
$ grpcurl -plaintext -d '{"dag_name": "order_workflow", "payload": "{\"order_id\": \"123\"}"}' \
    localhost:50051 playground.Orchestrator/ScheduleDAG
{
  "execution_id": "01234567-89ab-cdef-0123-456789abcdef"
}

# Stream events
$ grpcurl -plaintext -d '{"execution_id": "01234567-..."}' \
    localhost:50051 playground.Orchestrator/StreamEvents
{"event": "task_started", "task": "validate_order", ...}
{"event": "task_completed", "task": "validate_order", ...}
...
```

#### Pub/Sub Mode (NATS)

```bash
# Start NATS (if not running)
$ docker run -p 4222:4222 nats:latest

# Start playground in pub/sub mode
$ playground pubsub --broker nats://localhost:4222
Connected to NATS at nats://localhost:4222
Subscribed to triggers.>
Publishing events to events.>
Scheduler started, tick interval: 100ms
Waiting for triggers...

# In another terminal, publish a trigger
$ nats pub triggers.order.created '{"order_id": "ORD-456", "items": [...]}'

# Subscribe to events
$ nats sub 'events.>'
[events.execution.started] {"execution_id": "...", "dag": "order_workflow"}
[events.task.completed] {"task": "validate_order", ...}
[events.execution.completed] {"execution_id": "...", "status": "success"}
```

#### Trigger Testing

```bash
# Fire a trigger manually (works in all modes)
$ playground trigger order.created --payload '{"order_id": "TEST-001"}'
Trigger sent: order.created
Matched DAG: order_workflow
Execution ID: 01234567-89ab-cdef-0123-456789abcdef

# Run trigger test suite
$ playground test triggers
Running trigger tests...

[1/7] Simple trigger................. ✓ PASS
[2/7] Trigger with payload........... ✓ PASS
[3/7] Unknown trigger................ ✓ PASS (correctly rejected)
[4/7] Duplicate trigger.............. ✓ PASS (idempotent)
[5/7] High-throughput................ ✓ PASS (100/s sustained)
[6/7] Trigger timeout................ ✓ PASS
[7/7] Multiple DAG triggers.......... ✓ PASS

7/7 tests passed
```

#### Status & Recovery

```bash
# Check status
$ playground status 01234567-89ab-cdef-0123-456789abcdef
Execution: 01234567-89ab-cdef-0123-456789abcdef
DAG: order_workflow
Status: Failed
Started: 2025-12-12 16:30:00
Failed: 2025-12-12 16:30:15

Tasks:
  ✓ validate_order: Completed (1.2s)
  ✓ check_inventory: Completed (2.1s)
  ✗ charge_payment: Failed - "Payment gateway timeout"
  ○ send_confirmation: Pending (blocked)
  ○ update_analytics: Pending (blocked)

# Resume from failure
$ playground resume 01234567-89ab-cdef-0123-456789abcdef
Resuming execution from charge_payment...
[00:00.0] ○ validate_order: Skipped (completed)
[00:00.0] ○ check_inventory: Skipped (completed)
[00:00.0] ● charge_payment: Running (retry 1/3)...
...
```

---

## Test DAGs

### 1. simple_pipeline

```rust
#[dag(name = "simple_pipeline")]
struct SimplePipeline;

#[task(dag = "simple_pipeline")]
async fn task_a(ctx: TaskContext<()>) -> TaskResult<StepOutput> {
    sleep(Duration::from_secs(1)).await;
    Ok(StepOutput { message: "A done".into() })
}

#[task(dag = "simple_pipeline", depends_on = ["task_a"])]
async fn task_b(ctx: TaskContext<()>, input: Input<StepOutput>) -> TaskResult<StepOutput> {
    sleep(Duration::from_secs(1)).await;
    Ok(StepOutput { message: format!("B got: {}", input.message) })
}

#[task(dag = "simple_pipeline", depends_on = ["task_b"])]
async fn task_c(ctx: TaskContext<()>, input: Input<StepOutput>) -> TaskResult<StepOutput> {
    sleep(Duration::from_secs(1)).await;
    Ok(StepOutput { message: format!("C got: {}", input.message) })
}
```

### 2. diamond

```rust
#[dag(name = "diamond")]
struct DiamondDag;

#[task(dag = "diamond")]
async fn start(ctx: TaskContext<()>) -> TaskResult<Value> { ... }

#[task(dag = "diamond", depends_on = ["start"])]
async fn left_branch(ctx: TaskContext<()>) -> TaskResult<Value> { ... }

#[task(dag = "diamond", depends_on = ["start"])]
async fn right_branch(ctx: TaskContext<()>) -> TaskResult<Value> { ... }

#[task(dag = "diamond", depends_on = ["left_branch", "right_branch"])]
async fn join(ctx: TaskContext<()>) -> TaskResult<Value> { ... }
```

### 3. flaky_task

```rust
#[dag(name = "flaky_task")]
struct FlakyDag;

#[task(dag = "flaky_task")]
async fn setup(ctx: TaskContext<()>) -> TaskResult<Value> {
    Ok(json!({"ready": true}))
}

#[task(dag = "flaky_task", depends_on = ["setup"])]
async fn flaky(ctx: TaskContext<()>) -> TaskResult<Value> {
    // Fail 50% of the time
    if rand::random::<bool>() {
        Err(TaskError::new("random failure"))
    } else {
        Ok(json!({"success": true}))
    }
}

#[task(dag = "flaky_task", depends_on = ["flaky"])]
async fn cleanup(ctx: TaskContext<()>) -> TaskResult<Value> {
    Ok(json!({"cleaned": true}))
}
```

### 4. slow_pipeline

```rust
#[dag(name = "slow_pipeline")]
struct SlowPipeline;

#[task(dag = "slow_pipeline")]
async fn slow_a(ctx: TaskContext<()>) -> TaskResult<Value> {
    sleep(Duration::from_secs(10)).await;
    Ok(json!({"step": "a"}))
}

#[task(dag = "slow_pipeline", depends_on = ["slow_a"])]
async fn slow_b(ctx: TaskContext<()>) -> TaskResult<Value> {
    sleep(Duration::from_secs(10)).await;
    Ok(json!({"step": "b"}))
}

#[task(dag = "slow_pipeline", depends_on = ["slow_b"])]
async fn slow_c(ctx: TaskContext<()>) -> TaskResult<Value> {
    sleep(Duration::from_secs(10)).await;
    Ok(json!({"step": "c"}))
}
```

### 5. wide_fanout

```rust
#[dag(name = "wide_fanout")]
struct WideFanout;

#[task(dag = "wide_fanout")]
async fn source(ctx: TaskContext<()>) -> TaskResult<Value> { ... }

// 10 parallel workers
#[task(dag = "wide_fanout", depends_on = ["source"])]
async fn worker_1(ctx: TaskContext<()>) -> TaskResult<Value> { ... }
// ... worker_2 through worker_10

#[task(dag = "wide_fanout", depends_on = ["worker_1", "worker_2", ..., "worker_10"])]
async fn sink(ctx: TaskContext<()>) -> TaskResult<Value> { ... }
```

### 6. typed_io (typed inputs/outputs)

```rust
#[dag(name = "typed_io")]
struct TypedIoDag;

#[derive(TaskOutput)]
struct UserData {
    user_id: String,
    email: String,
    score: i32,
}

#[derive(TaskOutput)]
struct EnrichedUser {
    user: UserData,
    tier: String,
    discounts: Vec<String>,
}

#[task(dag = "typed_io")]
async fn fetch_user(ctx: TaskContext<()>) -> TaskResult<UserData> {
    Ok(UserData {
        user_id: "u123".into(),
        email: "user@example.com".into(),
        score: 85,
    })
}

#[task(dag = "typed_io", depends_on = ["fetch_user"])]
async fn enrich_user(
    ctx: TaskContext<()>,
    user: Dep<UserData>,  // typed dependency from fetch_user
) -> TaskResult<EnrichedUser> {
    let tier = if user.score > 80 { "gold" } else { "silver" };
    Ok(EnrichedUser {
        user: user.clone(),
        tier: tier.into(),
        discounts: vec!["WELCOME10".into()],
    })
}

#[task(dag = "typed_io", depends_on = ["enrich_user"])]
async fn send_notification(
    ctx: TaskContext<()>,
    enriched: Dep<EnrichedUser>,
) -> TaskResult<Value> {
    Ok(json!({"sent_to": enriched.user.email, "tier": enriched.tier}))
}
```

### 7. infra_deps (infrastructure dependencies)

```rust
#[dag(name = "infra_deps")]
struct InfraDag;

#[derive(TaskOutput)]
struct QueryResult {
    rows: Vec<serde_json::Value>,
    count: usize,
}

#[task(dag = "infra_deps")]
async fn query_database(
    ctx: TaskContext<()>,
    db: Dep<DatabasePool>,  // infrastructure dependency
) -> TaskResult<QueryResult> {
    let rows = db.query("SELECT * FROM users LIMIT 10").await?;
    Ok(QueryResult { count: rows.len(), rows })
}

#[task(dag = "infra_deps", depends_on = ["query_database"])]
async fn call_external_api(
    ctx: TaskContext<()>,
    query_result: Dep<QueryResult>,
    http: Dep<HttpClient>,  // infrastructure dependency
) -> TaskResult<Value> {
    let response = http.post("/api/sync")
        .json(&query_result.rows)
        .send()
        .await?;
    Ok(json!({"synced": query_result.count, "status": response.status()}))
}
```

### 8. order_workflow (trigger-activated)

```rust
// Trigger definition
#[derive(TriggerOutput)]
struct OrderCreatedTrigger {
    order_id: String,
    customer_id: String,
    items: Vec<OrderItem>,
    total: f64,
}

#[dag(name = "order_workflow", triggers = ["order.created"])]
struct OrderWorkflow;

#[derive(TaskOutput)]
struct ValidationResult {
    order_id: String,
    is_valid: bool,
    errors: Vec<String>,
}

#[task(dag = "order_workflow")]
async fn validate_order(
    ctx: TaskContext<()>,
    trigger: Input<OrderCreatedTrigger>,  // payload from trigger
) -> TaskResult<ValidationResult> {
    let errors = vec![];
    // validation logic...
    Ok(ValidationResult {
        order_id: trigger.order_id.clone(),
        is_valid: errors.is_empty(),
        errors,
    })
}

#[task(dag = "order_workflow", depends_on = ["validate_order"])]
async fn reserve_inventory(
    ctx: TaskContext<()>,
    trigger: Input<OrderCreatedTrigger>,
    validation: Dep<ValidationResult>,
    db: Dep<DatabasePool>,
) -> TaskResult<Value> {
    if !validation.is_valid {
        return Err(TaskError::fatal("Order validation failed"));
    }
    // reserve inventory...
    Ok(json!({"reserved": true, "order_id": trigger.order_id}))
}
```

### 9. multi_dep (multiple upstream dependencies)

```rust
#[dag(name = "multi_dep")]
struct MultiDepDag;

#[derive(TaskOutput)]
struct PriceData { base_price: f64 }

#[derive(TaskOutput)]
struct DiscountData { discount_percent: f64 }

#[derive(TaskOutput)]
struct TaxData { tax_rate: f64 }

#[task(dag = "multi_dep")]
async fn fetch_price(ctx: TaskContext<()>) -> TaskResult<PriceData> {
    Ok(PriceData { base_price: 100.0 })
}

#[task(dag = "multi_dep")]
async fn fetch_discount(ctx: TaskContext<()>) -> TaskResult<DiscountData> {
    Ok(DiscountData { discount_percent: 10.0 })
}

#[task(dag = "multi_dep")]
async fn fetch_tax(ctx: TaskContext<()>) -> TaskResult<TaxData> {
    Ok(TaxData { tax_rate: 8.5 })
}

#[task(dag = "multi_dep", depends_on = ["fetch_price", "fetch_discount", "fetch_tax"])]
async fn calculate_total(
    ctx: TaskContext<()>,
    price: Dep<PriceData>,
    discount: Dep<DiscountData>,
    tax: Dep<TaxData>,
) -> TaskResult<Value> {
    let discounted = price.base_price * (1.0 - discount.discount_percent / 100.0);
    let total = discounted * (1.0 + tax.tax_rate / 100.0);
    Ok(json!({"base": price.base_price, "discount": discount.discount_percent, "tax": tax.tax_rate, "total": total}))
}
```

### 10. rollback_flow (rollback tasks)

```rust
#[dag(name = "rollback_flow")]
struct RollbackDag;

#[derive(TaskOutput)]
struct PaymentResult {
    transaction_id: String,
    amount: f64,
}

#[task(dag = "rollback_flow")]
async fn charge_payment(
    ctx: TaskContext<()>,
    payments: Dep<PaymentClient>,
) -> TaskResult<PaymentResult> {
    let txn = payments.charge(100.0).await?;
    Ok(PaymentResult { transaction_id: txn.id, amount: 100.0 })
}

#[rollback_task(dag = "rollback_flow", for_task = "charge_payment")]
async fn refund_payment(
    ctx: TaskContext<()>,
    payment: Dep<PaymentResult>,
    payments: Dep<PaymentClient>,
) -> TaskResult<Value> {
    payments.refund(&payment.transaction_id).await?;
    Ok(json!({"refunded": payment.transaction_id}))
}

#[task(dag = "rollback_flow", depends_on = ["charge_payment"])]
async fn send_confirmation(
    ctx: TaskContext<()>,
    payment: Dep<PaymentResult>,
) -> TaskResult<Value> {
    // If this fails, refund_payment will be called
    Ok(json!({"confirmed": payment.transaction_id}))
}
```

---

## Architecture

```
apps/playground/
├── Cargo.toml
├── build.rs                 # Protobuf compilation
├── proto/
│   └── playground.proto     # gRPC service definition
├── infrastructure/
│   ├── docker-compose.yml   # PostgreSQL + NATS + Prometheus + Grafana
│   ├── prometheus.yml       # Prometheus scrape config
│   ├── grafana/
│   │   ├── dashboards/
│   │   │   └── playground.json  # Pre-built dashboard
│   │   └── datasources/
│   │       └── prometheus.yml   # Grafana datasource config
│   └── README.md            # Setup instructions
├── src/
│   ├── main.rs              # Entry point, clap CLI
│   ├── cli/
│   │   ├── mod.rs           # CLI module
│   │   ├── run.rs           # `run` command (CLI mode)
│   │   ├── server.rs        # `server` command (gRPC mode)
│   │   ├── pubsub.rs        # `pubsub` command (NATS mode)
│   │   ├── trigger.rs       # `trigger` command
│   │   ├── status.rs        # `status` command
│   │   ├── resume.rs        # `resume` command
│   │   ├── cancel.rs        # `cancel` command
│   │   ├── list.rs          # `list` command
│   │   ├── history.rs       # `history` command
│   │   └── test.rs          # `test` command (test suites)
│   ├── server/
│   │   ├── mod.rs           # gRPC server module
│   │   ├── grpc.rs          # gRPC service implementation
│   │   └── http.rs          # HTTP health/metrics endpoints
│   ├── pubsub/
│   │   ├── mod.rs           # Pub/sub module
│   │   ├── nats.rs          # NATS client implementation
│   │   └── events.rs        # Event publishing
│   ├── dags/
│   │   ├── mod.rs           # DAG module, exports all DAGs
│   │   ├── simple.rs        # simple_pipeline DAG
│   │   ├── diamond.rs       # diamond DAG
│   │   ├── fanout.rs        # wide_fanout DAG
│   │   ├── order.rs         # order_workflow DAG (trigger example)
│   │   ├── flaky.rs         # flaky_task DAG
│   │   └── slow.rs          # slow_pipeline DAG
│   ├── triggers/
│   │   ├── mod.rs           # Trigger definitions
│   │   └── order.rs         # order.created trigger
│   ├── runner.rs            # Scheduler runner (tick loop)
│   └── display.rs           # Progress display helpers
```

### Dependencies

```toml
[dependencies]
# Orchestrator
pergamini-orchestrator = { path = "../../libs/orchestrator", features = ["postgres"] }

# CLI
clap = { version = "4", features = ["derive"] }
colored = "2"
indicatif = "0.17"              # Progress bars

# Async runtime
tokio = { version = "1", features = ["full"] }

# gRPC (Server mode)
tonic = "0.12"
prost = "0.13"

# NATS (Pub/Sub mode)
async-nats = "0.37"

# HTTP (health/metrics)
axum = "0.7"

# Database
sqlx = { version = "0.8", features = ["runtime-tokio", "postgres"] }

# Serialization
serde = { version = "1", features = ["derive"] }
serde_json = "1"

# Utilities
uuid = { version = "1", features = ["v7"] }
dotenvy = "0.15"
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }

# Metrics
metrics = "0.23"
metrics-exporter-prometheus = "0.15"

[build-dependencies]
tonic-build = "0.12"
```

### Database Setup

The playground requires a running PostgreSQL instance:

```bash
# Start database (from repo root)
cd apps/api && just up-db

# Run migrations
DATABASE_URL=postgres://pergamini:pergamini_dev@localhost:5433/pergamini_dev \
  sqlx migrate run --source libs/orchestrator/migrations

# Run playground
DATABASE_URL=postgres://pergamini:pergamini_dev@localhost:5433/pergamini_dev \
  cargo run -p playground -- run simple_pipeline
```

The playground reads `DATABASE_URL` from environment or `.env` file.

### Infrastructure (docker-compose)

The playground has its own `infrastructure/` folder with all required services:

```yaml
# apps/playground/infrastructure/docker-compose.yml
services:
  postgres:
    image: postgres:16
    container_name: playground-postgres
    environment:
      POSTGRES_USER: playground
      POSTGRES_PASSWORD: playground_dev
      POSTGRES_DB: playground_dev
    ports:
      - "5434:5432"  # Different port to avoid conflicts with API
    volumes:
      - playground_postgres_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U playground"]
      interval: 5s
      timeout: 5s
      retries: 5

  nats:
    image: nats:2.10
    container_name: playground-nats
    ports:
      - "4222:4222"   # Client connections
      - "8222:8222"   # HTTP monitoring
    command: ["--jetstream", "--http_port", "8222"]
    healthcheck:
      test: ["CMD", "wget", "-q", "--spider", "http://localhost:8222/healthz"]
      interval: 5s
      timeout: 5s
      retries: 5

volumes:
  playground_postgres_data:
```

**Quick start:**

```bash
cd apps/playground/infrastructure
docker-compose up -d

# Verify services
docker-compose ps
curl http://localhost:8222/healthz  # NATS health

# Run playground
DATABASE_URL=postgres://playground:playground_dev@localhost:5434/playground_dev \
  cargo run -p playground -- run simple_pipeline
```

### Configuration

The playground uses environment variables and an optional config file for settings.

#### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `DATABASE_URL` | (required) | PostgreSQL connection string |
| `NATS_URL` | `nats://localhost:4222` | NATS broker URL |
| `GRPC_PORT` | `50051` | gRPC server port |
| `HTTP_PORT` | `8080` | HTTP server port (health/metrics) |
| `LOG_LEVEL` | `info` | Log level (trace, debug, info, warn, error) |
| `RUST_LOG` | - | Fine-grained log filtering |

#### NATS Configuration

```toml
# apps/playground/config/playground.toml

[nats]
url = "nats://localhost:4222"
# For authenticated connections:
# url = "nats://user:password@localhost:4222"

# Subject patterns
trigger_subject = "triggers.>"      # Subscribe to all triggers
event_subject = "events"            # Publish events to events.<type>

# JetStream settings (for durable subscriptions)
[nats.jetstream]
enabled = true
stream_name = "PLAYGROUND"
consumer_name = "playground-triggers"
ack_wait = "30s"                    # Time to wait for ack before redelivery
max_deliver = 3                     # Max redelivery attempts
```

#### Scheduler Configuration

```toml
[scheduler]
tick_interval_ms = 100              # How often to run tick()
max_concurrent_dags = 50            # Max DAGs running simultaneously

[scheduler.retry]
default_max_attempts = 3
default_initial_delay_ms = 1000
default_max_delay_ms = 60000
default_backoff_multiplier = 2.0
```

#### Executor Configuration

```toml
[executor]
type = "local"                      # "local" or "kubernetes" (future)
max_concurrency = 10                # Max concurrent tasks
default_timeout_secs = 300          # 5 minutes default task timeout

[executor.local]
# LocalExecutor-specific settings
task_buffer_size = 1000             # Event channel buffer
```

#### Database Configuration

```toml
[database]
url = "postgres://playground:playground_dev@localhost:5434/playground_dev"
max_connections = 10
min_connections = 2
acquire_timeout_secs = 30
idle_timeout_secs = 600
```

#### Example .env file

```bash
# apps/playground/.env
DATABASE_URL=postgres://playground:playground_dev@localhost:5434/playground_dev
NATS_URL=nats://localhost:4222
GRPC_PORT=50051
HTTP_PORT=8080
LOG_LEVEL=info
RUST_LOG=playground=debug,pergamini_orchestrator=debug
```

### Metrics & Observability

The playground exposes Prometheus metrics for performance measurement.

**Metrics endpoint:** `http://localhost:8080/metrics`

#### Key Metrics

**Scheduler Metrics:**

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `scheduler_tick_duration_seconds` | Histogram | - | Time spent in each tick() call |
| `scheduler_tick_total` | Counter | - | Total number of ticks |
| `scheduler_active_dags` | Gauge | - | Currently running DAGs |

**Task Metrics:**

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `task_execution_duration_seconds` | Histogram | dag, task | Task execution time |
| `task_executions_total` | Counter | dag, task, status | Total tasks executed |
| `task_failures_total` | Counter | dag, task, error_type | Task failures (retryable, fatal, timeout) |
| `task_retries_total` | Counter | dag, task | Number of retry attempts |
| `task_rollbacks_total` | Counter | dag, task | Rollback tasks executed |

**DAG Metrics:**

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `dag_execution_duration_seconds` | Histogram | dag | Total DAG execution time |
| `dag_executions_total` | Counter | dag, status | DAGs run (completed, failed, cancelled) |
| `dag_failures_total` | Counter | dag, reason | DAG failures (task_failed, timeout, cancelled) |
| `dag_retries_total` | Counter | dag | DAG-level retry attempts |

**Executor Metrics:**

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `executor_running_tasks` | Gauge | - | Currently running tasks |
| `executor_queue_depth` | Gauge | - | Tasks waiting to execute |
| `executor_task_timeouts_total` | Counter | dag, task | Tasks killed due to timeout |
| `executor_task_cancellations_total` | Counter | dag, task | Tasks cancelled |

**Trigger Metrics:**

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `trigger_dispatch_duration_seconds` | Histogram | trigger | Time to dispatch trigger to DAG |
| `triggers_total` | Counter | trigger, matched | Total triggers received |
| `triggers_failed_total` | Counter | trigger, reason | Failed triggers (no_match, validation, error) |

**Process Metrics:**

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `process_cpu_seconds_total` | Counter | - | Total CPU time consumed |
| `process_memory_bytes` | Gauge | - | Current memory usage (RSS) |
| `process_open_fds` | Gauge | - | Open file descriptors |
| `process_start_time_seconds` | Gauge | - | Process start timestamp |

#### Logging

The playground uses structured JSON logging via `tracing` + `tracing-subscriber`.

**Log Levels:**

| Level | Usage |
|-------|-------|
| `error` | Task failures, DAG failures, unrecoverable errors |
| `warn` | Retries, timeouts, deprecated task usage, validation warnings |
| `info` | DAG started/completed, task started/completed, triggers received |
| `debug` | Tick details, dependency resolution, state transitions |
| `trace` | Full payloads, detailed executor internals |

**Structured Fields:**

All log events include contextual fields for correlation:

```json
{
  "timestamp": "2025-12-13T10:30:00.123Z",
  "level": "info",
  "target": "playground::scheduler",
  "message": "Task completed",
  "execution_id": "01234567-89ab-cdef-0123-456789abcdef",
  "dag_name": "order_workflow",
  "task_name": "validate_order",
  "duration_ms": 1234,
  "span_id": "abc123",
  "trace_id": "xyz789"
}
```

**Key Log Events:**

| Event | Level | Fields |
|-------|-------|--------|
| `dag.started` | info | execution_id, dag_name, trigger_id? |
| `dag.completed` | info | execution_id, dag_name, duration_ms |
| `dag.failed` | error | execution_id, dag_name, reason, failed_task? |
| `task.started` | info | execution_id, dag_name, task_name |
| `task.completed` | info | execution_id, dag_name, task_name, duration_ms |
| `task.failed` | error | execution_id, dag_name, task_name, error, error_type |
| `task.retrying` | warn | execution_id, dag_name, task_name, attempt, max_attempts, delay_ms |
| `task.timeout` | warn | execution_id, dag_name, task_name, timeout_secs |
| `task.cancelled` | warn | execution_id, dag_name, task_name |
| `task.rollback` | info | execution_id, dag_name, task_name, for_task |
| `trigger.received` | info | trigger_id, trigger_name, matched_dag? |
| `trigger.failed` | warn | trigger_id, trigger_name, reason |
| `scheduler.tick` | debug | tick_number, active_dags, pending_tasks |
| `executor.spawn` | debug | execution_id, task_name |

**Configuration:**

```bash
# Environment variables
RUST_LOG=info                                    # Default level
RUST_LOG=playground=debug                        # Debug for playground only
RUST_LOG=playground::scheduler=trace             # Trace scheduler internals

# JSON output (for production)
LOG_FORMAT=json

# Pretty output (for development)
LOG_FORMAT=pretty
```

**Orchestrator Internal Logs:**

A key goal is evaluating the logging quality of `pergamini-orchestrator` itself. The playground helps answer:

| Question | How to Evaluate |
|----------|-----------------|
| Are scheduler logs useful for debugging? | Run failing DAGs, check if logs help identify root cause |
| Are log levels appropriate? | Verify info isn't too noisy, debug has enough detail |
| Are structured fields consistent? | Check all logs include execution_id, dag_name when relevant |
| Are errors actionable? | Verify error logs include enough context to fix issues |
| Is sensitive data excluded? | Check payloads aren't logged at info level |

**Orchestrator Log Targets to Monitor:**

```bash
# Enable orchestrator debug logs
RUST_LOG=pergamini_orchestrator=debug

# Fine-grained control
RUST_LOG=pergamini_orchestrator::scheduler=trace
RUST_LOG=pergamini_orchestrator::executor=debug
RUST_LOG=pergamini_orchestrator::storage=debug
RUST_LOG=pergamini_orchestrator::events=trace
```

**Expected Internal Log Events:**

| Module | Event | Level | Should Include |
|--------|-------|-------|----------------|
| scheduler | tick started | debug | tick_number, pending_count |
| scheduler | task dispatched | debug | execution_id, task_name |
| scheduler | dependency resolved | trace | task_name, deps_satisfied |
| executor | task spawned | debug | execution_id, task_name |
| executor | task completed | debug | execution_id, task_name, duration |
| executor | retry scheduled | info | task_name, attempt, delay |
| storage | transaction started | trace | operation |
| storage | lock acquired | debug | key, holder |
| events | event emitted | trace | event_type, execution_id |

**Log Quality Test Scenarios:**

| Scenario | Expected Logs | Validates |
|----------|---------------|-----------|
| Task fails with retries | Clear retry count, delays, final failure reason | Retry debugging |
| DAG cancelled mid-execution | Which tasks cancelled, cleanup actions | Cancel flow visibility |
| Resume after crash | State reconstruction steps, skipped tasks | Recovery debugging |
| Concurrent DAG conflict | Lock contention, resolution | Concurrency debugging |
| Schema validation failure | Field mismatch details, expected vs actual | Type error debugging |

**Log Aggregation (optional):**

For production-like testing, add Loki to docker-compose:

```yaml
  loki:
    image: grafana/loki:2.9.0
    ports:
      - "3100:3100"
    command: -config.file=/etc/loki/local-config.yaml

  promtail:
    image: grafana/promtail:2.9.0
    volumes:
      - /var/log:/var/log
      - ./promtail.yml:/etc/promtail/config.yml
    command: -config.file=/etc/promtail/config.yml
```

#### Docker-Compose with Prometheus + Grafana

```yaml
# Added to apps/playground/infrastructure/docker-compose.yml
  prometheus:
    image: prom/prometheus:v2.47.0
    container_name: playground-prometheus
    ports:
      - "9090:9090"
    volumes:
      - ./prometheus.yml:/etc/prometheus/prometheus.yml
      - prometheus_data:/prometheus
    command:
      - '--config.file=/etc/prometheus/prometheus.yml'
      - '--storage.tsdb.path=/prometheus'

  grafana:
    image: grafana/grafana:10.2.0
    container_name: playground-grafana
    ports:
      - "3000:3000"
    environment:
      - GF_SECURITY_ADMIN_PASSWORD=admin
      - GF_USERS_ALLOW_SIGN_UP=false
    volumes:
      - grafana_data:/var/lib/grafana
      - ./grafana/dashboards:/etc/grafana/provisioning/dashboards
      - ./grafana/datasources:/etc/grafana/provisioning/datasources

volumes:
  prometheus_data:
  grafana_data:
```

**Prometheus config:**
```yaml
# apps/playground/infrastructure/prometheus.yml
global:
  scrape_interval: 5s

scrape_configs:
  - job_name: 'playground'
    static_configs:
      - targets: ['host.docker.internal:8080']  # Playground HTTP port
```

#### Dependencies for Metrics

```toml
# Add to Cargo.toml
metrics = "0.23"
metrics-exporter-prometheus = "0.15"
```

#### Usage

```bash
# Start all infrastructure
cd apps/playground/infrastructure
docker-compose up -d

# Start playground server (exposes metrics on :8080)
playground server

# View raw metrics
curl http://localhost:8080/metrics

# Open Grafana dashboard
open http://localhost:3000  # admin/admin
```

#### Grafana Dashboard

Pre-built dashboard at `infrastructure/grafana/dashboards/playground.json` with:
- Scheduler tick latency (p50, p95, p99)
- Task execution times by DAG
- Throughput (tasks/sec, DAGs/sec)
- Error rates
- Memory usage over time
- Trigger dispatch latency

### What is NATS?

[NATS](https://nats.io) is a lightweight, high-performance messaging system:

| Feature | Description |
|---------|-------------|
| **Pub/Sub** | Services publish to subjects, others subscribe |
| **Request/Reply** | Synchronous request-response pattern |
| **JetStream** | Persistent messages, replay, exactly-once delivery |
| **Lightweight** | Single binary, no dependencies, <20MB memory |

**Why NATS for triggers?**
- Simpler than Kafka (no ZooKeeper, no partitions)
- Built-in request/reply for acknowledgments
- JetStream for durability when needed
- Great for event-driven architectures

**Example flow:**
```
Order Service                    Playground (pubsub mode)
     │                                    │
     │  nats.publish("triggers.order.created", payload)
     │ ──────────────────────────────────▶│
     │                                    │ dispatcher matches → order_workflow DAG
     │                                    │ scheduler executes DAG
     │  nats.subscribe("events.>")        │
     │ ◀──────────────────────────────────│ events.task.completed
     │ ◀──────────────────────────────────│ events.execution.completed
```

### gRPC Service Definition

```protobuf
// proto/playground.proto
syntax = "proto3";
package playground;

service Orchestrator {
  // Schedule a DAG for execution
  rpc ScheduleDAG(ScheduleRequest) returns (ScheduleResponse);

  // Get execution status
  rpc GetStatus(StatusRequest) returns (StatusResponse);

  // Cancel a running execution
  rpc CancelExecution(CancelRequest) returns (CancelResponse);

  // Resume a failed execution
  rpc ResumeExecution(ResumeRequest) returns (ResumeResponse);

  // Stream execution events
  rpc StreamEvents(StreamRequest) returns (stream Event);

  // Fire a trigger
  rpc FireTrigger(TriggerRequest) returns (TriggerResponse);

  // List available DAGs
  rpc ListDAGs(ListDAGsRequest) returns (ListDAGsResponse);
}

message ScheduleRequest {
  string dag_name = 1;
  string payload = 2;  // JSON payload
}

message ScheduleResponse {
  string execution_id = 1;
}

message StatusRequest {
  string execution_id = 1;
}

message StatusResponse {
  string execution_id = 1;
  string dag_name = 2;
  string dag_version = 3;
  string status = 4;  // Pending, Running, Completed, Failed, Cancelled
  optional string reason = 5;  // Why failed/cancelled (e.g., "task_failed:validate_order", "user_cancelled", "timeout")
  string started_at = 6;
  optional string completed_at = 7;
  optional uint64 duration_ms = 8;
  DagGraph graph = 9;  // Full DAG structure for visualization
  repeated TaskStatus tasks = 10;
}

// DAG structure for graph visualization
message DagGraph {
  repeated TaskNode nodes = 1;
  repeated TaskEdge edges = 2;
}

message TaskNode {
  string name = 1;
  bool is_rollback = 2;
  optional string rollback_for = 3;  // If rollback, which task it's for
}

message TaskEdge {
  string from_task = 1;
  string to_task = 2;
}

message TaskStatus {
  string task_execution_id = 1;  // Unique ID for this task execution
  string name = 2;
  string status = 3;  // Pending, Running, Completed, Failed, Skipped, Cancelled
  optional string reason = 4;  // Why failed/skipped/cancelled (e.g., "timeout", "dependency_failed", "user_cancelled")
  optional string error = 5;  // Error message if failed
  optional string error_type = 6;  // Retryable, Fatal, Timeout
  optional uint64 duration_ms = 7;
  optional uint32 attempt = 8;  // Current attempt number
  optional uint32 max_attempts = 9;
  optional string started_at = 10;
  optional string completed_at = 11;
  repeated string dependencies = 12;  // Task names this depends on
  optional string output_schema = 13;  // JSON schema of output type
}

message StreamRequest {
  string execution_id = 1;
}

message Event {
  string event_type = 1;
  string execution_id = 2;
  optional string task_name = 3;
  string timestamp = 4;
  string data = 5;  // JSON
}

message TriggerRequest {
  string trigger_name = 1;
  string payload = 2;
}

message TriggerResponse {
  string trigger_id = 1;
  repeated string execution_ids = 2;  // DAGs started by trigger
}

// ... other messages
```

---

## Implementation Tasks

### Phase 1: Core Infrastructure

| Task | Description | Priority |
|------|-------------|----------|
| DES008-01 | Create playground crate structure | High |
| DES008-02 | Add infrastructure/ with docker-compose (Postgres + NATS) | High |
| DES008-03 | Implement CLI with clap (mode selection) | High |
| DES008-04 | Implement scheduler runner (tick loop) | High |
| DES008-05 | Implement progress display helpers | High |

### Phase 2: CLI Mode

| Task | Description | Priority |
|------|-------------|----------|
| DES008-06 | Implement `list` command | High |
| DES008-07 | Implement `run` command with progress display | High |
| DES008-08 | Implement `status` command | High |
| DES008-09 | Implement `resume` command | High |
| DES008-10 | Implement `cancel` command | Medium |
| DES008-11 | Implement `history` command | Low |

### Phase 3: Test DAGs

| Task | Description | Priority |
|------|-------------|----------|
| DES008-12 | Create simple_pipeline DAG (linear topology) | High |
| DES008-13 | Create diamond DAG (parallel + join) | High |
| DES008-14 | Create flaky_task DAG (retry testing) | High |
| DES008-15 | Create slow_pipeline DAG (timeout testing) | High |
| DES008-16 | Create wide_fanout DAG (concurrency) | High |
| DES008-17 | Create typed_io DAG (`#[derive(TaskOutput)]`, `Dep<T>`) | High |
| DES008-18 | Create infra_deps DAG (`Dep<DatabasePool>`, `Dep<HttpClient>`) | High |
| DES008-19 | Create order_workflow DAG (trigger-activated) | High |
| DES008-20 | Create multi_dep DAG (3+ upstream deps) | High |
| DES008-21 | Create rollback_flow DAG (`#[rollback_task]`) | High |

### Phase 4: Server Mode (gRPC)

| Task | Description | Priority |
|------|-------------|----------|
| DES008-22 | Define playground.proto | High |
| DES008-23 | Implement gRPC server scaffold | High |
| DES008-24 | Implement ScheduleDAG RPC | High |
| DES008-25 | Implement GetStatus RPC | High |
| DES008-26 | Implement StreamEvents RPC (streaming) | High |
| DES008-27 | Implement CancelExecution RPC | Medium |
| DES008-28 | Implement ResumeExecution RPC | Medium |
| DES008-29 | Implement FireTrigger RPC | High |
| DES008-30 | Add HTTP health/metrics endpoint | Low |

### Phase 5: Pub/Sub Mode (NATS)

| Task | Description | Priority |
|------|-------------|----------|
| DES008-31 | Implement NATS connection management | High |
| DES008-32 | Implement trigger listener (subscribe) | High |
| DES008-33 | Implement event publisher (publish) | High |
| DES008-34 | Implement trigger → Dispatcher integration | High |
| DES008-35 | Add docker-compose with NATS | Medium |

### Phase 6: Triggers

| Task | Description | Priority |
|------|-------------|----------|
| DES008-36 | Define order.created trigger | High |
| DES008-37 | Implement `trigger` command | High |
| DES008-38 | Test trigger → DAG matching | High |
| DES008-39 | Test payload transformation | High |

### Phase 7: Metrics & Observability

| Task | Description | Priority |
|------|-------------|----------|
| DES008-40 | Add Prometheus + Grafana to docker-compose | High |
| DES008-41 | Implement /metrics endpoint with prometheus exporter | High |
| DES008-42 | Add scheduler metrics (tick duration, count) | High |
| DES008-43 | Add task/DAG execution metrics | High |
| DES008-44 | Add trigger dispatch metrics | Medium |
| DES008-45 | Create Grafana dashboard JSON | Medium |

### Phase 8: Test Suites

| Task | Description | Priority |
|------|-------------|----------|
| DES008-46 | Implement `test basic` suite | High |
| DES008-47 | Implement `test recovery` suite (retry, rollback, resume) | High |
| DES008-48 | Implement `test concurrency` suite | High |
| DES008-49 | Implement `test triggers` suite | High |
| DES008-50 | Implement `test events` suite | High |
| DES008-51 | Implement `test versioning` suite | High |
| DES008-52 | Implement `test storage` suite | High |
| DES008-53 | Implement `test executor` suite | High |
| DES008-54 | Implement `test ergonomics` suite | Medium |
| DES008-55 | Implement chaos/stress commands | Low |

---

## Gaps & Findings Document

During implementation, maintain a separate document to track discovered issues:

**Location:** `docs/pctl/designs/008-playground-gaps.md`

### Document Structure

```markdown
# DES-008 Playground: Gaps & Findings

## Summary
| Status | Count |
|--------|-------|
| Fixed | X |
| Deferred | X |
| Won't Fix | X |

## Gaps

| ID | Area | Summary | Resolution | Priority | Details |
|----|------|---------|------------|----------|---------|
| GAP-001 | Scheduler | Tick timeout not reported | Deferred | Medium | [1] |
| GAP-002 | Events | Missing ack timeout event | Fixed | High | [2] |

> [1] **GAP-001:** When tick() takes >1s, no warning event. Makes debugging slow ticks difficult.
> Action: Add scheduler.tick_slow event in future iteration.
>
> [2] **GAP-002:** AckError::Timeout event wasn't being emitted. Fixed in DES008-38.

## API Ergonomics Findings

| Pattern | Verdict | Notes |
|---------|---------|-------|
| `Dep<T>` syntax | ✓ Good | Intuitive dependency injection |
| Error messages | ✗ Needs work | [1] |
| `#[rollback_task]` | ✓ Good | Clear association with parent task |

> [1] TaskError doesn't include task name automatically. Consider adding `.with_task()` builder.

## Log Quality Findings

| Module | Issue | Fixed? | Notes |
|--------|-------|--------|-------|
| scheduler | Missing execution_id in tick logs | Yes | Fixed in DES008-42 |
| executor | No log on task spawn | No | [1] |

> [1] Would help debugging concurrency issues. Deferred to future.

## Trigger Questions Answered

| Question | Answer |
|----------|--------|
| Is `#[dag(triggers = [...])]` sufficient? | Yes |
| How does trigger input become task input? | Via `Input<T>` extractor |
| Should one trigger start multiple DAGs? | Yes, supported |
| Ack before or after DAG completes? | Before (on dispatch) |
| What happens to unmatched triggers? | [1] |
| How to handle duplicate triggers? | [2] |

> [1] Logged as warning, dropped. Consider DLQ for production.
> [2] Deduplication via trigger_id. Configurable window.
```

### When to Update

- **During implementation:** Add gaps as discovered
- **After fixing:** Update resolution status
- **End of phase:** Review and prioritize deferred items

---

## Errors Document

Track bugs and errors discovered during implementation in a separate document:

**Location:** `docs/pctl/designs/008-playground-errors.md`

### Document Structure

```markdown
# DES-008 Playground: Errors

## Summary
| Status | Count |
|--------|-------|
| Open | X |
| Fixed | X |
| Won't Fix | X |

## Errors

| ID | Severity | Component | Summary | Status | Details |
|----|----------|-----------|---------|--------|---------|
| ERR-001 | Critical | Scheduler | Deadlock on concurrent cancel | Fixed | [1] |
| ERR-002 | High | Storage | Transaction not rolled back on panic | Open | [2] |
| ERR-003 | Medium | Executor | Timeout not enforced for sync tasks | Fixed | [3] |

> [1] **ERR-001:** Two concurrent cancel requests caused deadlock in running_tasks mutex.
> Root cause: Nested lock acquisition. Fixed by restructuring lock order in DES008-27.
>
> [2] **ERR-002:** When task panics mid-transaction, changes aren't rolled back.
> Repro: Run `panic_task` DAG. Workaround: Use catch_unwind. Fix pending.
>
> [3] **ERR-003:** Tasks using blocking I/O bypassed tokio timeout.
> Fixed by wrapping in spawn_blocking with separate timeout.

## By Component

### Scheduler
- ERR-001: Deadlock on concurrent cancel (Fixed)

### Storage
- ERR-002: Transaction rollback on panic (Open)

### Executor
- ERR-003: Sync task timeout (Fixed)
```

### Error Template

| Field | Description |
|-------|-------------|
| **ID** | ERR-XXX |
| **Severity** | Critical / High / Medium / Low |
| **Component** | Scheduler / Executor / Storage / Triggers / Events |
| **Summary** | One-line description |
| **Repro** | How to reproduce |
| **Root Cause** | Why it happened |
| **Fix** | What was done or needs to be done |
| **Related Task** | DES008-XX |

---

## Success Criteria

### CLI Mode
- [ ] All basic execution scenarios pass
- [ ] Resume correctly skips completed tasks
- [ ] Cancel stops in-flight tasks
- [ ] Progress display shows real-time updates

### Server Mode (gRPC)
- [ ] gRPC server starts and accepts connections
- [ ] ScheduleDAG creates execution and returns ID
- [ ] StreamEvents delivers real-time task events
- [ ] Multiple concurrent clients work correctly

### Pub/Sub Mode (NATS)
- [ ] Connects to NATS broker
- [ ] Receives triggers and starts DAGs
- [ ] Publishes events to correct subjects
- [ ] Handles broker disconnection gracefully

### Triggers & Dispatcher
- [ ] Triggers correctly match to DAGs
- [ ] Payload transformation works
- [ ] Unknown triggers are rejected cleanly
- [ ] High-throughput triggers don't drop messages

### General
- [ ] Multiple concurrent DAGs don't interfere
- [ ] No memory leaks in extended runs
- [ ] Clear error messages for failure scenarios
- [ ] Dispatcher/Trigger API questions answered (see Questions to Validate)

### Early Detection (the more, the better)
- [ ] Gaps documented in `008-playground-gaps.md`
- [ ] Errors documented in `008-playground-errors.md`
- [ ] API ergonomics issues identified before console service
- [ ] Log quality issues caught and fixed in orchestrator
- [ ] Edge cases discovered through test scenarios
- [ ] Concurrency bugs exposed under stress testing
- [ ] Performance bottlenecks identified via metrics

> **Note:** Finding more issues during playground testing is a success, not a failure.
> Every gap and error caught here is one less bug in production.

---

## Future Enhancements

1. **TUI mode**: Real-time dashboard with task graph visualization (ratatui)
2. **Metrics export**: Prometheus metrics for performance analysis
3. **Replay mode**: Replay a recorded execution for debugging
4. **Distributed testing**: Test with K8sExecutor once DES-006 is complete
