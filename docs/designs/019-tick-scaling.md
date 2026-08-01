---
title: "DES-019: Tick Loop Scaling & Distributed Scheduling"
date: 2026-02-07
status: draft
iteration: 2
author: Esteban Dorador <me@estebandorador.dev>
tags: [design, orchestrator, scaling, distributed, performance, scheduling, event-driven]
priority: medium
related_adrs: []
related_designs: [DES-002, DES-004, DES-017, DES-018]
trackId: F7
changelog:
  - 2026-02-07 (v1): Initial draft from stress testing findings
  - 2026-02-07 (v2): Refined to event-driven model with execution buffer, ownership + heartbeat, StorageBackend trait extension
  - 2026-02-07 (v3): Generic document-level ownership — claim/renew/release on StorageBackend, owner_id + lease_until as table columns
---

# DES-019: Tick Loop Scaling & Distributed Scheduling

## Overview

Stress testing with the bench command (DES-018) revealed a fundamental scaling bottleneck in the orchestrator's tick loop. Under aggressive exponential load (100 DAGs/min base rate scaling over 10 minutes), the system accumulated ~3,780 non-terminal DAG executions and exhausted the Postgres connection pool. The root cause is the O(N) query pattern in the tick loop: each tick iterates all non-terminal executions, issuing multiple queries per execution.

This design replaces the polling tick loop with an **event-driven model** backed by an **execution buffer** with **ownership and heartbeats**. The model works identically for single-process and multi-process deployments — the only difference is whether multiple processes compete for claiming.

**Current status**: The orchestrator handles moderate load well. This design is forward-looking — we don't need this level of scale yet, but the architecture should be ready when we get there.

## Goals

1. Document the tick loop bottleneck discovered during stress testing
2. Replace the O(N) polling tick loop with an O(K) event-driven model (K = executions with pending work)
3. Add ownership + heartbeat mechanism to the `StorageBackend` trait for distributed scheduling
4. Keep the architecture backend-agnostic (Postgres, Redis, in-memory all supported)
5. Ensure crash recovery works through lease expiry + `verify_and_repair()`
6. Each DAG execution runs entirely within one process (no cross-process task coordination)

## Non-Goals

- Task-level distribution (splitting a single DAG's tasks across processes)
- Implementing this now — this is a design for future work
- Changing the storage schema (ownership fields are additive)
- Optimizing individual query performance

---

## Problem Analysis

### Stress Test Setup

Using the bench command (DES-018) with exponential rate scaling:

```
bench exp:100 --dags diamond,pipeline,fan_out --from 30 --duration 10m
```

Total submissions over 10 minutes: ~3,780 DAGs.

### Observed Behavior

| Time | Pending DAGs | Running DAGs | Symptom |
|------|-------------|-------------|---------|
| 0-2 min | 0-10 | 4 | Normal: executor at max_parallelism=4 |
| 2-5 min | 50-200 | 4 | Backlog growing, tick duration increasing |
| 5-8 min | 500-1500 | 4 | Tick duration >1s, Postgres pool warnings |
| 8-10 min | 2112 | 1668 | Pool exhausted, processing stalled |

### Root Cause: O(N) Tick Loop

The current tick loop in `orchestrator.rs` (lines 161-242):

```rust
loop {
    scheduler.process_events().await;                    // drain executor channel
    let executions = scheduler.list_non_terminal().await; // ALL non-terminal
    for execution in &executions {
        scheduler.tick(&execution.id).await;              // 2-5 queries each
    }
    // sleep if no work done
}
```

With N non-terminal executions: `queries_per_tick = 2 + 5N`. At 3,780 executions: **~18,900 queries per tick cycle**.

### The Vicious Cycle

```
More pending DAGs → Longer tick cycles → More DAGs arrive during tick
→ Even more pending → Even longer ticks → ... → Pool exhaustion
```

### Industry Research

We studied how existing orchestrators handle this:

| System | Model | Key Mechanism |
|--------|-------|---------------|
| **Apache Airflow** | DB-as-coordinator, active-active schedulers | `FOR UPDATE SKIP LOCKED` for claiming, heartbeat-based liveness, orphan sweep |
| **Temporal** | Hash-based shard ownership, single writer per shard | RangeID fencing, transfer/timer queues (transactional outbox) |
| **Netflix Conductor** | Event-driven decider, queue-based | Re-evaluates only on task completion events, long-poll workers |
| **Celery** | Message broker (Redis/RabbitMQ) | Push-based task distribution, broker handles queuing |
| **Sidekiq** | Redis sorted sets | `ZRANGEBYSCORE` for O(log N) ready-job retrieval |

**Key insight from Airflow**: They use `FOR UPDATE SKIP LOCKED` only for a **short critical section** — claim the rows, set `owner_id`, commit immediately. The ownership is a column, not a held lock. Crash recovery uses heartbeat-based liveness detection + periodic orphan sweep.

**Key insight from Conductor**: The decider only re-evaluates a workflow when an event arrives (task completed, etc.) — not on a polling loop. This is O(events), not O(executions).

**Our model differs from Airflow** in that Airflow schedules workflows on a cron basis (scanning for what's due), while our orchestrator processes DAGs submitted on-demand via gRPC. But once submitted, the claim/own/tick/recover model is the same.

---

## Chosen Approach: Event-Driven Execution Buffer

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                     Orchestrator Process                         │
│                                                                   │
│  ┌─────────────────────────────────────────────────────────┐     │
│  │              Scheduler<B, E>                              │     │
│  │                                                           │     │
│  │  ┌─────────────────────────────────────────────────────┐ │     │
│  │  │            ExecutionBuffer                           │ │     │
│  │  │                                                       │ │     │
│  │  │  owned: HashMap<ExecutionId, OwnedExecution>         │ │     │
│  │  │  ready: BTreeSet<(DateTime, ExecutionId)>            │ │     │
│  │  │                                                       │ │     │
│  │  │  Owned = all executions this process is responsible  │ │     │
│  │  │  Ready = subset that needs ticking NOW               │ │     │
│  │  └─────────────────────────────────────────────────────┘ │     │
│  │                                                           │     │
│  │  ┌────────────┐  ┌────────────┐  ┌────────────────────┐ │     │
│  │  │  Claimer   │  │ Heartbeat  │  │ process_events()   │ │     │
│  │  │            │  │            │  │                    │ │     │
│  │  │ Fills      │  │ Extends    │  │ Drains executor    │ │     │
│  │  │ buffer     │  │ leases     │  │ channel, returns   │ │     │
│  │  │ from DB    │  │ every 10s  │  │ affected exec IDs  │ │     │
│  │  └─────┬──────┘  └─────┬──────┘  └────────┬───────────┘ │     │
│  │        │ notify         │                  │ notify       │     │
│  │        ▼                │                  ▼              │     │
│  │  ┌─────────────────────────────────────────────────────┐ │     │
│  │  │                   Notify                             │ │     │
│  │  └─────────────────────────────────────────────────────┘ │     │
│  └──────────────────────────────────────────────────────────┘     │
│                              │                                     │
│                              ▼                                     │
│  ┌──────────────────────────────────────────────────────────┐     │
│  │                    Tick Loop                               │     │
│  │                                                            │     │
│  │  loop {                                                    │     │
│  │      scheduler.wait_for_ready().await;                    │     │
│  │      scheduler.process_events().await;                    │     │
│  │      while let Some(exec_id) = scheduler.poll_execution() │     │
│  │          scheduler.tick(&exec_id).await;                  │     │
│  │      }                                                    │     │
│  │  }                                                        │     │
│  └──────────────────────────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────────┘
```

### Core Data Structure: ExecutionBuffer

```rust
use std::collections::{BTreeSet, HashMap};
use chrono::{DateTime, Utc};

struct ExecutionBuffer {
    /// All executions owned by this process (stays until terminal)
    owned: HashMap<ExecutionId, OwnedExecution>,

    /// Subset that needs ticking NOW, ordered oldest-first
    /// BTreeSet provides: O(log n) insert, O(1) pop_first, automatic dedup
    ready: BTreeSet<(DateTime<Utc>, ExecutionId)>,

    /// Notifier to wake the tick loop
    notify: Arc<Notify>,

    /// Maximum buffer size (K)
    max_size: usize,
}

struct OwnedExecution {
    dag_name: String,
    created_at: DateTime<Utc>,
    status: DagStatus,
}

impl ExecutionBuffer {
    /// Mark an execution as needing a tick.
    /// BTreeSet deduplicates — if already ready, this is a no-op.
    fn mark_ready(&mut self, exec_id: ExecutionId) {
        if let Some(entry) = self.owned.get(&exec_id) {
            self.ready.insert((entry.created_at, exec_id));
            self.notify.notify_one();
        }
    }

    /// Pop the oldest ready execution (queue semantics via pop_first).
    fn poll(&mut self) -> Option<ExecutionId> {
        let (_, exec_id) = self.ready.pop_first()?;
        Some(exec_id)
    }

    /// Add a newly claimed execution.
    fn insert(&mut self, exec_id: ExecutionId, execution: OwnedExecution) {
        self.owned.insert(exec_id, execution);
        self.mark_ready(exec_id); // New executions need initial tick
    }

    /// Remove a terminal execution.
    fn remove(&mut self, exec_id: &ExecutionId) {
        self.owned.remove(exec_id);
        // ready set cleaned lazily (poll skips removed entries)
    }

    /// How many more executions can we claim?
    fn available_capacity(&self) -> usize {
        self.max_size.saturating_sub(self.owned.len())
    }
}
```

### Execution Lifecycle in the Buffer

```
1. Claimer claims exec_42        → owned: {42}    ready: {42}
2. Tick loop polls exec_42       → owned: {42}    ready: {}
   └── dispatches task_a, task_b
3. ... tick loop blocks (no ready entries) ...
4. task_a completes (event)      → owned: {42}    ready: {42}
5. Tick loop polls exec_42       → owned: {42}    ready: {}
   └── dispatches task_c (task_b still running)
6. task_b completes (event)      → owned: {42}    ready: {42}
7. task_c completes (event)      → owned: {42}    ready: {42}  ← BTreeSet deduplicates
8. Tick loop polls exec_42       → owned: {42}    ready: {}
   └── all tasks done → DAG terminal
9. Remove + release ownership    → owned: {}      ready: {}
```

### Three Concurrent Loops

All three run inside the `Scheduler`, spawned on initialization:

#### 1. Claimer Loop

Fills the buffer with unowned/expired-lease executions from the database.

```rust
// Spawned by Scheduler on init
loop {
    let capacity = buffer.available_capacity();
    if capacity > 0 {
        let claimed: Vec<DagExecution> = backend.claim(
            "dag_executions",
            &Filter::status_in(NON_TERMINAL_STATUSES),
            &owner_id,
            capacity,
            lease_ttl,
        ).await?;

        for exec in claimed {
            buffer.insert(exec.id, OwnedExecution { ... });
        }
    }

    // Extend leases for all executions we own
    backend.renew("dag_executions", &owner_id, lease_ttl).await?;

    sleep(claim_interval).await;
}
```

#### 2. Tick Loop (in Orchestrator::start)

Event-driven — blocks until there's work to do.

```rust
loop {
    // Block until notified (no busy polling)
    scheduler.wait_for_ready().await;

    // Drain executor events, get affected execution IDs
    let affected = scheduler.process_events().await?;
    for exec_id in affected {
        buffer.mark_ready(exec_id);
    }

    // Tick all ready executions, oldest first
    while let Some(exec_id) = buffer.poll() {
        let tick_span = debug_span!("scheduler::tick",
            execution_id = %exec_id,
        );
        match scheduler.tick(&exec_id).instrument(tick_span).await {
            Ok(did_work) => { /* ... */ }
            Err(e) => error!(error = %e, "tick failed"),
        }

        // If terminal, remove from buffer and release ownership
        if is_terminal(&exec_id).await {
            buffer.remove(&exec_id);
            backend.release("dag_executions", &exec_id.to_string()).await?;
        }
    }
}
```

#### 3. Heartbeat Loop

Batch-extends leases for all owned executions.

```rust
loop {
    sleep(heartbeat_interval).await;  // every 10s
    backend.renew("dag_executions", &owner_id, lease_ttl).await?;
}
```

### Integration with Existing Code

#### Changes to `process_events()`

Currently returns `usize` (count). Change to return affected execution IDs:

```rust
// Before (handlers.rs):
pub async fn process_events(&self) -> DagResult<usize> {
    let mut count = 0;
    while let Some(event) = event_rx.try_recv() {
        self.handle_event(&event).await?;
        count += 1;
    }
    Ok(count)
}

// After:
pub async fn process_events(&self) -> DagResult<Vec<ExecutionId>> {
    let mut affected = Vec::new();
    while let Some(event) = event_rx.try_recv() {
        // Events already carry execution_id (TaskCompleted, TaskFailed, TaskStarted)
        if let Some(exec_id) = event.execution_id() {
            affected.push(exec_id);
        }
        self.handle_event(&event).await?;
    }
    Ok(affected)
}
```

Events already carry `execution_id` — `TaskStarted`, `TaskCompleted`, `TaskFailed` all include it. No schema changes needed.

#### Changes to `schedule()`

Currently wakes the tick loop via executor's notifier. With the buffer model, new submissions also go through the claimer (write to DB → claimer picks up on next cycle). For immediate processing, `schedule()` can directly insert into the buffer if the process has capacity:

```rust
pub async fn schedule(&self, dag: &Dag) -> Result<Uuid, OrchestratorError> {
    let execution_id = self.inner.scheduler.schedule(dag).await?;

    // If we have buffer capacity, own it immediately (skip claim cycle)
    if self.inner.scheduler.buffer_has_capacity() {
        self.inner.scheduler.buffer_insert(execution_id, ...);
    }

    // Wake tick loop
    self.inner.scheduler.notify();

    Ok(execution_id)
}
```

This provides instant scheduling for the common case (process receiving the gRPC request owns the execution) while the claimer handles overflow and redistribution.

#### Schema Change: Document Metadata as First-Class Columns

The document store treats `created_at`, `updated_at`, `owner_id`, and `lease_until` as **document metadata** — managed by the backend, not by application code inside the jsonb `data` field. Postgres already has `created_at`/`updated_at` as columns; we add `owner_id`/`lease_until` to complete the set.

**Migration:**

```sql
ALTER TABLE orchestrator.documents
ADD COLUMN owner_id VARCHAR(255),
ADD COLUMN lease_until TIMESTAMPTZ;

-- Efficient lookup for claiming: find unowned or expired-lease documents
CREATE INDEX idx_orchestrator_documents_ownership
    ON orchestrator.documents(collection, owner_id, lease_until);
```

**InMemoryBackend** currently stores just `Vec<u8>`. It needs the same metadata:

```rust
/// Document with backend-managed metadata.
struct StoredDocument {
    data: Vec<u8>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    owner_id: Option<String>,
    lease_until: Option<DateTime<Utc>>,
}

pub struct InMemoryBackend {
    /// Collection → Key → StoredDocument
    data: Arc<RwLock<HashMap<String, HashMap<String, StoredDocument>>>>,
    locks: Arc<RwLock<HashMap<String, Instant>>>,
}
```

This ensures all backends can order by `created_at` in claims, track ownership, and manage leases — not just Postgres. The document store remains generic: any collection gets metadata + ownership for free.

#### Changes to `StorageBackend` Trait

Three new generic methods — same philosophy as `query`, `get`, `set`:

```rust
#[async_trait]
pub trait StorageBackend: Send + Sync + 'static {
    // ... existing methods (get, set, delete, query, transaction, lock, keys, count) ...

    /// Claim up to `limit` unowned or expired-lease documents from a collection.
    /// Sets `owner_id` and `lease_until` on claimed documents.
    /// Returns the claimed documents deserialized as T.
    async fn claim<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        filter: &Filter,
        owner_id: &str,
        limit: usize,
        lease_duration: Duration,
    ) -> Result<Vec<T>, StorageError>;

    /// Extend lease for all documents owned by this owner in a collection.
    /// Returns the number of leases renewed.
    async fn renew(
        &self,
        collection: &str,
        owner_id: &str,
        lease_duration: Duration,
    ) -> Result<usize, StorageError>;

    /// Release ownership of a document (clear owner_id and lease_until).
    async fn release(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<(), StorageError>;
}
```

Note how `claim` mirrors `query` — same generic `T`, same `collection` + `Filter` pattern, just with ownership semantics added. The backend "knows nothing about DAGs" — it just knows that documents can be owned.

#### Backend Implementations

| Operation | Postgres | Redis | InMemory |
|-----------|----------|-------|----------|
| `claim` | `FOR UPDATE SKIP LOCKED` + set `owner_id`/`lease_until` columns | `SET owner:{key} NX EX ttl` | HashMap insert, no contention |
| `renew` | `UPDATE SET lease_until = NOW() + ttl WHERE owner_id = $1` | `EXPIRE` per key | Update timestamps |
| `release` | `UPDATE SET owner_id = NULL, lease_until = NULL` | `DEL owner:{key}` | HashMap remove |

**Postgres** — short transaction with atomic claiming:

```sql
-- claim(collection, filter, owner_id, limit, lease_duration)
-- Lock released on COMMIT (milliseconds). Ownership persists as column values.
UPDATE orchestrator.documents
SET owner_id = $1,
    lease_until = NOW() + $2::interval,
    updated_at = NOW()
WHERE (collection, key) IN (
    SELECT collection, key FROM orchestrator.documents
    WHERE collection = $3
      AND (owner_id IS NULL OR lease_until < NOW())
      AND /* filter conditions from Filter */
    ORDER BY created_at
    LIMIT $4
    FOR UPDATE SKIP LOCKED
)
RETURNING data;
```

**InMemory** — single process, no contention. Orders by `created_at` metadata:

```rust
async fn claim<T: DeserializeOwned + Send>(
    &self,
    collection: &str,
    filter: &Filter,
    _owner_id: &str,
    limit: usize,
    _lease_duration: Duration,
) -> Result<Vec<T>, StorageError> {
    // In-memory: all documents are "ours"
    // Filter + sort by created_at (oldest first) + take limit
    let data = self.data.read().await;
    let mut docs: Vec<_> = data.get(collection)
        .map(|col| col.values()
            .filter(|doc| filter.matches(&doc.data))
            .collect())
        .unwrap_or_default();
    docs.sort_by_key(|doc| doc.created_at);
    docs.into_iter()
        .take(limit)
        .map(|doc| serde_json::from_slice(&doc.data).map_err(Into::into))
        .collect()
}

async fn renew(&self, _collection: &str, _owner: &str, _ttl: Duration)
    -> Result<usize, StorageError> {
    Ok(0) // No-op: single process, no leases needed
}

async fn release(&self, _collection: &str, _key: &str)
    -> Result<(), StorageError> {
    Ok(()) // No-op: single process
}
```

### Notification Flow

Two things wake the tick loop:

1. **Claimer added new executions** → `buffer.notify.notify_one()`
2. **Executor event arrived** → `executor.events().notifier().notify_one()` (existing mechanism)

The tick loop waits on both:

```rust
// Inside Orchestrator::start()
tokio::select! {
    _ = token.cancelled() => break,
    _ = scheduler.wait_for_ready() => {},        // buffer has ready entries
    _ = scheduler.executor().events().wait() => {}, // executor event arrived
}
```

When `schedule()` is called on the same process and the buffer has capacity, the execution is inserted directly into the buffer + marked ready + notify. No DB round-trip for the claim.

---

## Crash Recovery

### Single Process

Same as today: `verify_and_repair()` on startup resets `Running`/`Scheduled` tasks to `Pending`.

### Multi-Process

1. Process crashes → heartbeat stops → `lease_until` column expires (30s)
2. Another process's claimer calls `backend.claim(...)` — finds expired leases via `lease_until < NOW()`
3. Claims the orphaned documents atomically (short `FOR UPDATE SKIP LOCKED` transaction)
4. Runs `verify_and_repair()` on newly claimed executions
5. Inserts into buffer as ready → tick loop dispatches

**Why this is safe**: Tasks are idempotent (DES-004). Re-dispatching a task that was mid-flight results in a duplicate execution, which the task's idempotency handling absorbs.

---

## Scaling Characteristics

### Current Model (Single Process, O(N) Tick)

| Metric | Value |
|--------|-------|
| Max sustained throughput | ~200 DAGs/min (at max_parallelism=4) |
| Backlog tolerance | ~500 pending before tick degradation |
| Recovery from backlog | Slow (tick time grows with backlog) |
| Crash recovery | Fast (verify_and_repair on startup) |

### New Model (Single Process, Event-Driven)

| Metric | Value |
|--------|-------|
| Max sustained throughput | Limited by executor, not tick loop |
| Backlog tolerance | Buffer size K (configurable, default 500) |
| Recovery from backlog | Instant (only ready entries ticked) |
| Crash recovery | Fast (verify_and_repair + reload buffer) |
| DB queries per tick | O(K) where K = ready entries, not total backlog |

### Distributed (Multi-Process, Event-Driven)

| Metric | Value |
|--------|-------|
| Max sustained throughput | ~throughput * P (P = process count) |
| Backlog tolerance | K * P across all processes |
| Recovery from crash | 30s lease expiry + claim + verify_and_repair |
| Coordination overhead | 1 claim query/5s + 1 heartbeat query/10s per process |

---

## Configuration

```rust
/// Configuration for the execution buffer and claiming.
pub struct BufferConfig {
    /// Maximum executions to own concurrently (K).
    /// Default: 500
    pub max_size: usize,

    /// How often the claimer checks for new work.
    /// Default: 5s
    pub claim_interval: Duration,

    /// Lease duration for owned executions.
    /// Default: 30s
    pub lease_ttl: Duration,

    /// How often to renew leases.
    /// Default: 10s (must be < lease_ttl)
    pub heartbeat_interval: Duration,
}
```

Added to `SchedulerConfig`:

```rust
pub struct SchedulerConfig {
    pub max_parallelism: usize,
    pub dag_retry: DagRetryConfig,
    pub buffer: BufferConfig,  // NEW
}
```

---

## Implementation Plan

### Step 1: Promote document metadata and add ownership

- **InMemoryBackend**: Change storage from `Vec<u8>` to `StoredDocument { data, created_at, updated_at, owner_id, lease_until }`
- **Migration**: Add `owner_id` and `lease_until` columns to `orchestrator.documents`, plus ownership index
- **Trait**: Add `claim`, `renew`, `release` to `StorageBackend`
- **InMemoryBackend**: `claim` filters + sorts by `created_at` + `take(limit)`, `renew`/`release` are no-ops
- **PostgresBackend**: `claim` uses `FOR UPDATE SKIP LOCKED` + column updates, `renew` batch-extends, `release` NULLs columns

### Step 2: Create ExecutionBuffer

- `ExecutionBuffer` struct with `HashMap` + `BTreeSet` + `Notify`
- `mark_ready()`, `poll()`, `insert()`, `remove()`, `available_capacity()`
- Add to `Scheduler<B, E>` as a new field

### Step 3: Spawn claimer and heartbeat loops

- Claimer: fills buffer from DB on interval or when capacity available
- Heartbeat: renews leases periodically
- Both spawned in `Scheduler` initialization (or `Orchestrator::start()`)

### Step 4: Change `process_events()` return type

- Return `Vec<ExecutionId>` instead of `usize`
- Extract `execution_id` from each event (already available on event variants)

### Step 5: Rewrite tick loop

- Replace polling model with event-driven `select!`
- Wait on buffer notify + executor events
- Drain events → mark ready → poll → tick → release terminal

### Step 6: Update `schedule()` for direct buffer insert

- If buffer has capacity, insert directly (skip claim cycle)
- Notify tick loop

### Step 7: Stress test

- Run exponential bench again: verify no degradation at 3,780+ DAGs
- Measure: queries per tick, tick duration, backlog drain rate

---

## Open Questions

1. **Buffer vs claim on `schedule()`**: When a gRPC server receives a submission and inserts directly into its own buffer, that execution skips the claim mechanism. If the process crashes before persisting, the execution is still in DB (unowned) and will be claimed by the next cycle. Is the optimization worth the code path split?

2. **Lease TTL tuning**: 30s balances fast reclaim vs false reclaims during slow ticks. May need tuning.

3. **Claimer interval vs notify**: Should the claimer also be woken by a `LISTEN/NOTIFY` from Postgres when new executions are inserted? This would reduce the claim latency for new submissions that land on a different process.

---

## References

- [DES-017: Orchestrator Observability](./017-observability.md) — Metrics that revealed the bottleneck
- [DES-018: Bench Command](./018-bench-command.md) — Load generator used for stress testing
- [DES-004: Task Idempotency & Rollback](./004-task-idempotency-rollback.md) — Why re-dispatching tasks after crash is safe
- [DES-002: Storage Backend](./002-storage-backend.md) — Document store design
- [Apache Airflow HA Scheduler](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/scheduler.html) — `FOR UPDATE SKIP LOCKED` + heartbeat model
- [Temporal Architecture](https://github.com/temporalio/temporal/blob/main/docs/architecture/README.md) — Shard-based ownership, RangeID fencing
- [Netflix Conductor](https://netflixtechblog.com/netflix-conductor-a-microservices-orchestrator-2e8d4771bf40) — Event-driven decider, queue-based distribution
- [PostgreSQL SKIP LOCKED](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE) — Atomic claiming without blocking
