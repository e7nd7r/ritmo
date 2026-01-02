---
title: "DES-006: K8sExecutor"
date: 2025-12-10
status: planning
iteration: 8
author: Pergamini Team
tags: [design, pctl, orchestrator, executor, kubernetes, k8s, operator, jobs]
priority: high
epic: EPIC-003
feature: EPIC003-F4
related_adrs: [ADR-003]
related_designs: [DES-005]
changelog:
  - 2025-01-02 (v8): Added epic/feature fields, updated Implementation Checklist nomenclature
  - 2025-12-10 (v7): Decided Q6 - Axum-style DI with FromDeps trait and Dep<T> extractor
  - 2025-12-10 (v6): Decided Q5 - Payload via EventTransport
  - 2025-12-10 (v5): Decided Q4 - Executor-level retries only (no K8s backoffLimit)
  - 2025-12-10 (v4): Decided Q3 - Direct Job management (no Operator) for simplicity
  - 2025-12-10 (v3): Decided Q2 - EventTransport trait; Worker struct in DES-005; K8s transports here
  - 2025-12-10 (v2): Decided Q1 - Single binary multi-mode architecture for worker
  - 2025-12-10 (v1): Initial design extracted from DES-005
---

# DES-006: K8sExecutor

## Overview

This document defines the K8sExecutor component for the orchestrator crate. The K8sExecutor implements the `Executor` trait ([DES-005](./005-executor.md)) to run tasks as Kubernetes Jobs.

**Key principle:** The K8sExecutor enables distributed task execution across a Kubernetes cluster while maintaining the same interface as LocalExecutor.

**Reference:** [ADR-003: Orchestrator](../adr/003-orchestrator.md), [DES-005: Executor](./005-executor.md)

---

## Goals

1. **Distributed execution**: Run tasks as Kubernetes Jobs across cluster nodes
2. **Operator pattern**: Use Kubernetes Operator for robust Job lifecycle management
3. **Result handling**: Reliable task result and error retrieval
4. **Resource management**: Configurable CPU/memory limits per task
5. **Cancellation**: Clean Job deletion with grace period
6. **Observability**: Integration with K8s events and logging

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      Scheduler<B, E>                        │
│                            │                                │
│                            ▼                                │
│              ┌───────────────────────┐                      │
│              │   K8sExecutor         │                      │
│              │   (implements Executor)│                      │
│              └───────────────────────┘                      │
│                            │                                │
│         ┌──────────────────┼──────────────────┐            │
│         ▼                  ▼                  ▼            │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐      │
│  │  K8s Job    │   │  K8s Job    │   │  K8s Job    │      │
│  │  (task A)   │   │  (task B)   │   │  (task C)   │      │
│  └─────────────┘   └─────────────┘   └─────────────┘      │
│         │                  │                  │            │
│         ▼                  ▼                  ▼            │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐      │
│  │ Worker Pod  │   │ Worker Pod  │   │ Worker Pod  │      │
│  │ (pergamini- │   │ (pergamini- │   │ (pergamini- │      │
│  │  worker)    │   │  worker)    │   │  worker)    │      │
│  └─────────────┘   └─────────────┘   └─────────────┘      │
└─────────────────────────────────────────────────────────────┘
```

---

## K8sExecutor Struct

```rust
// libs/orchestrator/src/executor/k8s.rs

use kube::{Api, Client};
use k8s_openapi::api::batch::v1::Job;
use std::collections::HashMap;
use std::sync::Arc;
use parking_lot::RwLock;
use tokio_util::sync::CancellationToken;

/// Configuration for K8sExecutor.
#[derive(Debug, Clone)]
pub struct K8sExecutorConfig {
    /// Maximum concurrent Jobs.
    pub max_concurrency: usize,

    /// Default task timeout.
    pub default_timeout: Duration,

    /// Kubernetes namespace for Jobs.
    pub namespace: String,

    /// Container image for worker pods.
    pub worker_image: String,

    /// Image pull policy (Always, IfNotPresent, Never).
    pub image_pull_policy: String,

    /// Service account for worker pods.
    pub service_account: Option<String>,

    /// Resource requests/limits for worker pods.
    pub resources: Option<K8sResources>,

    /// Poll interval for Job status checks.
    pub poll_interval: Duration,

    /// Grace period before forceful Job deletion.
    pub termination_grace_period: Duration,
}

impl Default for K8sExecutorConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 10,
            default_timeout: Duration::from_secs(3600), // 1 hour
            namespace: "default".to_string(),
            worker_image: "pergamini-worker:latest".to_string(),
            image_pull_policy: "IfNotPresent".to_string(),
            service_account: None,
            resources: None,
            poll_interval: Duration::from_secs(5),
            termination_grace_period: Duration::from_secs(30),
        }
    }
}

/// Resource requests/limits for K8s pods.
#[derive(Debug, Clone)]
pub struct K8sResources {
    pub cpu_request: Option<String>,
    pub cpu_limit: Option<String>,
    pub memory_request: Option<String>,
    pub memory_limit: Option<String>,
}

/// Tracks a running Kubernetes Job.
struct RunningJob {
    job_name: String,
    cancellation_token: CancellationToken,
}

/// Executor that runs tasks as Kubernetes Jobs.
#[derive(Clone)]
pub struct K8sExecutor {
    client: Client,
    config: K8sExecutorConfig,
    /// Map of task_id -> running job info for cancellation.
    running_jobs: Arc<RwLock<HashMap<Uuid, RunningJob>>>,
}

impl K8sExecutor {
    /// Create a new K8sExecutor.
    pub async fn new(config: K8sExecutorConfig) -> Result<Self, ExecutorError> {
        let client = Client::try_default()
            .await
            .map_err(|e| ExecutorError::Internal(format!("failed to create k8s client: {}", e)))?;

        Ok(Self {
            client,
            config,
            running_jobs: Arc::new(RwLock::new(HashMap::new())),
        })
    }
}
```

---

## Executor Trait Implementation

```rust
#[async_trait]
impl Executor for K8sExecutor {
    async fn execute(
        &self,
        task: &Task,
        ctx: ExecutionContext,
    ) -> Result<TaskOutcome, ExecutorError> {
        let task_id = ctx.task_id;
        let job_name = format!("pergamini-{}-{}", ctx.dag_name, task_id);

        // Track the running job
        self.running_jobs.write().insert(task_id, RunningJob {
            job_name: job_name.clone(),
            cancellation_token: ctx.cancellation_token.clone(),
        });

        let result = self.execute_job(task, &ctx, &job_name).await;

        // Remove from running jobs
        self.running_jobs.write().remove(&task_id);

        result
    }

    async fn cancel_task(&self, task_id: Uuid) -> Result<bool, ExecutorError> {
        let job_info = self.running_jobs.write().remove(&task_id);

        match job_info {
            Some(running) => {
                // 1. Signal cooperative cancellation
                running.cancellation_token.cancel();

                // 2. Delete the Kubernetes Job
                let jobs: Api<Job> = Api::namespaced(self.client.clone(), &self.config.namespace);

                // Delete with propagation policy to also delete pods
                let dp = kube::api::DeleteParams {
                    propagation_policy: Some(kube::api::PropagationPolicy::Background),
                    grace_period_seconds: Some(self.config.termination_grace_period.as_secs() as i32),
                    ..Default::default()
                };

                match jobs.delete(&running.job_name, &dp).await {
                    Ok(_) => Ok(true),
                    Err(kube::Error::Api(e)) if e.code == 404 => Ok(false), // Already gone
                    Err(e) => Err(ExecutorError::Internal(format!("failed to delete job: {}", e))),
                }
            }
            None => Ok(false),
        }
    }

    fn max_concurrency(&self) -> usize {
        self.config.max_concurrency
    }

    fn running_count(&self) -> usize {
        self.running_jobs.read().len()
    }
}
```

---

## Job Execution Logic

```rust
impl K8sExecutor {
    async fn execute_job(
        &self,
        task: &Task,
        ctx: &ExecutionContext,
        job_name: &str,
    ) -> Result<TaskOutcome, ExecutorError> {
        let jobs: Api<Job> = Api::namespaced(self.client.clone(), &self.config.namespace);

        // 1. Create the Job spec
        let job = self.build_job_spec(task, ctx, job_name)?;

        // 2. Emit TaskStarted
        self.emit_task_started(ctx, task).await;

        // 3. Create the Job in Kubernetes
        jobs.create(&Default::default(), &job)
            .await
            .map_err(|e| ExecutorError::SpawnFailed(format!("failed to create job: {}", e)))?;

        // 4. Poll for completion with cancellation support
        let timeout = ctx.timeout.unwrap_or(self.config.default_timeout);
        let result = self.poll_job_status(job_name, ctx, timeout).await;

        // 5. Fetch result and cleanup
        match result {
            Ok(outcome) => {
                match &outcome {
                    TaskOutcome::Completed(value) => {
                        self.emit_task_completed(ctx, task, value).await;
                    }
                    TaskOutcome::Failed { error, .. } => {
                        self.emit_task_failed(ctx, task, error, false).await;
                    }
                    TaskOutcome::Cancelled => {
                        // Cancellation already handled
                    }
                    TaskOutcome::TimedOut { .. } => {
                        self.emit_task_failed(ctx, task, "task timed out", false).await;
                    }
                }
                Ok(outcome)
            }
            Err(e) => Err(e),
        }
    }

    async fn poll_job_status(
        &self,
        job_name: &str,
        ctx: &ExecutionContext,
        timeout: Duration,
    ) -> Result<TaskOutcome, ExecutorError> {
        let jobs: Api<Job> = Api::namespaced(self.client.clone(), &self.config.namespace);
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            // Check cancellation
            if ctx.is_cancelled() {
                return Ok(TaskOutcome::Cancelled);
            }

            // Check timeout
            if tokio::time::Instant::now() > deadline {
                // Delete the timed-out job
                let _ = jobs.delete(job_name, &Default::default()).await;
                return Ok(TaskOutcome::TimedOut {
                    duration_ms: timeout.as_millis() as u64,
                });
            }

            // Get job status
            let job = jobs.get(job_name).await
                .map_err(|e| ExecutorError::Internal(format!("failed to get job: {}", e)))?;

            if let Some(status) = job.status {
                // Check if succeeded
                if status.succeeded.unwrap_or(0) > 0 {
                    let result = self.fetch_job_result(job_name).await?;
                    return Ok(TaskOutcome::Completed(result));
                }

                // Check if failed
                if status.failed.unwrap_or(0) > 0 {
                    let error = self.fetch_job_error(job_name).await?;
                    return Ok(TaskOutcome::Failed {
                        error,
                        final_attempt: ctx.attempt,
                    });
                }
            }

            // Wait before next poll, with cancellation support
            tokio::select! {
                _ = tokio::time::sleep(self.config.poll_interval) => {}
                _ = ctx.cancellation_token.cancelled() => {
                    return Ok(TaskOutcome::Cancelled);
                }
            }
        }
    }
}
```

---

## Design Decisions (Resolved)

### 1. Worker Image Architecture ✅

**Decision:** Single binary, multiple modes.

The application binary that uses the orchestrator library runs in two modes:
- **Scheduler mode**: Orchestrates DAGs, creates K8s Jobs
- **Worker mode**: Executes tasks inside K8s Jobs

```
# Scheduler (runs on control plane or dedicated pod)
my-app --mode scheduler

# Worker (runs inside K8s Job)
my-app --mode worker --task create_database --execution-id abc123
```

**Key benefits:**
- All DAGs registered via `#[dag]` macro are available to both scheduler and worker
- Worker looks up task by name in the registry and executes it
- Same Docker image for scheduler and worker, different entrypoint args
- No need for separate worker images per task type
- Task dependencies (libraries, binaries) are packaged in the application

**Worker execution flow:**
1. Scheduler creates Job with command: `my-app --mode worker --task <name> --execution-id <id>`
2. Worker starts, deserializes payload from env/ConfigMap
3. Worker looks up task function in registry by name
4. Worker executes task, sends result via EventTransport
5. Worker exits (Job completes)

### 2. Event-Driven Results via EventTransport ✅

**Decision:** Use the `EventTransport` trait and `Worker<T>` struct from [DES-005](./005-executor.md).

**Core abstractions (defined in DES-005):**
- `EventTransport` trait - publish/subscribe for events
- `Worker<T: EventTransport>` - task execution with registry access
- `ChannelTransport` - in-memory transport for LocalExecutor

**K8sExecutor is generic on transport:**

```rust
pub struct K8sExecutor<T: EventTransport> {
    client: Client,
    config: K8sExecutorConfig,
    transport: T,
    running_jobs: Arc<RwLock<HashMap<Uuid, RunningJob>>>,
}
```

**K8s-specific transport implementations (defined here):**

| Transport | Infrastructure | Use Case |
|-----------|---------------|----------|
| `GrpcTransport` | None (scheduler exposes endpoint) | Development, simple deployments |
| `RedisTransport` | Redis | Lightweight, pub/sub |
| `NatsTransport` | NATS | Cloud-native, lightweight |
| `KafkaTransport` | Kafka | High-throughput, durability |
| `SqsTransport` | AWS SQS | AWS-native deployments |

**K8s worker uses Worker struct:**

```rust
// my-app --mode worker --task foo --execution-id abc123
async fn worker_main(args: WorkerArgs) -> Result<()> {
    // Connect to transport (e.g., gRPC to scheduler, or Kafka)
    let transport = GrpcTransport::connect(&args.scheduler_url).await?;

    // Get registry (all DAGs compiled into binary)
    let registry = get_global_registry();

    // Create worker and execute task
    let worker = Worker::new(transport, registry);
    let payload = load_payload_from_env()?;

    worker.run_once(&args.task, args.execution_id, payload).await?;
    Ok(())
}
```

**K8sExecutor listens for events:**

```rust
impl<T: EventTransport> K8sExecutor<T> {
    async fn listen_for_events(&self) {
        let mut stream = self.transport.subscribe().await?;
        while let Some(event) = stream.next().await {
            self.handle_event(event?).await;
        }
    }
}
```

**Benefits:**
- No polling - real-time event delivery
- Same `Worker<T>` struct used by both LocalExecutor and K8sExecutor
- Pluggable transport backends for different infrastructure
- Reuses existing `Event` enum from orchestrator

### 3. Direct Job Management (No Operator) ✅

**Decision:** Use direct Job management via kube-rs, not a Kubernetes Operator.

```
K8sExecutor --> creates Job directly --> Job spawns Pod --> Worker runs
```

**Rationale:**
- Simpler deployment - no CRD installation required
- No operator infrastructure to deploy/maintain
- Direct API calls to create/delete Jobs
- Uses standard K8s Job resource (well-understood semantics)
- Status tracking via native Job status fields
- Can always add Operator pattern later if needed (Phase 2)

**Trade-offs accepted:**
- No custom status fields (use Job conditions instead)
- No webhook validation (validate in K8sExecutor before Job creation)
- Manual cleanup logic (delete completed Jobs based on TTL or retention policy)

---

### 4. Executor-Level Retries Only ✅

**Decision:** Use `backoffLimit: 0` on Jobs; all retries handled by Scheduler/Executor.

**Rationale:**
- Consistent retry behavior between LocalExecutor and K8sExecutor
- Scheduler has full visibility into retry state (no sync needed with K8s)
- Scheduler's retry policy is more sophisticated (configurable backoff, max attempts)
- Each retry = new Job, giving clean isolation between attempts
- Avoids complexity of reconciling K8s retry count with Scheduler state

**Trade-offs accepted:**
- More Job creation overhead (one Job per attempt)
- More K8s API calls for retried tasks

**Job spec:**
```yaml
spec:
  backoffLimit: 0  # No K8s-level retries
  ttlSecondsAfterFinished: 3600  # Cleanup after 1 hour
```

### 5. Payload via EventTransport ✅

**Decision:** Task payload flows through EventTransport, not K8s Job spec.

**Job bootstrap args only:**
```
my-app --mode worker \
  --execution-id <uuid> \
  --task <name> \
  --transport-url <endpoint>
```

**Full execution flow:**

1. **K8sExecutor creates Job** with minimal bootstrap args
2. **Worker starts**, connects to EventTransport using `--transport-url`
3. **K8sExecutor publishes `TaskAssigned` event:**
   ```rust
   TaskAssigned {
       execution_id: Uuid,
       dag_name: String,
       dag_version: String,
       task_name: String,
       payload: Value,  // Input from previous tasks or DAG trigger
       attempt: u32,
   }
   ```
4. **Worker receives event**, looks up task in registry, executes with payload
5. **Worker publishes result event:**
   ```rust
   TaskCompleted {
       execution_id: Uuid,
       task_name: String,
       output: Value,  // Task output (enriched)
   }
   // or TaskFailed { execution_id, task_name, error, retryable }
   ```
6. **K8sExecutor receives result**, updates Scheduler

**Rationale:**
- No payload size limits (EventTransport handles serialization)
- Clean separation: Job spec = bootstrap, EventTransport = data
- Same event flow for LocalExecutor and K8sExecutor
- Payload doesn't leak into K8s resources (ConfigMaps, env vars)

### 6. Axum-Style Dependency Injection ✅

**Decision:** Use Axum-style extractors for task dependencies.

**Core trait (like Axum's `FromRequestParts`):**
```rust
#[async_trait]
pub trait FromDeps<S>: Sized + Send {
    type Rejection: Into<TaskError>;
    async fn from_deps(state: &S) -> Result<Self, Self::Rejection>;
}
```

**Extractor (like Axum's `State<T>`):**
```rust
pub struct Dep<T>(pub T);

#[async_trait]
impl<S, T> FromDeps<S> for Dep<T>
where
    T: FromDeps<S>,
{
    type Rejection = T::Rejection;
    async fn from_deps(state: &S) -> Result<Self, Self::Rejection> {
        T::from_deps(state).await.map(Dep)
    }
}
```

**Task signature:**
```rust
#[task]
async fn process_data(
    ctx: TaskContext<MyDag>,    // Task metadata + DAG context
    Dep(svc): Dep<UserService>, // Infrastructure dep from worker state
) -> TaskResult {
    ctx.execution_id();          // Task metadata
    ctx.dag().tenant_id;         // DAG-specific context
    svc.create_user(...).await   // Use injected service
}
```

**TaskContext<D> combines task metadata and DAG context:**
```rust
pub struct TaskContext<D> {
    execution_id: Uuid,
    dag_name: String,
    dag_version: String,
    task_name: String,
    attempt: u32,
    dag: Arc<D>,
    events: EventSender,
}

impl<D> TaskContext<D> {
    pub fn dag(&self) -> &D { &self.dag }
    pub fn execution_id(&self) -> Uuid { self.execution_id }
    pub fn attempt(&self) -> u32 { self.attempt }
    pub fn emit(&self, event: Event) { ... }
}
```

**Composable dependencies:**
```rust
// Primitive dep - clones from state
impl FromDeps<AppState> for DbPool {
    async fn from_deps(state: &AppState) -> Result<Self, DepError> {
        Ok(state.db.clone())
    }
}

// Composite dep - depends on other deps
impl<S> FromDeps<S> for UserService
where
    DbPool: FromDeps<S>,
    RedisClient: FromDeps<S>,
{
    async fn from_deps(state: &S) -> Result<Self, DepError> {
        let db = DbPool::from_deps(state).await?;
        let cache = RedisClient::from_deps(state).await?;
        Ok(UserService::new(db, cache))
    }
}
```

**Worker state setup:**
```rust
// LocalExecutor: pre-built deps
let state = AppState { db: pool, s3: client };
let worker = Worker::new(transport, registry).with_state(state);

// K8sExecutor: construct from env/secrets
let state = AppState {
    db: DbPool::connect(&env::var("DATABASE_URL")?).await?,
    s3: S3Client::new().await,  // Uses IRSA/Workload Identity
};
let worker = Worker::new(transport, registry).with_state(state);
```

**K8s Job spec provides configuration:**
```yaml
env:
  - name: DATABASE_URL
    valueFrom:
      secretKeyRef: { name: db-secret, key: url }
serviceAccountName: my-app-worker  # For cloud IAM (IRSA, Workload Identity)
```

**Rationale:**
- Type-safe: task signature declares dependencies, compile-time checked
- Composable: services can depend on other services
- Consistent: same `FromDeps` trait for LocalExecutor and K8sExecutor
- Clean signatures: `TaskContext<D>` + `Dep<T>` extractors only
- Mirrors Axum: familiar pattern for Rust developers

---

## Implementation Checklist

**Epic:** [EPIC-003] Executor
**Feature:** [EPIC003-F4] K8s Executor

### Design Decisions (Complete)

| Decision | Description | Resolution |
|----------|-------------|------------|
| Q1 | Worker image architecture | Single binary, multi-mode |
| Q2 | Result/error retrieval | EventTransport trait (see DES-005) |
| Q3 | Operator vs direct Job management | Direct Job management |
| Q4 | Retry handling | Executor-level only (backoffLimit: 0) |
| Q5 | Task payload passing | Via EventTransport events |
| Q6 | Dependency injection | Axum-style FromDeps (see DES-007) |

### Planned Tasks

> **Note:** Tasks will be created in Trello when this feature is started. Proposed task breakdown:

#### K8sExecutor Core

| Task | Description | Status |
|------|-------------|--------|
| EPIC003-F4-01 | Define K8sExecutorConfig struct | 📋 Planned |
| EPIC003-F4-02 | Define K8sExecutor<T: EventTransport> struct | 📋 Planned |
| EPIC003-F4-03 | Implement Executor trait for K8sExecutor | 📋 Planned |
| EPIC003-F4-04 | Define RunningJob tracking struct | 📋 Planned |

#### Job Management

| Task | Description | Status |
|------|-------------|--------|
| EPIC003-F4-05 | Implement build_job_spec() | 📋 Planned |
| EPIC003-F4-06 | Implement create_job() with kube-rs | 📋 Planned |
| EPIC003-F4-07 | Implement poll_job_status() | 📋 Planned |
| EPIC003-F4-08 | Implement delete_job() for cleanup | 📋 Planned |
| EPIC003-F4-09 | Implement cancel_task() (delete Job) | 📋 Planned |

#### Event Integration

| Task | Description | Status |
|------|-------------|--------|
| EPIC003-F4-10 | Implement TaskAssigned event publishing | 📋 Planned |
| EPIC003-F4-11 | Implement TaskCompleted/TaskFailed event handling | 📋 Planned |
| EPIC003-F4-12 | Implement GrpcTransport | 📋 Planned |
| EPIC003-F4-13 | Implement KafkaTransport (optional) | 📋 Planned |

#### Worker Binary

| Task | Description | Status |
|------|-------------|--------|
| EPIC003-F4-14 | Add --mode worker CLI argument | 📋 Planned |
| EPIC003-F4-15 | Implement worker main loop | 📋 Planned |
| EPIC003-F4-16 | Implement worker dependency construction from env | 📋 Planned |

#### Tests

| Task | Description | Status |
|------|-------------|--------|
| EPIC003-F4-17 | Unit tests for K8sExecutor | 📋 Planned |
| EPIC003-F4-18 | Unit tests for Job spec generation | 📋 Planned |
| EPIC003-F4-19 | Integration tests with kind cluster | 📋 Planned |
| EPIC003-F4-20 | Document worker image requirements | 📋 Planned |

---

## Module Structure

```
libs/orchestrator/src/
├── executor/
│   ├── mod.rs          # Executor trait (from DES-005)
│   ├── local.rs        # LocalExecutor (from DES-005)
│   └── k8s.rs          # K8sExecutor (this design)
└── lib.rs              # Export executor module
```

---

## Dependencies

```toml
[dependencies]
kube = { version = "0.87", features = ["runtime", "derive"] }
k8s-openapi = { version = "0.20", features = ["v1_28"] }
```

---

## Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Implements Executor trait | Same interface as LocalExecutor | Scheduler is generic on Executor |
| Polling-based status check | Poll Job status every N seconds | Simpler than watch streams for Phase 0 |
| `backoffLimit: 0` on Jobs | Retries handled by Executor | Consistent retry semantics |
| Background propagation policy | Delete pods when Job deleted | Clean cancellation |
| Task ID in Job name | `pergamini-{dag}-{task_id}` | Easy to identify and query |

---

## Future Considerations

### Kubernetes Operator (Phase 2)

If we decide to use an Operator pattern:

```yaml
apiVersion: pergamini.io/v1
kind: PergaminiTask
metadata:
  name: task-abc123
spec:
  dagName: my_dag
  taskName: process_data
  payload: |
    {"input": "data.csv"}
  timeout: 3600
  retryConfig:
    maxAttempts: 3
    backoffMultiplier: 2.0
status:
  phase: Running
  attempt: 1
  startedAt: "2025-12-10T10:00:00Z"
  result: null
```

### Watch-based Status Updates (Phase 2)

Replace polling with kube-rs watch streams:

```rust
let watcher = watcher(jobs, watcher::Config::default());
pin_mut!(watcher);
while let Some(event) = watcher.try_next().await? {
    match event {
        Event::Applied(job) => { /* check status */ }
        Event::Deleted(job) => { /* handle deletion */ }
        _ => {}
    }
}
```
