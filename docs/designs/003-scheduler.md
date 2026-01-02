---
title: "DES-003: Scheduler"
date: 2025-12-08
status: completed
iteration: 8
author: Pergamini Team
tags: [design, pctl, orchestrator, scheduler, dag, dependency-resolution, versioning]
priority: high
epic: EPIC-002
feature: EPIC002-F0
related_adrs: [ADR-003]
related_designs: [DES-001, DES-002, DES-004, DES-009]
testing_doc: 003-scheduler-testing.md
changelog:
  - 2025-01-02 (v8): Added epic/feature fields, updated Implementation Checklist nomenclature
  - 2025-12-14 (v7): Retry model clarification - Scheduler owns retry decisions; added RetryPending and Scheduled to TaskStatus; removed will_retry from TaskFailed event
  - 2025-12-10 (v6): Implementation complete - all 17 tasks done; updated schema types to use BTreeMap for deterministic serialization
  - 2025-12-09 (v5): Added DES003-16 task-level idempotency; updated DES003-13 with re-run strategy requiring idempotency or rollback
  - 2025-12-09 (v4): Updated result schema validation (DES003-12) with full typed DSL support (string, number, boolean, null, arrays, nested objects, optional fields)
  - 2025-12-09 (v3): Added Event Contract v2 section with consistent field requirements across all events; DES003-06 implementation notes
  - 2025-12-09 (v2): Added lite builder pattern for Scheduler construction; defined full public API with trait bounds; updated implementation progress (DES003-01 through DES003-04 complete)
  - 2025-12-08 (v1.2): Added active execution protection and result schema validation
  - 2025-12-08 (v1.1): Added DAG versioning strategy and compatibility guardrails
  - 2025-12-08 (v1): Initial design for Scheduler component
---

# DES-003: Scheduler

## Overview

This document defines the Scheduler component of the orchestrator crate. The Scheduler orchestrates DAG execution by resolving dependencies, coordinating state transitions, and managing DAG-level events.

**Key principle:** The Scheduler decides *what* to run; the Executor decides *how* to run it.

**Reference:** [ADR-003: Orchestrator](../adr/003-orchestrator.md)

---

## Goals

1. **Dependency resolution**: Determine which tasks are ready to execute
2. **State management**: Track DAG and task states through their lifecycle
3. **Persistence**: Coordinate with StorageBackend for crash recovery
4. **DAG-level orchestration**: Handle retries, rollbacks, and completion
5. **Separation of concerns**: Scheduler knows nothing about task execution details
6. **Version resolution**: Select correct DAG version for new runs vs retries

---

## DAG Versioning

### Version Scheme

DAGs use semantic versioning: `major.minor` (e.g., `1.0`, `1.5`, `2.0`)

| Version Change | Meaning | Compatibility |
|----------------|---------|---------------|
| **Major** (1.x → 2.x) | Breaking change - task graph structure changed | Not compatible with previous major |
| **Minor** (1.0 → 1.5) | Bug fix / improvement - same task graph | Compatible within same major |

### File Structure

Each major version lives in a separate file:

```
apps/pctl/src/dags/
├── provision_v1.rs   # #[dag(name = "provision", version = "1.5")]
├── provision_v2.rs   # #[dag(name = "provision", version = "2.1")]
└── deprovision_v1.rs # #[dag(name = "deprovision", version = "1.0")]
```

Minor versions are updated in-place as bugs are fixed:

```rust
// provision_v1.rs - minor version bumped from 1.0 → 1.5 over time
use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
#[dag(name = "provision", version = "1.5")]
pub struct ProvisionDagV1 {
    pub tenant_id: String,
    pub region: String,
    pub plan: String,
}

#[task(dag = ProvisionDagV1)]
async fn create_database(ctx: &ProvisionDagV1, events: EventSender) -> TaskResult {
    // Create database for tenant
    events.message("progress", serde_json::json!({"step": "creating_db"})).await?;
    Ok(serde_json::json!({"db_url": format!("postgres://{}.db.example.com", ctx.tenant_id)}))
}

#[task(dag = ProvisionDagV1, depends_on = [create_database])]
async fn run_migrations(ctx: &ProvisionDagV1, events: EventSender) -> TaskResult {
    // Run database migrations
    Ok(serde_json::json!({"migrations": "complete"}))
}

#[task(dag = ProvisionDagV1, depends_on = [create_database])]
async fn create_storage_bucket(ctx: &ProvisionDagV1, events: EventSender) -> TaskResult {
    // Create S3 bucket for tenant
    Ok(serde_json::json!({"bucket": format!("{}-assets", ctx.tenant_id)}))
}
```

The `#[dag]` macro automatically:
1. Generates a `ProvisionDagV1Builder` implementing `DagBuilder`
2. Registers the DAG with the global `DagRegistry` via `inventory`
3. Enables building DAGs from JSON payloads for retry/resume

To disable auto-registration (e.g., for tests):

```rust
#[dag(name = "test_dag", version = "1.0", auto_register = false)]
pub struct TestDag { ... }
```

### Registry

All DAG versions are auto-registered via `inventory` and indexed by the `DagRegistry`:

```rust
// libs/orchestrator/src/registry.rs

use std::collections::HashMap;

/// Registry of all available DAG versions
pub struct DagRegistry {
    /// Map: dag_name -> (major_version -> DagDefinition)
    dags: HashMap<String, HashMap<u32, DagDefinition>>,
}

#[derive(Clone)]
pub struct DagDefinition {
    pub name: String,
    pub version: Version,
    pub builder: Arc<dyn DagBuilder>,
    pub task_graph_hash: u64,  // For compatibility validation
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version {
    pub major: u32,
    pub minor: u32,
}

impl DagRegistry {
    /// Get latest version (highest major, then highest minor)
    pub fn get_latest(&self, name: &str) -> Option<&DagDefinition> {
        self.dags.get(name)?
            .values()
            .max_by_key(|d| d.version)
    }

    /// Get latest minor within a specific major version
    pub fn get_latest_minor(&self, name: &str, major: u32) -> Option<&DagDefinition> {
        self.dags.get(name)?
            .get(&major)
    }

    /// Get specific version (for debugging/testing)
    pub fn get_version(&self, name: &str, version: Version) -> Option<&DagDefinition> {
        let def = self.dags.get(name)?.get(&version.major)?;
        if def.version == version {
            Some(def)
        } else {
            None
        }
    }
}
```

### Version Resolution

| Scenario | Resolution | Example |
|----------|------------|---------|
| **New run** | Latest major, latest minor | `provision` → `2.1` (highest available) |
| **Retry** | Same major, latest minor | Failed on `1.3` → retry with `1.5` |
| **Resume** | Same major, latest minor | Crashed on `1.3` → resume with `1.5` |

```rust
impl<B: StorageBackend> Scheduler<B> {
    /// Resolve DAG version for execution
    fn resolve_dag(
        &self,
        name: &str,
        execution: Option<&DagExecution>,
    ) -> Result<DagDefinition, SchedulerError> {
        let registry = get_registry();

        match execution {
            // New run: use latest version
            None => registry
                .get_latest(name)
                .cloned()
                .ok_or_else(|| SchedulerError::DagNotFound(name.to_string())),

            // Retry/Resume: use latest minor within same major
            Some(exec) => {
                let original_version = Version::parse(&exec.dag_version)?;

                let dag = registry
                    .get_latest_minor(name, original_version.major)
                    .cloned()
                    .ok_or_else(|| SchedulerError::DagNotFound(name.to_string()))?;

                // Validate compatibility before proceeding
                self.validate_compatibility(exec, &dag)?;

                Ok(dag)
            }
        }
    }
}
```

### Compatibility Guardrails

Developer responsibility to maintain minor version compatibility, with these guardrails:

#### 1. Task ID Stability

Task IDs are derived from task name hash, not random. Same task name = same ID across versions:

```rust
impl TaskId {
    /// Generate stable ID from task name
    pub fn from_name(name: &str) -> Self {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        name.hash(&mut hasher);
        TaskId(hasher.finish())
    }
}
```

#### 2. Task Graph Snapshots

Store task graph structure hash per major version. CI fails if minor bump changes the graph:

```rust
#[test]
fn provision_v1_graph_stability() {
    let dag = ProvisionDagV1::default().into_dag();

    // Snapshot the task graph structure (names + dependencies)
    insta::assert_json_snapshot!("provision_v1_graph", dag.task_graph());

    // This test fails if:
    // - A task is added or removed
    // - A task is renamed
    // - Dependencies change
    // Forcing developer to either:
    // 1. Update snapshot (acknowledge minor change is safe)
    // 2. Create new major version (breaking change)
}

impl Dag {
    /// Extract task graph for snapshot testing
    pub fn task_graph(&self) -> TaskGraph {
        TaskGraph {
            tasks: self.tasks.values()
                .map(|t| TaskNode {
                    name: t.name.clone(),
                    depends_on: t.depends_on.iter()
                        .map(|id| self.tasks[id].name.clone())
                        .collect(),
                    is_rollback: t.is_rollback,
                    rollback_for: t.rollback_for.clone(),
                })
                .collect(),
        }
    }
}
```

#### 3. Resume Validation

On retry/resume, Scheduler validates all completed task names exist in new version:

```rust
impl<B: StorageBackend> Scheduler<B> {
    fn validate_compatibility(
        &self,
        execution: &DagExecution,
        dag: &DagDefinition,
    ) -> Result<(), SchedulerError> {
        let task_states = self.load_task_states(execution.id)?;
        let dag_instance = dag.builder.build(&execution.payload)?;

        // Collect completed task names from previous execution
        let completed_names: HashSet<_> = task_states
            .iter()
            .filter(|t| t.status == TaskStatus::Completed)
            .map(|t| t.task_name.as_str())
            .collect();

        // Verify all completed tasks exist in new version
        let current_names: HashSet<_> = dag_instance.tasks
            .values()
            .map(|t| t.name.as_str())
            .collect();

        let missing: Vec<_> = completed_names
            .difference(&current_names)
            .collect();

        if !missing.is_empty() {
            return Err(SchedulerError::IncompatibleVersion {
                original: execution.dag_version.clone(),
                current: dag.version.to_string(),
                missing_tasks: missing.into_iter().map(|s| s.to_string()).collect(),
            });
        }

        Ok(())
    }
}
```

#### 4. Deprecation Markers

Mark tasks as deprecated before removal:

```rust
#[task(dag = ProvisionDagV1, deprecated_in = "1.5")]
pub async fn legacy_auth_setup(ctx: &ProvisionDagV1, events: EventSender) -> TaskResult {
    // Still runs for recovery of old executions
    // Emits deprecation warning
    events.message("deprecation", json!({
        "task": "legacy_auth_setup",
        "deprecated_in": "1.5",
        "message": "This task will be removed in v2.0"
    })).await?;

    // ... implementation
}
```

The macro generates a compile-time warning and runtime logging. Removing a deprecated task requires a major version bump.

#### 5. Graph Hash Validation (Optional)

Store task graph hash with DAG definition for quick compatibility check:

```rust
impl DagDefinition {
    /// Hash of task graph structure for quick compatibility check
    pub fn task_graph_hash(&self) -> u64 {
        let graph = self.builder.build_empty().task_graph();
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        graph.hash(&mut hasher);
        hasher.finish()
    }
}

// In Scheduler::validate_compatibility:
if execution.task_graph_hash != dag.task_graph_hash() {
    // Log warning but don't fail - full validation follows
    tracing::warn!(
        "Task graph hash mismatch: {} vs {}",
        execution.task_graph_hash,
        dag.task_graph_hash()
    );
}
```

#### 6. Active Execution Protection

Prevent deleting major versions that have active (incomplete) executions:

```rust
// libs/orchestrator/src/registry.rs

impl DagRegistry {
    /// Check if a major version can be safely removed
    pub async fn can_remove_version<B: StorageBackend>(
        &self,
        backend: &B,
        name: &str,
        major: u32,
    ) -> Result<bool, SchedulerError> {
        // Find any incomplete executions for this major version
        let active: Vec<DagExecution> = backend
            .query("dag_executions", &Filter::and(vec![
                Filter::eq("dag_name", name),
                Filter::eq("status", "running"),
            ]))
            .await?;

        let blocking: Vec<_> = active
            .into_iter()
            .filter(|e| {
                Version::parse(&e.dag_version)
                    .map(|v| v.major == major)
                    .unwrap_or(false)
            })
            .collect();

        if !blocking.is_empty() {
            tracing::warn!(
                "Cannot remove {name} v{major}.x: {} active executions",
                blocking.len()
            );
            return Ok(false);
        }

        Ok(true)
    }

    /// List active executions by DAG name and version
    pub async fn list_active<B: StorageBackend>(
        &self,
        backend: &B,
    ) -> Result<Vec<ActiveExecution>, SchedulerError> {
        let active: Vec<DagExecution> = backend
            .query("dag_executions", &Filter::eq("status", "running"))
            .await?;

        Ok(active.into_iter().map(|e| ActiveExecution {
            id: e.id,
            dag_name: e.dag_name,
            dag_version: e.dag_version,
            started_at: e.created_at,
            tasks_completed: e.tasks_completed,
            tasks_total: e.task_count,
        }).collect())
    }
}

#[derive(Debug)]
pub struct ActiveExecution {
    pub id: Uuid,
    pub dag_name: String,
    pub dag_version: String,
    pub started_at: DateTime<Utc>,
    pub tasks_completed: usize,
    pub tasks_total: usize,
}
```

**CLI tooling:**

```bash
# List all active DAG executions
$ pctl dag list-active
ID                                   DAG          VERSION  PROGRESS  STARTED
550e8400-e29b-41d4-a716-446655440000 provision    1.3      3/5       2h ago
6ba7b810-9dad-11d1-80b4-00c04fd430c8 deprovision  1.0      1/3       10m ago

# Check if version can be removed
$ pctl dag can-remove provision 1
ERROR: Cannot remove provision v1.x: 1 active execution(s)
  - 550e8400... (3/5 tasks, started 2h ago)

# Force fail stuck executions (admin only)
$ pctl dag force-fail 550e8400-e29b-41d4-a716-446655440000
WARNING: Forcing execution to failed state. This cannot be undone.
Execution 550e8400... marked as failed.
```

**CI integration:**

```yaml
# .github/workflows/deploy.yml
- name: Check for active executions
  run: |
    ACTIVE=$(pctl dag list-active --format json | jq 'length')
    if [ "$ACTIVE" -gt 0 ]; then
      echo "::warning::$ACTIVE active DAG executions. Ensure version compatibility."
      pctl dag list-active
    fi
```

#### 7. Result Schema Validation

Validate task output schemas are compatible when resuming with a newer minor version. The schema system supports full type validation with a custom DSL.

**Schema Types:**

```rust
// libs/orchestrator/src/schema.rs

use std::collections::BTreeMap;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Supported schema types for task output validation
/// Uses BTreeMap for deterministic serialization in snapshots
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum SchemaType {
    /// JSON string
    String,
    /// JSON number (integer or float)
    Number,
    /// JSON boolean
    Boolean,
    /// JSON null
    Null,
    /// Typed array: [T] where T is another SchemaType
    Array(Box<SchemaType>),
    /// Typed object with named fields (BTreeMap for deterministic ordering)
    Object(BTreeMap<String, SchemaField>),
    /// Any JSON object (untyped)
    AnyObject,
    /// Any JSON array (untyped)
    AnyArray,
}

/// A field in an object schema
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SchemaField {
    /// The type of this field
    pub schema_type: SchemaType,
    /// Whether this field is optional (can be missing or null)
    pub optional: bool,
}

/// Task output schema for validation
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct OutputSchema {
    /// Root schema (typically an Object with fields)
    pub root: SchemaType,
}

#[derive(Debug, Error)]
pub enum SchemaError {
    #[error("Expected object, got {0}")]
    NotAnObject(String),
    #[error("Expected array, got {0}")]
    NotAnArray(String),
    #[error("Missing required field: {0}")]
    MissingField(String),
    #[error("Type mismatch at {path}: expected {expected}, got {actual}")]
    TypeMismatch {
        path: String,
        expected: String,
        actual: String,
    },
    #[error("Unexpected null at {0}")]
    UnexpectedNull(String),
}

impl OutputSchema {
    /// Validate a JSON value against this schema
    pub fn validate(&self, value: &serde_json::Value) -> Result<(), SchemaError> {
        self.validate_type(&self.root, value, "$")
    }

    fn validate_type(
        &self,
        schema: &SchemaType,
        value: &serde_json::Value,
        path: &str,
    ) -> Result<(), SchemaError> {
        match (schema, value) {
            // Primitives
            (SchemaType::String, serde_json::Value::String(_)) => Ok(()),
            (SchemaType::Number, serde_json::Value::Number(_)) => Ok(()),
            (SchemaType::Boolean, serde_json::Value::Bool(_)) => Ok(()),
            (SchemaType::Null, serde_json::Value::Null) => Ok(()),

            // Typed array
            (SchemaType::Array(inner), serde_json::Value::Array(arr)) => {
                for (i, item) in arr.iter().enumerate() {
                    self.validate_type(inner, item, &format!("{path}[{i}]"))?;
                }
                Ok(())
            }

            // Typed object
            (SchemaType::Object(fields), serde_json::Value::Object(obj)) => {
                for (field_name, field_schema) in fields {
                    let field_path = format!("{path}.{field_name}");
                    match obj.get(field_name) {
                        Some(v) if v.is_null() && !field_schema.optional => {
                            return Err(SchemaError::UnexpectedNull(field_path));
                        }
                        Some(v) if !v.is_null() => {
                            self.validate_type(&field_schema.schema_type, v, &field_path)?;
                        }
                        Some(_) => {} // null and optional - ok
                        None if !field_schema.optional => {
                            return Err(SchemaError::MissingField(field_path));
                        }
                        None => {} // missing and optional - ok
                    }
                }
                Ok(())
            }

            // Untyped containers
            (SchemaType::AnyObject, serde_json::Value::Object(_)) => Ok(()),
            (SchemaType::AnyArray, serde_json::Value::Array(_)) => Ok(()),

            // Type mismatches
            (schema, value) => Err(SchemaError::TypeMismatch {
                path: path.to_string(),
                expected: schema_type_name(schema),
                actual: json_type_name(value),
            }),
        }
    }
}

fn schema_type_name(t: &SchemaType) -> String {
    match t {
        SchemaType::String => "string".to_string(),
        SchemaType::Number => "number".to_string(),
        SchemaType::Boolean => "boolean".to_string(),
        SchemaType::Null => "null".to_string(),
        SchemaType::Array(inner) => format!("[{}]", schema_type_name(inner)),
        SchemaType::Object(_) => "object".to_string(),
        SchemaType::AnyObject => "object".to_string(),
        SchemaType::AnyArray => "array".to_string(),
    }
}

fn json_type_name(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }.to_string()
}
```

**DSL Syntax in Macro:**

The `#[task]` macro supports a concise DSL for declaring output schemas:

```rust
#[task(
    dag = ProvisionDagV1,
    output_schema = {
        db_url: string,              // required string
        db_name: string,             // required string
        port: number,                // required number
        enabled: boolean,            // required boolean
        tags: [string],              // required array of strings
        metadata: {                  // required nested object
            created_by: string,
            version: number,
        },
        replicas: [{                 // array of objects
            host: string,
            port: number,
        }],
        config?: object,             // optional (any object)
        notes?: string,              // optional string
    }
)]
pub async fn create_database(ctx: &ProvisionDagV1, events: EventSender) -> TaskResult {
    Ok(json!({
        "db_url": "postgres://...",
        "db_name": "tenant_123",
        "port": 5432,
        "enabled": true,
        "tags": ["production", "primary"],
        "metadata": {
            "created_by": "system",
            "version": 1
        },
        "replicas": [
            { "host": "replica1.db.local", "port": 5432 }
        ]
        // config and notes omitted (optional)
    }))
}
```

**DSL Grammar:**

```
schema     = "{" field_list "}"
field_list = field ("," field)*
field      = ident "?"? ":" type
type       = "string" | "number" | "boolean" | "null"
           | "object" | "array"           // untyped
           | "[" type "]"                 // typed array
           | "{" field_list "}"           // nested object
```

**Supported Types Summary:**

| DSL Syntax | SchemaType | Example Value |
|------------|------------|---------------|
| `string` | `String` | `"hello"` |
| `number` | `Number` | `42`, `3.14` |
| `boolean` | `Boolean` | `true`, `false` |
| `null` | `Null` | `null` |
| `[T]` | `Array(T)` | `["a", "b"]` |
| `{ ... }` | `Object(...)` | `{"key": "value"}` |
| `object` | `AnyObject` | `{"any": "shape"}` |
| `array` | `AnyArray` | `[1, "mixed", true]` |
| `field?` | optional | field can be missing or null |

**Resume validation with schema check:**

```rust
impl<B: StorageBackend> Scheduler<B> {
    fn validate_compatibility(
        &self,
        execution: &DagExecution,
        dag: &DagDefinition,
    ) -> Result<(), SchedulerError> {
        let task_states = self.load_task_states(execution.id)?;
        let dag_instance = dag.builder.build(&execution.payload)?;

        // ... existing task name validation ...

        // Validate output schemas for completed tasks
        for completed_task in task_states.iter().filter(|t| t.status == TaskStatus::Completed) {
            let Some(new_task) = dag_instance.tasks.values()
                .find(|t| t.name == completed_task.task_name) else {
                continue; // Already caught by name validation
            };

            // Validate the completed task's result against its declared schema
            if let (Some(ref schema), Some(ref result)) = (&new_task.output_schema, &completed_task.result) {
                schema.validate(result).map_err(|e| {
                    SchedulerError::IncompatibleResultSchema {
                        task: completed_task.task_name.clone(),
                        error: e.to_string(),
                    }
                })?;
            }
        }

        Ok(())
    }
}
```

**Alternative: Re-run policy for schema mismatches (DES003-13)**

Instead of failing, allow re-running completed tasks when schema is incompatible.
However, **re-running a task is only safe if**:

1. The task is **idempotent** (can be safely re-run without side effects), OR
2. The task has a **rollback** defined (rollback first, then re-run)

If neither condition is met, the resume must fail - it's unsafe to re-run.

```rust
pub struct ResumePolicy {
    /// Re-run completed tasks if their output schema changed.
    /// Only tasks that are idempotent or have rollbacks can be re-run.
    pub rerun_on_schema_mismatch: bool,
    /// List of tasks to always re-run on resume
    pub always_rerun: Vec<String>,
}

impl<B: StorageBackend> Scheduler<B> {
    pub async fn resume_with_policy(
        &self,
        policy: ResumePolicy,
    ) -> Result<Option<DagResult>, SchedulerError> {
        // ... find execution ...

        if policy.rerun_on_schema_mismatch {
            for task in schema_mismatch_tasks {
                if task.is_idempotent {
                    // Safe to re-run directly
                    self.reset_task_state(execution.id, task.id).await?;
                } else if task.has_rollback() {
                    // Rollback first, then re-run
                    self.execute_rollback(execution.id, task.id).await?;
                    self.reset_task_state(execution.id, task.id).await?;
                } else {
                    // Unsafe to re-run - fail the resume
                    return Err(SchedulerError::UnsafeRerun {
                        task: task.name.clone(),
                        reason: "Task is not idempotent and has no rollback".into(),
                    });
                }
                tracing::info!(
                    "Re-running task {} due to output schema change",
                    task.name
                );
            }
        }

        // ... continue execution ...
    }
}
```

### Task-Level Idempotency (DES003-16)

Idempotency must be declared at the **task level**, not DAG level. A task is idempotent
if it can be safely re-run without causing duplicate side effects.

```rust
#[task(
    dag = ProvisionDagV1,
    idempotent = true,  // This task can be safely re-run
    output_schema = { ... }
)]
async fn fetch_config(ctx: &ProvisionDagV1, events: EventSender) -> TaskResult {
    // Read-only operation - safe to re-run
    Ok(json!({ "config": load_config() }))
}

#[task(
    dag = ProvisionDagV1,
    idempotent = false,  // Default - requires rollback for safe re-run
    output_schema = { ... }
)]
async fn create_database(ctx: &ProvisionDagV1, events: EventSender) -> TaskResult {
    // Has side effects - needs rollback to be safely re-run
    Ok(json!({ "db_id": create_db() }))
}

#[task(dag = ProvisionDagV1, rollback_for = create_database)]
async fn delete_database(ctx: &ProvisionDagV1, events: EventSender) -> TaskResult {
    // Rollback task - undoes create_database
    Ok(json!({ "deleted": true }))
}
```

**Validation rule**: Every non-idempotent task MUST have a corresponding rollback task.
This is validated at runtime when the DAG is built. If a task is not idempotent and
has no rollback, `Dag::validate()` returns `DagValidationError::TaskRequiresRollback`.

**Note**: The `#[dag(idempotent = true)]` attribute has been removed. A DAG is
implicitly idempotent only if ALL its tasks are idempotent. The `Dag.is_idempotent`
field and `Dag::idempotent()` builder method have also been removed.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                         Scheduler                            │
│  ┌─────────────────────────────────────────────────────────┐ │
│  │  State Machine                                           │ │
│  │  - DAG lifecycle (pending → running → completed/failed) │ │
│  │  - Task readiness (dependency resolution)               │ │
│  └─────────────────────────────────────────────────────────┘ │
│                            │                                 │
│              ┌─────────────┴─────────────┐                   │
│              ▼                           ▼                   │
│     ┌─────────────────┐         ┌─────────────────┐         │
│     │ StorageBackend  │         │    Executor     │         │
│     │ (persistence)   │         │ (task running)  │         │
│     └─────────────────┘         └─────────────────┘         │
└─────────────────────────────────────────────────────────────┘
```

---

## Scheduler vs Executor Responsibilities

| Aspect | Scheduler | Executor |
|--------|-----------|----------|
| **Focus** | What to run | How to run it |
| **Dependencies** | Resolves task graph | Unaware of graph |
| **State** | DAG-level transitions | Task-level lifecycle |
| **Events** | DagStarted, DagCompleted, DagFailed | TaskStarted, TaskCompleted, TaskFailed |
| **Retries** | DAG-level (with rollback) | Task-level (with backoff) |
| **Persistence** | Coordinates saves | Reports results |
| **Concurrency** | Decides parallelism limit | Spawns tasks |

---

## Core Types

### Scheduler

The Scheduler uses a **lite builder pattern** - chainable methods on the struct itself rather than a separate builder type. This allows flexible construction while keeping the API simple.

```rust
// libs/orchestrator/src/scheduler/mod.rs

use crate::storage::StorageBackend;
use std::marker::PhantomData;

/// Orchestrates DAG execution with dependency resolution and state management.
///
/// Generic over:
/// - `B`: Storage backend for persistence (required)
/// - `E`: Executor for task running (future - currently uses free functions)
///
/// # Event Model
///
/// The Scheduler separates two concerns:
/// - **Status**: Polled via `get_execution()` and `get_task_states()`
/// - **Messages**: Pushed via channel (only `TaskMessage` from task executors)
///
/// Lifecycle events (DagStarted, TaskCompleted, etc.) are internal to the
/// Scheduler for state management. Only `TaskMessage` events (progress,
/// notifications, checkpoints) are forwarded to consumers.
#[derive(Debug)]
pub struct Scheduler<B: StorageBackend> {
    backend: B,
    config: SchedulerConfig,
    /// Message sender for task notifications.
    /// Only TaskMessage events are forwarded here.
    /// Caller creates channel, keeps receiver, passes sender here.
    message_tx: Option<mpsc::Sender<TaskMessage>>,
    _phantom: PhantomData<()>,  // Reserved for future Executor generic
}

// ============================================================================
// Lite Builder Pattern - Construction
// ============================================================================

impl Scheduler<()> {
    /// Start building a Scheduler (no backend yet).
    ///
    /// # Example
    /// ```ignore
    /// let scheduler = Scheduler::new()
    ///     .with_backend(postgres_backend)
    ///     .with_config(config);
    /// ```
    pub fn new() -> SchedulerBuilder {
        SchedulerBuilder {
            config: SchedulerConfig::default(),
        }
    }
}

/// Intermediate builder state (no backend set yet).
pub struct SchedulerBuilder {
    config: SchedulerConfig,
}

impl SchedulerBuilder {
    /// Set the storage backend. This determines the generic type `B`.
    ///
    /// # Type Inference
    /// The backend type `B` is inferred from the argument:
    /// ```ignore
    /// .with_backend(InMemoryBackend::new())  // B = InMemoryBackend
    /// .with_backend(PostgresBackend::new())  // B = PostgresBackend
    /// ```
    pub fn with_backend<B: StorageBackend>(self, backend: B) -> Scheduler<B> {
        Scheduler {
            backend,
            config: self.config,
            _phantom: PhantomData,
        }
    }

    /// Configure before setting backend.
    pub fn with_config(mut self, config: SchedulerConfig) -> Self {
        self.config = config;
        self
    }
}

impl<B: StorageBackend> Scheduler<B> {
    /// Create a Scheduler directly with a backend (convenience).
    ///
    /// Equivalent to `Scheduler::new().with_backend(backend)`.
    pub fn with_backend(backend: B) -> Self {
        Self {
            backend,
            config: SchedulerConfig::default(),
            message_tx: None,
            _phantom: PhantomData,
        }
    }

    /// Create with backend and config (current implementation).
    pub fn new(backend: B, config: SchedulerConfig) -> Self {
        Self {
            backend,
            config,
            message_tx: None,
            _phantom: PhantomData,
        }
    }

    /// Chain: update configuration after construction.
    pub fn with_config(mut self, config: SchedulerConfig) -> Self {
        self.config = config;
        self
    }

    /// Set the message sender for task notifications.
    ///
    /// Only `TaskMessage` events (progress, checkpoints, notifications)
    /// are forwarded through this channel. Lifecycle events (DagStarted,
    /// TaskCompleted, etc.) are internal to the Scheduler.
    ///
    /// The caller creates the channel and keeps the receiver.
    /// This allows flexible consumption:
    /// - Console output (CLI)
    /// - gRPC streaming (service)
    /// - Message broker publishing (distributed)
    ///
    /// For overall status, use polling via `get_execution()`.
    ///
    /// # Example
    /// ```ignore
    /// let (message_tx, message_rx) = mpsc::channel(100);
    /// let scheduler = Scheduler::with_backend(backend)
    ///     .with_message_sender(message_tx);
    ///
    /// // Caller consumes task messages
    /// tokio::spawn(async move {
    ///     while let Some(msg) = message_rx.recv().await {
    ///         println!("[{}] {}: {:?}", msg.task_name, msg.message_type, msg.payload);
    ///     }
    /// });
    ///
    /// // Poll for overall status
    /// let exec = scheduler.get_execution(&id).await?;
    /// ```
    pub fn with_message_sender(mut self, tx: mpsc::Sender<TaskMessage>) -> Self {
        self.message_tx = Some(tx);
        self
    }

    // Future: when Executor trait is implemented
    // pub fn with_executor<E: Executor>(self, executor: E) -> Scheduler<B, E> { ... }
}

// ============================================================================
// Configuration (Lite Builder Pattern)
// ============================================================================

/// Scheduler configuration with builder methods.
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    /// Maximum parallel tasks
    pub max_parallelism: usize,
    /// DAG-level retry configuration
    pub dag_retry: DagRetryConfig,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            max_parallelism: 4,
            dag_retry: DagRetryConfig::default(),
        }
    }
}

impl SchedulerConfig {
    /// Set maximum parallelism.
    pub fn with_max_parallelism(mut self, max: usize) -> Self {
        self.max_parallelism = max;
        self
    }

    /// Set DAG retry configuration.
    pub fn with_dag_retry(mut self, config: DagRetryConfig) -> Self {
        self.dag_retry = config;
        self
    }
}

/// DAG-level retry configuration with builder methods.
#[derive(Debug, Clone)]
pub struct DagRetryConfig {
    /// Maximum DAG-level retry attempts (1 = no retry)
    pub max_attempts: u32,
    /// Delay before DAG retry
    pub retry_delay: Duration,
}

impl Default for DagRetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            retry_delay: Duration::from_secs(5),
        }
    }
}

impl DagRetryConfig {
    /// Set maximum retry attempts.
    pub fn with_max_attempts(mut self, attempts: u32) -> Self {
        self.max_attempts = attempts;
        self
    }

    /// Set retry delay.
    pub fn with_retry_delay(mut self, delay: Duration) -> Self {
        self.retry_delay = delay;
        self
    }
}
```

### Construction Examples

```rust
// Minimal - just backend
let scheduler = Scheduler::with_backend(InMemoryBackend::new());

// With config chaining
let scheduler = Scheduler::with_backend(postgres_backend)
    .with_config(SchedulerConfig::default()
        .with_max_parallelism(8)
        .with_dag_retry(DagRetryConfig::default().with_max_attempts(3)));

// Using builder start point
let scheduler = Scheduler::new()
    .with_config(SchedulerConfig::default().with_max_parallelism(16))
    .with_backend(in_memory_backend);

// Legacy two-argument constructor (still supported)
let scheduler = Scheduler::new(backend, config);
```

### DAG Execution State

```rust
// libs/orchestrator/src/state.rs

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Persistent DAG execution record
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagExecution {
    pub id: Uuid,
    pub dag_name: String,
    pub dag_version: String,
    pub status: DagStatus,
    pub task_count: usize,
    pub tasks_completed: usize,
    pub tasks_failed: usize,
    pub attempt: u32,
    pub max_attempts: u32,
    pub payload: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DagStatus {
    Pending,
    Running,
    Completed,
    Failed,
    RollingBack,
    RolledBack,
}

/// Persistent task state record
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskState {
    pub id: Uuid,
    pub dag_execution_id: Uuid,
    pub task_id: TaskId,
    pub task_name: String,
    pub status: TaskStatus,
    pub is_rollback: bool,
    pub rollback_for: Option<String>,
    pub payload: serde_json::Value,
    pub result: Option<serde_json::Value>,
    pub error: Option<String>,
    pub attempt: u32,
    pub max_attempts: u32,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Pending,       // Waiting to be executed (never attempted)
    RetryPending,  // Failed but has retries available (Scheduler will redispatch)
    Scheduled,     // Dispatched to Worker, waiting for confirmation
    Running,       // Worker confirmed execution started
    Completed,     // Completed successfully (terminal)
    Failed,        // Failed with no retries left (terminal)
    Skipped,       // Dependency failed (terminal)
}
```

---

## Public API

The Scheduler exposes a minimal, focused API organized into four categories:

### Accessors

```rust
impl<B: StorageBackend> Scheduler<B> {
    /// Get a reference to the storage backend.
    pub fn backend(&self) -> &B;

    /// Get a reference to the configuration.
    pub fn config(&self) -> &SchedulerConfig;

    /// Get the maximum parallelism setting.
    pub fn max_parallelism(&self) -> usize;
}
```

### Execution Methods

```rust
impl<B: StorageBackend> Scheduler<B> {
    /// Schedule a new DAG for execution.
    ///
    /// Creates DagExecution and TaskState records in storage.
    /// Returns the execution ID for tracking.
    pub async fn schedule(&self, dag: &Dag) -> DagResult<ExecutionId>;

    /// Run a DAG to completion (convenience method).
    ///
    /// Equivalent to `schedule()` followed by `run_to_completion()`.
    /// Use this for simple one-shot DAG execution.
    pub async fn run(&self, dag: &Dag) -> DagResult<DagExecution>;

    /// Run a single scheduling cycle (blocking).
    ///
    /// Finds ready tasks, executes them (blocking), updates state.
    /// Returns after one batch of tasks completes.
    ///
    /// This allows the caller to:
    /// - Report progress between cycles
    /// - Check for cancellation
    /// - Update UI/logs
    ///
    /// # Returns
    /// * `true` if work was done (tasks executed)
    /// * `false` if DAG is complete or blocked
    pub async fn tick(&self, execution_id: &ExecutionId) -> DagResult<bool>;

    /// Run execution to completion (blocking).
    ///
    /// Calls `tick()` in a loop until DAG completes or fails.
    /// Handles DAG-level retries and rollback coordination.
    pub async fn run_to_completion(&self, execution_id: &ExecutionId) -> DagResult<DagExecution>;
}
```

### Recovery Methods

```rust
impl<B: StorageBackend> Scheduler<B> {
    /// Find all incomplete DAG executions.
    ///
    /// Used for crash recovery - finds executions with status `Running`.
    pub async fn find_incomplete(&self) -> DagResult<Vec<DagExecution>>;

    /// Resume an incomplete DAG execution.
    ///
    /// Loads state from storage, validates DAG version compatibility,
    /// and continues execution from the last known state.
    pub async fn resume(&self, execution_id: &ExecutionId) -> DagResult<DagExecution>;
}
```

### Query Methods

```rust
impl<B: StorageBackend> Scheduler<B> {
    /// Get current state of a DAG execution.
    pub async fn get_execution(&self, execution_id: &ExecutionId) -> DagResult<Option<DagExecution>>;

    /// Get all task states for an execution.
    pub async fn get_task_states(&self, execution_id: &ExecutionId) -> DagResult<Vec<TaskState>>;
}
```

### Usage Patterns

The Scheduler separates **status** (polling) from **messages** (push):

```rust
// Pattern 1: CLI with status polling + task messages (Phase 0)
let (message_tx, mut message_rx) = mpsc::channel(100);
let scheduler = Scheduler::with_backend(backend)
    .with_message_sender(message_tx);

// Spawn message consumer for task notifications
tokio::spawn(async move {
    while let Some(msg) = message_rx.recv().await {
        // TaskMessage { task_name, message_type, payload }
        match msg.message_type.as_str() {
            "progress" => println!("  {}: {:?}", msg.task_name, msg.payload),
            "checkpoint" => println!("  {} checkpoint saved", msg.task_name),
            _ => {}
        }
    }
});

// Poll for overall status between ticks
let execution_id = scheduler.schedule(&dag).await?;
loop {
    let exec = scheduler.get_execution(&execution_id).await?.unwrap();
    if exec.status.is_terminal() {
        break;
    }
    println!("Progress: {}/{} tasks", exec.tasks_completed, exec.task_count);
    scheduler.tick(&execution_id).await?;
}

// Pattern 2: Simple execution (no messages, just polling)
let scheduler = Scheduler::with_backend(backend);
let execution_id = scheduler.schedule(&dag).await?;
loop {
    let exec = scheduler.get_execution(&execution_id).await?.unwrap();
    if exec.status.is_terminal() {
        break;
    }
    println!("Progress: {}/{}", exec.tasks_completed, exec.task_count);
    scheduler.tick(&execution_id).await?;
}

// Pattern 3: gRPC service (Phase 2)
// - Status: client polls GetStatus() RPC
// - Messages: server streams TaskMessage via StreamMessages() RPC
let (message_tx, mut message_rx) = mpsc::channel(100);
let scheduler = Scheduler::with_backend(backend)
    .with_message_sender(message_tx);

// Forward task messages to gRPC stream
tokio::spawn(async move {
    while let Some(msg) = message_rx.recv().await {
        grpc_stream.send(msg.into()).await?;
    }
});

// Pattern 4: Message broker (Phase 3)
// - Status: polled from storage or cached
// - Messages: published to topic
let (message_tx, mut message_rx) = mpsc::channel(100);
let scheduler = Scheduler::with_backend(backend)
    .with_message_sender(message_tx);

tokio::spawn(async move {
    while let Some(msg) = message_rx.recv().await {
        nats.publish("orchestrator.messages", msg.to_json()).await?;
    }
});

// Pattern 5: Recovery on startup
for incomplete in scheduler.find_incomplete().await? {
    tracing::info!("Resuming execution {}", incomplete.id);
    scheduler.resume(&incomplete.id).await?;
}
```

**Summary:**
| Concern | Mechanism | Use Case |
|---------|-----------|----------|
| **Status** | Polling `get_execution()` | Overall progress, completion |
| **Messages** | Push via `message_tx` | Progress updates, notifications, checkpoints |

### Service Architecture (Future)

The API is designed to evolve into a standalone gRPC service:

```
┌─────────────────────┐         gRPC          ┌─────────────────────┐
│   CLI (pctl)        │ ◄──────────────────► │  Orchestrator Svc   │
│                     │                       │                     │
│  - schedule()       │  ScheduleRequest      │  - Scheduler        │
│  - get_status()     │  GetStatusRequest     │  - tick() loop      │
│  - stream_progress()│  ProgressStream       │  - StorageBackend   │
└─────────────────────┘                       └─────────────────────┘
```

**Service side** - continuous execution loop:

```rust
// Orchestrator service runs tick() continuously
async fn execution_loop(scheduler: Scheduler<B>) {
    loop {
        for exec in scheduler.find_incomplete().await? {
            scheduler.tick(&exec.id).await?;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
```

**gRPC service methods** map directly to Scheduler API:

```rust
service OrchestratorService {
    rpc Schedule(ScheduleRequest) returns (ExecutionId);
    rpc GetStatus(ExecutionId) returns (DagExecution);
    rpc StreamProgress(ExecutionId) returns (stream ProgressUpdate);
    rpc Cancel(ExecutionId) returns (CancelResponse);
    rpc ListIncomplete(Empty) returns (ExecutionList);
}
```

**CLI becomes thin client**:

```rust
// CLI makes gRPC calls, no longer runs Scheduler directly
let execution_id = client.schedule("provision", payload).await?;

let mut stream = client.stream_progress(execution_id).await?;
while let Some(update) = stream.next().await {
    println!("Progress: {}/{}", update.completed, update.total);
}
```

This separation allows:
- **Horizontal scaling**: Multiple service instances with distributed locks
- **Decoupled clients**: CLI, web UI, other services can query status
- **Long-running DAGs**: Service persists across client disconnects

---

## Core Operations

### Running a DAG

```rust
impl<B: StorageBackend> Scheduler<B> {
    /// Execute a DAG to completion
    pub async fn run(&self, dag: Dag) -> Result<DagResult, SchedulerError> {
        // 1. Initialize execution state
        let execution = self.initialize_execution(&dag).await?;

        // 2. Run the execution loop
        self.run_loop(execution, &dag).await
    }

    async fn initialize_execution(&self, dag: &Dag) -> Result<DagExecution, SchedulerError> {
        self.backend.transaction(|mut tx| Box::pin(async move {
            // Create DAG execution record
            let execution = DagExecution {
                id: Uuid::now_v7(),
                dag_name: dag.name.clone(),
                dag_version: dag.version.clone(),
                status: DagStatus::Running,
                task_count: dag.tasks.len(),
                tasks_completed: 0,
                tasks_failed: 0,
                attempt: 1,
                max_attempts: dag.max_attempts,
                payload: dag.payload.clone(),
                created_at: Utc::now(),
                completed_at: None,
            };
            tx.set("dag_executions", &execution.id.to_string(), &execution).await?;

            // Create task state records
            for (task_id, task) in &dag.tasks {
                let task_state = TaskState {
                    id: Uuid::now_v7(),
                    dag_execution_id: execution.id,
                    task_id: *task_id,
                    task_name: task.name.clone(),
                    status: TaskStatus::Pending,
                    is_rollback: task.is_rollback,
                    rollback_for: task.rollback_for.clone(),
                    payload: task.payload.clone(),
                    result: None,
                    error: None,
                    attempt: 0,
                    max_attempts: task.max_attempts,
                    created_at: Utc::now(),
                    started_at: None,
                    completed_at: None,
                };
                let key = format!("{}:{}", execution.id, task_id.0);
                tx.set("task_states", &key, &task_state).await?;
            }

            Ok(execution)
        })).await
    }
}
```

### Execution Loop

```rust
impl<B: StorageBackend> Scheduler<B> {
    async fn run_loop(
        &self,
        mut execution: DagExecution,
        dag: &Dag,
    ) -> Result<DagResult, SchedulerError> {
        // Emit DagStarted event
        self.emit_dag_started(&execution).await?;

        loop {
            // Load current task states
            let task_states = self.load_task_states(execution.id).await?;

            // Find ready tasks (dependencies satisfied, not yet run)
            let ready = self.find_ready_tasks(dag, &task_states);

            if ready.is_empty() {
                // Check completion status
                let completed = task_states.iter()
                    .filter(|t| t.status == TaskStatus::Completed)
                    .count();
                let failed = task_states.iter()
                    .filter(|t| t.status == TaskStatus::Failed)
                    .count();

                if completed == dag.tasks.len() {
                    // All tasks completed successfully
                    return self.complete_dag(&mut execution, DagStatus::Completed).await;
                } else if failed > 0 {
                    // Some tasks failed - check for DAG retry
                    return self.handle_dag_failure(&mut execution, dag, &task_states).await;
                } else {
                    // Blocked - this shouldn't happen with valid DAGs
                    return Err(SchedulerError::DagBlocked);
                }
            }

            // Execute ready tasks (up to max_parallelism)
            let batch: Vec<_> = ready
                .into_iter()
                .take(self.config.max_parallelism)
                .collect();

            let results = self.executor.run_batch(batch).await;

            // Update task states based on results
            for result in results {
                self.update_task_state(&mut execution, result).await?;
            }
        }
    }

    fn find_ready_tasks<'a>(
        &self,
        dag: &'a Dag,
        task_states: &[TaskState],
    ) -> Vec<&'a Task> {
        let completed: HashSet<TaskId> = task_states
            .iter()
            .filter(|t| t.status == TaskStatus::Completed)
            .map(|t| t.task_id)
            .collect();

        let pending_or_failed: HashSet<TaskId> = task_states
            .iter()
            .filter(|t| matches!(t.status, TaskStatus::Pending | TaskStatus::Failed))
            .map(|t| t.task_id)
            .collect();

        dag.tasks
            .values()
            .filter(|task| {
                // Task must be pending or retryable
                pending_or_failed.contains(&task.id) &&
                // All dependencies must be completed
                task.depends_on.iter().all(|dep| completed.contains(dep)) &&
                // Skip rollback tasks during normal execution
                !task.is_rollback
            })
            .collect()
    }
}
```

### DAG Failure and Rollback

```rust
impl<B: StorageBackend> Scheduler<B> {
    async fn handle_dag_failure(
        &self,
        execution: &mut DagExecution,
        dag: &Dag,
        task_states: &[TaskState],
    ) -> Result<DagResult, SchedulerError> {
        // Check if we can retry
        if execution.attempt < execution.max_attempts {
            if dag.has_rollback {
                // Run rollback tasks first
                self.run_rollback(execution, dag, task_states).await?;
            }

            // Increment attempt and reset task states
            execution.attempt += 1;
            self.reset_for_retry(execution, dag).await?;

            // Emit retry event
            self.emit_dag_retrying(execution).await?;

            // Wait before retry
            tokio::time::sleep(self.config.dag_retry.retry_delay).await;

            // Continue execution loop
            return self.run_loop(execution.clone(), dag).await;
        }

        // No more retries - fail the DAG
        self.complete_dag(execution, DagStatus::Failed).await
    }

    async fn run_rollback(
        &self,
        execution: &mut DagExecution,
        dag: &Dag,
        task_states: &[TaskState],
    ) -> Result<(), SchedulerError> {
        execution.status = DagStatus::RollingBack;
        self.save_execution(execution).await?;

        // Find completed tasks that have rollback handlers
        let completed_tasks: Vec<_> = task_states
            .iter()
            .filter(|t| t.status == TaskStatus::Completed && !t.is_rollback)
            .collect();

        // Find rollback tasks for completed tasks (in reverse order)
        let rollback_tasks: Vec<_> = dag.tasks
            .values()
            .filter(|t| {
                t.is_rollback &&
                t.rollback_for.as_ref().map_or(false, |name| {
                    completed_tasks.iter().any(|ct| ct.task_name == *name)
                })
            })
            .collect();

        // Execute rollback tasks in reverse dependency order
        for task in rollback_tasks.into_iter().rev() {
            let result = self.executor.run_single(task).await;
            self.update_task_state(execution, result).await?;
        }

        Ok(())
    }

    async fn complete_dag(
        &self,
        execution: &mut DagExecution,
        status: DagStatus,
    ) -> Result<DagResult, SchedulerError> {
        execution.status = status;
        execution.completed_at = Some(Utc::now());
        self.save_execution(execution).await?;

        match status {
            DagStatus::Completed => {
                self.emit_dag_completed(execution).await?;
                Ok(DagResult::Completed)
            }
            DagStatus::Failed => {
                self.emit_dag_failed(execution).await?;
                Ok(DagResult::Failed)
            }
            _ => unreachable!(),
        }
    }
}
```

---

## Recovery

### Resume Incomplete DAG

```rust
impl<B: StorageBackend> Scheduler<B> {
    /// Find and resume an incomplete DAG execution
    pub async fn resume(&self) -> Result<Option<DagResult>, SchedulerError> {
        // Find incomplete execution
        let executions: Vec<DagExecution> = self.backend
            .query("dag_executions", &Filter::eq("status", "running"))
            .await?;

        let Some(execution) = executions.into_iter().next() else {
            return Ok(None);
        };

        // Rebuild DAG from registry
        let dag = self.rebuild_dag(&execution)?;

        // Continue execution
        let result = self.run_loop(execution, &dag).await?;
        Ok(Some(result))
    }

    fn rebuild_dag(&self, execution: &DagExecution) -> Result<Dag, SchedulerError> {
        // Look up DAG definition by name and version
        let registry = crate::dag::get_registry();

        let dag = registry
            .get(&execution.dag_name)
            .ok_or_else(|| SchedulerError::DagNotFound(execution.dag_name.clone()))?;

        // Verify version compatibility
        if dag.version != execution.dag_version {
            return Err(SchedulerError::VersionMismatch {
                expected: execution.dag_version.clone(),
                found: dag.version.clone(),
            });
        }

        Ok(dag.clone())
    }
}
```

---

## Event Emission

The Scheduler emits events at key lifecycle points. See [Event Contract](#event-contract) below for the full specification.

```rust
impl<B: StorageBackend> Scheduler<B> {
    async fn emit_dag_started(&self, execution: &DagExecution) -> Result<(), SchedulerError> {
        self.emit_event(Event::DagStarted {
            execution_id: execution.id,
            dag_name: execution.dag_name.clone(),
            dag_version: execution.dag_version.clone(),
            task_count: execution.task_count,
            payload: execution.payload.clone(),
            timestamp: Utc::now(),
        }).await
    }

    async fn emit_dag_completed(&self, execution: &DagExecution) -> Result<(), SchedulerError> {
        self.emit_event(Event::DagCompleted {
            execution_id: execution.id,
            dag_name: execution.dag_name.clone(),
            dag_version: execution.dag_version.clone(),
            tasks_completed: execution.tasks_completed,
            payload: execution.payload.clone(),
            timestamp: Utc::now(),
        }).await
    }

    async fn emit_dag_failed(&self, execution: &DagExecution) -> Result<(), SchedulerError> {
        let failed_tasks = self.load_task_states(execution.id).await?
            .into_iter()
            .filter(|t| t.status == TaskStatus::Failed)
            .map(|t| t.task_name.clone())
            .collect();

        self.emit_event(Event::DagFailed {
            execution_id: execution.id,
            dag_name: execution.dag_name.clone(),
            dag_version: execution.dag_version.clone(),
            tasks_completed: execution.tasks_completed,
            failed_tasks,
            payload: execution.payload.clone(),
            timestamp: Utc::now(),
        }).await
    }
}
```

---

## Event Contract

This section defines the event contract for DAG and task lifecycle events. The contract ensures consistency across all events for correlation, tracing, and consumer simplicity.

### Design Principles

1. **Correlation**: Every event includes `execution_id` and `dag_name` for easy correlation without maintaining state
2. **Versioning**: All DAG events include `dag_version` to track which code version ran
3. **Progress visibility**: Task events include `attempt`/`max_attempts` for progress display ("attempt 2/3")
4. **Output capture**: `TaskCompleted` includes `result` (task output) separate from `payload` (task input)
5. **Failure context**: `DagFailed` includes `tasks_completed` to show how far execution progressed

### Identifiers

| Type | Underlying | Usage |
|------|-----------|-------|
| `execution_id` | `Uuid` (v7) | Unique DAG execution instance, time-ordered |
| `task_id` | `Uuid` (v7) | Unique task instance within an execution, time-ordered |

Both use UUIDv7 for:
- Time-ordering (UUIDv7 embeds timestamp)
- No collision risk in distributed execution
- Consistent correlation across services

### Common Fields

All events share these fields:

| Field | Type | Description |
|-------|------|-------------|
| `execution_id` | `Uuid` | Unique execution instance ID (v7 UUID) |
| `dag_name` | `String` | Name of the DAG definition |
| `payload` | `serde_json::Value` | Opaque JSON for control plane |
| `timestamp` | `DateTime<Utc>` | When event was emitted |

### DAG Events

DAG events additionally include `dag_version`:

#### DagStarted

Emitted before the first task runs.

```rust
DagStarted {
    execution_id: Uuid,
    dag_name: String,
    dag_version: String,      // e.g., "1.5"
    task_count: usize,        // Total tasks in DAG
    payload: Value,
    timestamp: DateTime<Utc>,
}
```

#### DagCompleted

Emitted when all tasks complete successfully.

```rust
DagCompleted {
    execution_id: Uuid,
    dag_name: String,
    dag_version: String,
    tasks_completed: usize,   // Always equals task_count
    payload: Value,
    timestamp: DateTime<Utc>,
}
```

#### DagFailed

Emitted when the DAG cannot continue (tasks failed and no more retries).

```rust
DagFailed {
    execution_id: Uuid,
    dag_name: String,
    dag_version: String,
    tasks_completed: usize,   // How many succeeded before failure
    failed_tasks: Vec<String>,// Task names that failed (for display)
    payload: Value,
    timestamp: DateTime<Utc>,
}
```

### Task Events

Task events include `task_id` and `task_name` in addition to common fields:

#### TaskStarted

Emitted when a task begins execution.

```rust
TaskStarted {
    execution_id: Uuid,
    dag_name: String,
    task_id: Uuid,
    task_name: String,
    attempt: u32,             // Which attempt (1-indexed)
    max_attempts: u32,        // Total allowed attempts
    payload: Value,           // Task input payload
    timestamp: DateTime<Utc>,
}
```

#### TaskCompleted

Emitted when a task succeeds.

```rust
TaskCompleted {
    execution_id: Uuid,
    dag_name: String,
    task_id: Uuid,
    task_name: String,
    attempt: u32,             // Which attempt succeeded
    result: Value,            // Task output/return value
    payload: Value,           // Original task input payload
    timestamp: DateTime<Utc>,
}
```

**Note**: `result` contains the task's return value (output), while `payload` contains the task's input context. This separation allows the control plane to distinguish input from output.

#### TaskFailed

Emitted when a task fails. The Scheduler decides whether to retry based on
`current_attempt < max_attempts`. Worker just reports the failure.

```rust
TaskFailed {
    execution_id: Uuid,
    dag_name: String,
    task_id: Uuid,
    task_name: String,
    attempt_id: Uuid,         // Unique ID for this specific attempt
    request_id: Uuid,         // For ack correlation
    error: String,            // Error message
    attempt: u32,             // Which attempt failed
    max_attempts: u32,        // Total allowed attempts
    payload: Value,
    timestamp: DateTime<Utc>,
}
```

**Note:** The `will_retry` field was removed. The Scheduler owns all retry decisions
based on the task's `current_attempt` vs `max_attempts` in TaskState. When handling
TaskFailed, the Scheduler sets the task to `RetryPending` (has retries) or `Failed`
(exhausted).

#### TaskRetrying

Emitted when a task will retry after a delay.

```rust
TaskRetrying {
    execution_id: Uuid,
    dag_name: String,
    task_id: Uuid,
    task_name: String,
    attempt: u32,             // Next attempt number (1-indexed)
    max_attempts: u32,        // Total allowed attempts
    delay_ms: u64,            // Delay before retry in milliseconds
    payload: Value,
    timestamp: DateTime<Utc>,
}
```

#### TaskMessage

Emitted when a task sends a progress/checkpoint message.

```rust
TaskMessage {
    execution_id: Uuid,
    dag_name: String,
    task_id: Uuid,
    task_name: String,
    message_type: String,     // e.g., "progress", "checkpoint"
    payload: Value,           // Message-specific data
    timestamp: DateTime<Utc>,
}
```

### Event Sequence Example

Typical successful execution:

```
DagStarted { execution_id: X, dag_name: "provision", dag_version: "1.5", task_count: 3 }
  TaskStarted { task_name: "create_db", attempt: 1, max_attempts: 3 }
  TaskCompleted { task_name: "create_db", attempt: 1, result: {"db_url": "..."} }
  TaskStarted { task_name: "run_migrations", attempt: 1, max_attempts: 3 }
  TaskCompleted { task_name: "run_migrations", attempt: 1, result: {} }
  TaskStarted { task_name: "create_bucket", attempt: 1, max_attempts: 3 }
  TaskCompleted { task_name: "create_bucket", attempt: 1, result: {"bucket": "..."} }
DagCompleted { dag_version: "1.5", tasks_completed: 3 }
```

Execution with retry:

```
DagStarted { execution_id: X, dag_name: "provision", dag_version: "1.5", task_count: 3 }
  TaskStarted { task_name: "create_db", attempt: 1, max_attempts: 3 }
  TaskFailed { task_name: "create_db", attempt: 1, max_attempts: 3 }
  # Scheduler sets task to RetryPending, next tick redispatches
  TaskStarted { task_name: "create_db", attempt: 2, max_attempts: 3 }
  TaskCompleted { task_name: "create_db", attempt: 2, result: {"db_url": "..."} }
  ...
DagCompleted { dag_version: "1.5", tasks_completed: 3 }
```

---

## Error Types

```rust
// libs/orchestrator/src/scheduler/error.rs

use thiserror::Error;

#[derive(Debug, Error)]
pub enum SchedulerError {
    #[error("Storage error: {0}")]
    Storage(#[from] StorageError),

    #[error("DAG is blocked - no ready tasks but not complete")]
    DagBlocked,

    #[error("DAG not found: {0}")]
    DagNotFound(String),

    #[error("Invalid version format: {0}")]
    InvalidVersion(String),

    #[error("Incompatible version: cannot resume {original} with {current}, missing tasks: {missing_tasks:?}")]
    IncompatibleVersion {
        original: String,
        current: String,
        missing_tasks: Vec<String>,
    },

    #[error("Major version {major} not found for DAG {name}")]
    MajorVersionNotFound { name: String, major: u32 },

    #[error("Result schema incompatible: task {task} output missing fields required by {dependent}: {error}")]
    IncompatibleResultSchema {
        task: String,
        dependent: String,
        error: String,
    },

    #[error("Event channel closed")]
    EventChannelClosed,

    #[error("Event acknowledgment timeout")]
    AckTimeout,

    #[error("Event handler failed: {0}")]
    HandlerFailed(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagResult {
    Completed,
    Failed,
}
```

---

## Module Structure

```
libs/orchestrator/src/
├── state.rs                # DagExecution, TaskState, status enums (crate root)
├── scheduler/
│   ├── mod.rs              # Scheduler struct, builder methods, public API
│   ├── config.rs           # SchedulerConfig, DagRetryConfig
│   ├── error.rs            # SchedulerError, DagResult
│   ├── execution.rs        # DAG execution entry points (run, tick)
│   ├── handlers.rs         # Event handlers (task completed/failed)
│   ├── messages.rs         # Event emission helpers
│   ├── queries.rs          # Status queries (get_execution, get_task_states)
│   ├── recovery.rs         # Resume and crash recovery
│   └── triggers.rs         # Trigger event handling
├── orchestration/          # Orchestration logic (internal)
│   ├── mod.rs              # Re-exports
│   ├── initialization.rs   # DAG execution initialization
│   ├── resolution.rs       # Dependency resolution, ready task finding
│   ├── state_updates.rs    # Task/execution state transitions
│   ├── validation.rs       # Compatibility and schema validation
│   ├── input.rs            # Task input assembly (dead_code)
│   ├── retry.rs            # Retry coordination (dead_code)
│   └── rollback.rs         # Rollback coordination (dead_code)
├── registry/
│   ├── mod.rs              # DagRegistry, auto-registration
│   └── version.rs          # Version struct, ordering
```

---

## Usage Example

```rust
use pergamini_orchestrator::{
    scheduler::{Scheduler, SchedulerConfig, DagRetryConfig},
    storage::PostgresBackend,
};

// Create scheduler with lite builder pattern
let scheduler = Scheduler::with_backend(PostgresBackend::connect(&database_url).await?)
    .with_config(SchedulerConfig::default()
        .with_max_parallelism(8)
        .with_dag_retry(DagRetryConfig::default().with_max_attempts(3)));

// Simple: Run DAG to completion
let dag = ProvisionDag::new(tenant_id, clients).into_dag();
let execution = scheduler.run(dag).await?;

match execution.status {
    DagStatus::Completed => println!("DAG completed successfully"),
    DagStatus::Failed => println!("DAG failed after retries"),
    _ => unreachable!(),
}

// Advanced: Run with progress updates
let execution_id = scheduler.schedule(&dag).await?;
loop {
    let exec = scheduler.get_execution(&execution_id).await?.unwrap();
    if exec.status.is_terminal() {
        println!("Final status: {:?}", exec.status);
        break;
    }
    println!("Progress: {}/{}", exec.tasks_completed, exec.task_count);
    scheduler.tick(&execution_id).await?;
}
```

---

## Implementation Checklist

**Feature:** [EPIC002-F0] Scheduler Core

| Task | Description | Status |
|------|-------------|--------|
| EPIC002-F0-01 | Core Scheduler struct and config | ✅ Done |
| EPIC002-F0-02 | State types (DagExecution, TaskState) | ✅ Done |
| EPIC002-F0-03 | Execution loop and dependency resolution | ✅ Done |
| EPIC002-F0-04 | DAG-level retry and rollback coordination | ✅ Done |
| EPIC002-F0-05 | Recovery (resume incomplete DAGs) | ✅ Done |
| EPIC002-F0-06 | Event emission integration | ✅ Done |
| EPIC002-F0-07 | DagRegistry and version resolution | ✅ Done |
| EPIC002-F0-08 | Compatibility validation (task name checks) | ✅ Done |
| EPIC002-F0-09 | Task graph snapshot testing infrastructure | ✅ Done |
| EPIC002-F0-10 | Deprecation marker support in #[task] macro | ✅ Done |
| EPIC002-F0-11 | Active execution protection | ✅ Done |
| EPIC002-F0-12 | Result schema validation on resume | ✅ Done |
| EPIC002-F0-13 | ResumePolicy with re-run support | ✅ Done |
| EPIC002-F0-14 | Integration tests | ✅ Done |
| EPIC002-F0-15 | Main Scheduler public API (schedule, tick, run) | ✅ Done |
| EPIC002-F0-16 | Task-level idempotency and rollback validation | ✅ Done |
| EPIC002-F0-17 | Add output_schema to task graph snapshots | ✅ Done |
| EPIC002-F0-18 | Implement Scheduler Event Emission | ✅ Done |
| EPIC002-F0-19 | Integrate assemble_task_input into scheduler | ⏳ Pending |

### Implementation Summary

All tasks implemented in `libs/orchestrator/src/`:

**State types** (`state.rs` at crate root):
- DagExecution, TaskState, DagStatus, TaskStatus
- Moved to crate root to avoid circular dependencies

**Scheduler module** (`scheduler/`):
- `mod.rs` - Scheduler struct with builder methods
- `config.rs` - SchedulerConfig, DagRetryConfig with builder methods
- `error.rs` - SchedulerError, DagResult
- `execution.rs` - run(), tick() entry points
- `handlers.rs` - Task completion/failure event handlers
- `messages.rs` - Event emission helpers
- `queries.rs` - get_execution(), get_task_states()
- `recovery.rs` - Resume and crash recovery
- `triggers.rs` - Trigger event handling

**Orchestration module** (`orchestration/` - internal):
- `initialization.rs` - DAG execution and task state creation
- `resolution.rs` - Dependency resolution, find_ready_tasks
- `state_updates.rs` - State transition functions
- `validation.rs` - Compatibility and schema validation
- `input.rs`, `retry.rs`, `rollback.rs` - Prepared for integration (see DES003-16 card)

**Core modules**:
- `registry.rs` - DagRegistry with version resolution
- `schema.rs` - OutputSchema validation with typed DSL support
- `events.rs` - Event emission and TaskMessage types
- `dag.rs` - DAG structure with TaskGraph snapshots

**Test coverage**: 480+ tests including integration tests and snapshot tests
