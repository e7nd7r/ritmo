---
title: "DES-003-T: Scheduler Testing Scenarios"
date: 2025-12-08
status: completed
iteration: 4
author: Pergamini Team
tags: [design, pctl, orchestrator, scheduler, testing, integration-tests]
priority: high
epic: EPIC-002
feature: EPIC002-F0
related_designs: [DES-003]
changelog:
  - 2025-01-02 (v4): Added epic/feature fields
  - 2025-12-10 (v3): Implementation complete - 321+ tests covering all scenarios
  - 2025-12-09 (v2): Added always_rerun and rerun_on_schema_mismatch test scenarios
  - 2025-12-08 (v1): Initial testing scenarios document
---

# DES-003-T: Scheduler Testing Scenarios

## Overview

This document defines exhaustive testing scenarios for the Scheduler component, with focus on DAG versioning, compatibility validation, and recovery behavior.

**Parent design:** [DES-003: Scheduler](./003-scheduler.md)

**Purpose:**
1. Mental validation of versioning strategy
2. Specification for integration tests
3. Edge case documentation

---

## Test Categories

| Category | Focus |
|----------|-------|
| [1. Version Resolution](#1-version-resolution) | Registry lookups, version selection |
| [2. Compatibility Validation](#2-compatibility-validation) | Task name/graph checks on resume |
| [3. Resume & Recovery](#3-resume--recovery) | Crash recovery, state restoration |
| [4. Rollback](#4-rollback) | Rollback task execution with versions |
| [5. Concurrent Execution](#5-concurrent-execution) | Multiple DAGs, version isolation |
| [6. Schema Validation](#6-schema-validation) | Output schema checks |
| [7. Active Execution Protection](#7-active-execution-protection) | Version removal safety |
| [8. Edge Cases](#8-edge-cases) | Error handling, malformed data |

---

## 1. Version Resolution

### 1.1 New Run - Latest Major Selected

**Setup:**
```
Registry:
  provision v1.5
  provision v2.0
  provision v2.3
```

**Action:** `scheduler.run("provision", None)`

**Expected:**
- Resolves to v2.3 (highest major = 2, highest minor in major 2 = 3)
- `DagExecution.dag_version = "2.3"`

**Test:**
```rust
#[tokio::test]
async fn test_new_run_selects_latest_major() {
    let registry = DagRegistry::new();
    registry.register(mock_dag("provision", "1.5"));
    registry.register(mock_dag("provision", "2.0"));
    registry.register(mock_dag("provision", "2.3"));

    let dag = registry.get_latest("provision").unwrap();
    assert_eq!(dag.version, Version::new(2, 3));
}
```

---

### 1.2 New Run - Single Version Available

**Setup:**
```
Registry:
  provision v1.0
```

**Action:** `scheduler.run("provision", None)`

**Expected:**
- Resolves to v1.0
- Works correctly (no comparison needed)

---

### 1.3 Retry - Same Major, Latest Minor

**Setup:**
```
Registry:
  provision v1.5  (current)
  provision v2.3

Execution:
  dag_version = "1.3"
  status = "running"
  attempt = 1
```

**Action:** `scheduler.retry(execution)`

**Expected:**
- Parses original version: major = 1
- Calls `get_latest_minor("provision", 1)` → v1.5
- Does NOT use v2.3
- `execution.dag_version` remains "1.3" (original), but runs with v1.5 code

**Test:**
```rust
#[tokio::test]
async fn test_retry_uses_same_major_latest_minor() {
    let registry = DagRegistry::new();
    registry.register(mock_dag("provision", "1.3"));
    registry.register(mock_dag("provision", "1.5"));
    registry.register(mock_dag("provision", "2.3"));

    let execution = DagExecution {
        dag_version: "1.3".to_string(),
        ..Default::default()
    };

    let dag = registry.resolve_for_retry("provision", &execution).unwrap();
    assert_eq!(dag.version, Version::new(1, 5));
}
```

---

### 1.4 Resume - Major Version Not Found

**Setup:**
```
Registry:
  provision v2.0  (v1.x deleted!)

Execution:
  dag_version = "1.3"
  status = "running"
```

**Action:** `scheduler.resume()`

**Expected:**
- Error: `MajorVersionNotFound { name: "provision", major: 1 }`

**Test:**
```rust
#[tokio::test]
async fn test_resume_fails_if_major_version_deleted() {
    let registry = DagRegistry::new();
    registry.register(mock_dag("provision", "2.0"));
    // v1.x not registered

    let execution = DagExecution {
        dag_name: "provision".to_string(),
        dag_version: "1.3".to_string(),
        status: DagStatus::Running,
        ..Default::default()
    };

    let result = registry.resolve_for_resume("provision", &execution);
    assert!(matches!(
        result,
        Err(SchedulerError::MajorVersionNotFound { name, major })
        if name == "provision" && major == 1
    ));
}
```

---

### 1.5 Version Parsing - Invalid Format

**Setup:**
```
Execution:
  dag_version = "invalid"
```

**Action:** `scheduler.resume()`

**Expected:**
- Error: `InvalidVersion("invalid")`

**Test cases:**
| Input | Expected |
|-------|----------|
| `"1.0"` | Ok(Version { major: 1, minor: 0 }) |
| `"2.15"` | Ok(Version { major: 2, minor: 15 }) |
| `"1"` | Error: InvalidVersion |
| `"1.0.0"` | Error: InvalidVersion (semver not supported) |
| `"v1.0"` | Error: InvalidVersion |
| `""` | Error: InvalidVersion |
| `"1.a"` | Error: InvalidVersion |

---

### 1.6 DAG Not Found

**Setup:**
```
Registry:
  deprovision v1.0
```

**Action:** `scheduler.run("provision", None)`

**Expected:**
- Error: `DagNotFound("provision")`

---

## 2. Compatibility Validation

### 2.1 All Completed Tasks Exist - Valid

**Setup:**
```
Execution v1.3:
  completed: [create_db, run_migrations]
  pending: [finalize]

DAG v1.5:
  tasks: [create_db, run_migrations, finalize]
```

**Action:** `validate_compatibility(execution, dag_v1_5)`

**Expected:**
- Validation passes
- Resume proceeds

---

### 2.2 Completed Task Removed - Invalid

**Setup:**
```
Execution v1.3:
  completed: [create_db, legacy_auth, run_migrations]
  pending: [finalize]

DAG v1.5:
  tasks: [create_db, run_migrations, finalize]  # legacy_auth removed
```

**Action:** `validate_compatibility(execution, dag_v1_5)`

**Expected:**
- Error: `IncompatibleVersion { original: "1.3", current: "1.5", missing_tasks: ["legacy_auth"] }`

**Test:**
```rust
#[tokio::test]
async fn test_validation_fails_on_removed_task() {
    let execution = mock_execution_with_completed(&["create_db", "legacy_auth"]);
    let dag = mock_dag_with_tasks(&["create_db", "run_migrations", "finalize"]);

    let result = scheduler.validate_compatibility(&execution, &dag);

    assert!(matches!(
        result,
        Err(SchedulerError::IncompatibleVersion { missing_tasks, .. })
        if missing_tasks == vec!["legacy_auth"]
    ));
}
```

---

### 2.3 Completed Task Renamed - Invalid

**Setup:**
```
Execution v1.3:
  completed: [create_db]

DAG v1.5:
  tasks: [create_database, ...]  # renamed
```

**Expected:**
- Error: `IncompatibleVersion { missing_tasks: ["create_db"] }`

---

### 2.4 New Task Added - Valid (But Flagged)

**Setup:**
```
Execution v1.3:
  completed: [create_db]
  pending: [run_migrations, finalize]

DAG v1.5:
  tasks: [create_db, run_migrations, setup_monitoring, finalize]  # new task
```

**Action:** `validate_compatibility(execution, dag_v1_5)`

**Expected:**
- Validation passes (all completed tasks exist)
- Warning logged: "New task setup_monitoring will be executed"
- `setup_monitoring` becomes ready when its dependencies are met

**Test:**
```rust
#[tokio::test]
async fn test_validation_allows_new_tasks() {
    let execution = mock_execution_with_completed(&["create_db"]);
    let dag = mock_dag_with_tasks(&["create_db", "run_migrations", "setup_monitoring", "finalize"]);

    let result = scheduler.validate_compatibility(&execution, &dag);
    assert!(result.is_ok());

    // New task should be in ready queue after dependencies complete
    let ready = scheduler.find_ready_tasks(&dag, &execution.task_states);
    assert!(ready.iter().any(|t| t.name == "run_migrations"));
}
```

---

### 2.5 Multiple Tasks Removed - Invalid

**Setup:**
```
Execution v1.3:
  completed: [task_a, task_b, task_c]

DAG v1.5:
  tasks: [task_a, task_d]  # task_b, task_c removed
```

**Expected:**
- Error: `IncompatibleVersion { missing_tasks: ["task_b", "task_c"] }`

---

### 2.6 Only Pending Tasks Changed - Valid

**Setup:**
```
Execution v1.3:
  completed: [create_db]
  pending: [old_migration_task]

DAG v1.5:
  tasks: [create_db, new_migration_task]  # pending task replaced
```

**Expected:**
- Validation passes (only checks completed tasks)
- `new_migration_task` will run instead of `old_migration_task`

**Question:** Is this the right behavior?

**Analysis:**
- Pending tasks haven't run, so replacing them is fine
- But TaskId might not match if derived from name
- Need to track by name, not ID for this to work

---

### 2.7 Task Dependencies Changed - Valid (Structure Check Only)

**Setup:**
```
Execution v1.3:
  completed: [create_db]
  pending: [finalize]  # originally depended on [create_db]

DAG v1.5:
  finalize depends on [create_db, run_migrations]  # added dependency
```

**Expected:**
- Validation passes (task names exist)
- `finalize` won't be ready until `run_migrations` completes
- `run_migrations` becomes ready (its deps satisfied)

---

## 3. Resume & Recovery

### 3.1 Resume After Clean Crash - Happy Path

**Setup:**
```
Execution:
  dag_name: "provision"
  dag_version: "1.3"
  status: Running
  tasks:
    create_db: Completed
    run_migrations: Running (was in progress when crash happened)
    finalize: Pending

Registry:
  provision v1.5
```

**Action:** `scheduler.resume()`

**Expected:**
1. Find incomplete execution
2. Resolve v1.5 (latest minor in major 1)
3. Validate compatibility ✓
4. Mark `run_migrations` as Pending (was interrupted)
5. `run_migrations` becomes ready
6. Execute `run_migrations`, then `finalize`

**Test:**
```rust
#[tokio::test]
async fn test_resume_restarts_interrupted_task() {
    // Setup: task was Running when crash occurred
    let execution = mock_execution(vec![
        ("create_db", TaskStatus::Completed),
        ("run_migrations", TaskStatus::Running),  // Interrupted
        ("finalize", TaskStatus::Pending),
    ]);
    backend.save_execution(&execution).await;

    let result = scheduler.resume().await.unwrap();

    // run_migrations should have been re-run
    let final_execution = backend.get_execution(execution.id).await;
    assert_eq!(final_execution.status, DagStatus::Completed);

    // Verify run_migrations ran (check attempt count)
    let task = backend.get_task_state(execution.id, "run_migrations").await;
    assert!(task.attempt >= 1);
}
```

---

### 3.2 Resume With No Incomplete Executions

**Setup:**
```
All executions have status: Completed or Failed
```

**Action:** `scheduler.resume()`

**Expected:**
- Returns `Ok(None)`
- No action taken

---

### 3.3 Resume Multiple Incomplete Executions

**Setup:**
```
Executions:
  exec_1: provision, Running, created 2h ago
  exec_2: provision, Running, created 1h ago
  exec_3: deprovision, Running, created 30m ago
```

**Action:** `scheduler.resume()`

**Expected:**
- Resumes oldest first (exec_1)
- Or: Configurable strategy (oldest, newest, by DAG priority)

**Question:** What's the right policy?

**Options:**
1. Resume oldest first (FIFO)
2. Resume all in parallel
3. Require explicit selection

---

### 3.4 Resume After All Tasks Completed But DAG Not Marked Complete

**Setup:**
```
Execution:
  status: Running  (crash before DagCompleted event)
  tasks:
    create_db: Completed
    run_migrations: Completed
    finalize: Completed
```

**Action:** `scheduler.resume()`

**Expected:**
1. Find ready tasks → empty (all completed)
2. Check completion → all tasks completed
3. Emit `DagCompleted` event
4. Mark execution as Completed

---

### 3.5 Resume With Failed Task (Exhausted Retries)

**Setup:**
```
Execution:
  status: Running
  tasks:
    create_db: Completed
    run_migrations: Failed (attempt 3/3)
    finalize: Pending
```

**Action:** `scheduler.resume()`

**Expected:**
1. Find ready tasks → none (finalize blocked by failed run_migrations)
2. Check: some failed, not all completed
3. Trigger DAG failure handling (rollback if configured)
4. Mark execution as Failed

---

### 3.6 Resume Preserves Task Results

**Setup:**
```
Execution:
  tasks:
    create_db: Completed, result: {"db_url": "postgres://...", "db_id": "123"}
```

**Action:** Resume and complete DAG

**Expected:**
- Dependent tasks can access `create_db` result
- Result not re-fetched, uses stored value

**Test:**
```rust
#[tokio::test]
async fn test_resume_uses_stored_results() {
    let execution = mock_execution(vec![
        ("create_db", TaskStatus::Completed),
        ("run_migrations", TaskStatus::Pending),
    ]);

    // Store result for create_db
    backend.update_task_result(
        execution.id,
        "create_db",
        json!({"db_url": "postgres://test"})
    ).await;

    // Resume
    scheduler.resume().await.unwrap();

    // Verify run_migrations received the stored result
    let run_migrations_input = captured_task_input("run_migrations");
    assert_eq!(run_migrations_input["db_url"], "postgres://test");
}
```

---

### 3.7 Resume Resets Always-Rerun Tasks

**Setup:**
```rust
#[task(dag = ProvisionDag, idempotent = true, always_rerun = true)]
async fn fetch_config(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
    // This task fetches fresh config and should always re-run on resume
    Ok(json!({"api_key": "fresh-key-123"}))
}

Execution:
  tasks:
    fetch_config: Completed, result: {"api_key": "old-key-456"}
    create_db: Completed
    run_migrations: Running (interrupted)
```

**Action:** `scheduler.resume(&execution_id)`

**Expected:**
- `fetch_config` reset to Pending (has `always_rerun = true`)
- `run_migrations` reset to Pending (was Running/interrupted)
- `create_db` stays Completed (no always_rerun, not interrupted)
- `fetch_config` re-executes with fresh data
- `run_migrations` re-executes

**Test:**
```rust
#[tokio::test]
async fn test_resume_resets_always_rerun_tasks() {
    let execution = mock_execution(vec![
        ("fetch_config", TaskStatus::Completed),  // always_rerun = true
        ("create_db", TaskStatus::Completed),
        ("run_migrations", TaskStatus::Running),  // interrupted
    ]);

    // Mark fetch_config as always_rerun
    set_task_always_rerun(&execution, "fetch_config", true);
    backend.save_execution(&execution).await;

    scheduler.resume(&execution.id).await.unwrap();

    // fetch_config should have been reset and re-run
    let fetch_config = backend.get_task_state(execution.id, "fetch_config").await;
    assert_eq!(fetch_config.status, TaskStatus::Completed);
    assert_eq!(fetch_config.result.unwrap()["api_key"], "fresh-key-123");

    // create_db should NOT have been reset
    let create_db = backend.get_task_state(execution.id, "create_db").await;
    assert_eq!(create_db.attempt, 1);  // Only ran once
}
```

---

### 3.8 Always-Rerun Task With Dependencies

**Setup:**
```
DAG:
  fetch_config (always_rerun = true) -> create_db -> run_migrations

Execution:
  tasks:
    fetch_config: Completed
    create_db: Completed
    run_migrations: Pending
```

**Action:** `scheduler.resume(&execution_id)`

**Expected:**
- `fetch_config` reset to Pending
- `create_db` stays Completed (depends on fetch_config, but already completed)
- `run_migrations` stays Pending
- Only `fetch_config` re-runs, then `run_migrations` runs

**Note:** Resetting `fetch_config` does NOT cascade to reset `create_db` since
`create_db` already completed. The fresh config data is available for any
future tasks but doesn't invalidate completed work.

---

## 4. Rollback

### 4.1 Rollback Uses Current Version Tasks

**Setup:**
```
Execution v1.3:
  completed: [create_db]
  failed: [run_migrations]

DAG v1.5:
  create_db (forward)
  delete_db (rollback_for: create_db)  # improved cleanup in v1.5
```

**Action:** DAG-level retry triggers rollback

**Expected:**
- v1.5's `delete_db` is executed (not v1.3's)
- Rollback uses latest minor version code

---

### 4.2 Rollback Task Also Changed

**Setup:**
```
Execution v1.3:
  completed: [create_db]
  failed: [run_migrations]

DAG v1.5:
  delete_db renamed to cleanup_db  # rollback task renamed
```

**Expected:**
- Find rollback for `create_db` → `cleanup_db` (by `rollback_for` attribute, not name)
- Execute `cleanup_db`

**Test:**
```rust
#[tokio::test]
async fn test_rollback_found_by_attribute_not_name() {
    let dag = mock_dag_with_rollback(vec![
        ("create_db", None),
        ("cleanup_db", Some("create_db")),  // rollback_for = create_db
    ]);

    let rollback = dag.find_rollback_for("create_db");
    assert_eq!(rollback.unwrap().name, "cleanup_db");
}
```

---

### 4.3 Rollback Order - Reverse Completion Order

**Setup:**
```
Execution:
  completed (in order): [create_db, create_bucket, run_migrations]
  failed: [finalize]

Rollback tasks:
  delete_db (rollback_for: create_db)
  delete_bucket (rollback_for: create_bucket)
  # no rollback for run_migrations (idempotent)
```

**Expected rollback order:**
1. delete_bucket (last completed that has rollback)
2. delete_db

**Test:**
```rust
#[tokio::test]
async fn test_rollback_executes_in_reverse_order() {
    let execution_order = Arc::new(Mutex::new(Vec::new()));

    let dag = mock_dag_with_tracking_rollbacks(execution_order.clone());
    scheduler.run_rollback(&execution, &dag).await;

    let order = execution_order.lock().unwrap();
    assert_eq!(*order, vec!["delete_bucket", "delete_db"]);
}
```

---

### 4.4 Rollback Task Fails

**Setup:**
```
Execution:
  completed: [create_db]
  failed: [run_migrations]

delete_db fails with error
```

**Expected:**
- Rollback failure logged
- DAG marked as Failed (not RolledBack)
- Error includes rollback failure details

---

### 4.5 Partial Rollback - Some Tasks Have No Rollback

**Setup:**
```
Execution:
  completed: [create_db, send_notification, run_migrations]
  failed: [finalize]

Rollback tasks:
  delete_db (rollback_for: create_db)
  # send_notification has no rollback (can't unsend)
  # run_migrations has no rollback (idempotent)
```

**Expected:**
- Only `delete_db` executed
- Warning logged for tasks without rollback

---

## 5. Concurrent Execution

### 5.1 Two Executions Same DAG Different Versions

**Setup:**
```
Execution A: provision v1.3, tenant-1, Running
Execution B: provision v2.0, tenant-2, Running
```

**Expected:**
- Each uses its own version's code
- No interference
- Both can complete independently

---

### 5.2 Two Executions Same DAG Same Version

**Setup:**
```
Execution A: provision v1.5, tenant-1, Running
Execution B: provision v1.5, tenant-2, Running
```

**Expected:**
- Both run independently
- Task states isolated by execution_id
- Both can complete

---

### 5.3 Version Deployed While Execution Running

**Setup:**
```
Execution A: provision v1.3, Running, tasks 2/5 completed
Developer deploys v1.5
```

**Expected:**
- Execution A continues with v1.3 code (already loaded)
- If A crashes and resumes → uses v1.5
- New executions use v1.5

**Question:** Should running executions hot-reload?

**Answer:** No - version is fixed at execution start for consistency.

---

### 5.4 Concurrent Resume Attempts

**Setup:**
```
Two CLI instances try to resume the same incomplete execution simultaneously
```

**Expected:**
- Only one succeeds (distributed lock)
- Other gets `LockFailed` or waits

**Test:**
```rust
#[tokio::test]
async fn test_concurrent_resume_uses_lock() {
    let execution = mock_incomplete_execution();
    backend.save_execution(&execution).await;

    let scheduler1 = Scheduler::new(backend.clone());
    let scheduler2 = Scheduler::new(backend.clone());

    let (r1, r2) = tokio::join!(
        scheduler1.resume(),
        scheduler2.resume(),
    );

    // One succeeds, one fails or waits
    let successes = [r1.is_ok(), r2.is_ok()].iter().filter(|&&x| x).count();
    assert_eq!(successes, 1);
}
```

---

## 6. Schema Validation

### 6.1 Schema Compatible - All Required Fields Present

**Setup:**
```
Completed task result: {"db_url": "...", "db_name": "test", "extra": "data"}
Dependent task input_schema: { required: ["db_url", "db_name"] }
```

**Expected:**
- Validation passes
- Resume proceeds

---

### 6.2 Schema Incompatible - Missing Required Field

**Setup:**
```
Completed task result (v1.3): {"db_url": "..."}
Dependent task input_schema (v1.5): { required: ["db_url", "db_name"] }
```

**Expected:**
- Error: `IncompatibleResultSchema { task: "create_db", dependent: "run_migrations", error: "Missing required field: db_name" }`

**Test:**
```rust
#[tokio::test]
async fn test_schema_validation_catches_missing_field() {
    let execution = mock_execution_with_result(
        "create_db",
        json!({"db_url": "postgres://test"})  // Missing db_name
    );

    let dag = mock_dag_with_schema(
        "run_migrations",
        InputSchema { required: vec!["db_url".into(), "db_name".into()] }
    );

    let result = scheduler.validate_compatibility(&execution, &dag);

    assert!(matches!(
        result,
        Err(SchedulerError::IncompatibleResultSchema { task, dependent, .. })
        if task == "create_db" && dependent == "run_migrations"
    ));
}
```

---

### 6.3 Schema Compatible - Optional Fields

**Setup:**
```
Completed task result: {"db_url": "..."}  # No optional fields
Dependent task input_schema: { required: ["db_url"], optional: ["pool_size"] }
```

**Expected:**
- Validation passes
- Dependent task handles missing optional field

---

### 6.4 DAG-Level Rerun On Schema Mismatch

**Setup:**
```rust
#[dag(name = "provision", version = "1.5", rerun_on_schema_mismatch = true)]
struct ProvisionDag { ... }

// Completed task result from v1.3: {"db_url": "..."}
// Current v1.5 output_schema: { required: ["db_url", "db_name"] }
```

**Action:** `scheduler.resume_with_dag(&execution_id, &dag)`

**Expected:**
- Schema mismatch detected for `create_db`
- `create_db` reset to Pending (will re-run)
- Task re-executes with v1.5 code
- New result has all required fields

**Test:**
```rust
#[tokio::test]
async fn test_dag_rerun_on_schema_mismatch() {
    // Create DAG with rerun_on_schema_mismatch = true
    let dag = Dag::new("provision")
        .with_version("1.5")
        .with_rerun_on_schema_mismatch(true);

    // Add task with output schema requiring db_name
    let task = Task::new("create_db", ...)
        .with_output_schema(Some(OutputSchema::new().required("db_url").required("db_name")));
    dag.add_task(task);

    // Mock execution with old result missing db_name
    let execution = mock_execution_with_result(
        "create_db",
        json!({"db_url": "postgres://test"})  // Missing db_name
    );
    backend.save_execution(&execution).await;

    // Resume with DAG - should reset mismatched task
    scheduler.resume_with_dag(&execution.id, &dag).await.unwrap();

    // Task should have been re-run and now have db_name
    let task = backend.get_task_state(execution.id, "create_db").await;
    assert_eq!(task.status, TaskStatus::Completed);
    assert!(task.result.as_ref().unwrap().get("db_name").is_some());
}
```

---

### 6.5 Schema Validation - No Schema Defined

**Setup:**
```
Task has no input_schema defined
```

**Expected:**
- Validation skipped for this task
- No error

---

### 6.6 Schema Validation - Null Result

**Setup:**
```
Completed task result: null
Dependent task input_schema: { required: ["db_url"] }
```

**Expected:**
- Error: `SchemaError::NotAnObject`

---

## 7. Active Execution Protection

### 7.1 Can Remove - No Active Executions

**Setup:**
```
provision v1.x executions: all Completed or Failed
```

**Action:** `registry.can_remove_version("provision", 1)`

**Expected:**
- Returns `true`

---

### 7.2 Cannot Remove - Active Executions Exist

**Setup:**
```
provision v1.3: Running (incomplete)
provision v1.5: Completed
```

**Action:** `registry.can_remove_version("provision", 1)`

**Expected:**
- Returns `false`
- Warning logged with execution details

---

### 7.3 Can Remove - Different Major Active

**Setup:**
```
provision v1.3: Completed
provision v2.0: Running
```

**Action:** `registry.can_remove_version("provision", 1)`

**Expected:**
- Returns `true` (v2 is running, not v1)

---

### 7.4 List Active - Multiple DAGs

**Setup:**
```
provision v1.3: Running, tenant-1
provision v2.0: Running, tenant-2
deprovision v1.0: Running, tenant-3
```

**Action:** `registry.list_active()`

**Expected:**
```json
[
  { "dag_name": "provision", "dag_version": "1.3", "progress": "3/5" },
  { "dag_name": "provision", "dag_version": "2.0", "progress": "1/4" },
  { "dag_name": "deprovision", "dag_version": "1.0", "progress": "2/3" }
]
```

---

### 7.5 Force Fail - Stuck Execution

**Setup:**
```
Execution: Running for 24+ hours, no progress
```

**Action:** `scheduler.force_fail(execution_id)`

**Expected:**
- Status set to Failed
- `completed_at` set
- DagFailed event emitted
- Can now remove version if no other active executions

---

## 8. Edge Cases

### 8.1 Empty DAG (No Tasks)

**Setup:**
```rust
#[dag(name = "empty", version = "1.0")]
struct EmptyDag {}
// No tasks defined
```

**Action:** `scheduler.run(empty_dag)`

**Expected:**
- DagStarted emitted
- Immediately DagCompleted (no tasks to run)
- `tasks_completed = 0, task_count = 0`

---

### 8.2 Single Task DAG

**Setup:**
```
DAG with one task, no dependencies
```

**Expected:**
- Task runs immediately
- DAG completes

---

### 8.3 Circular Dependency Detection

**Setup:**
```
task_a depends on task_b
task_b depends on task_a
```

**Expected:**
- Error at DAG construction time (compile-time if possible)
- Or: Runtime error `DagBlocked` (no ready tasks, no completed tasks)

---

### 8.4 Self-Dependency

**Setup:**
```
task_a depends on task_a
```

**Expected:**
- Error at DAG construction time

---

### 8.5 Orphan Task (No Path to Completion)

**Setup:**
```
task_a: no deps
task_b: depends on task_c
task_c: not defined
```

**Expected:**
- Error at DAG construction time: "Unknown dependency: task_c"

---

### 8.6 Task Panics

**Setup:**
```rust
#[task]
async fn panicking_task() -> TaskResult {
    panic!("oops");
}
```

**Expected:**
- Panic caught
- Task marked as Failed
- Error message includes panic info
- DAG continues (other tasks may run)

---

### 8.7 Task Timeout

**Setup:**
```
Task runs for 10 minutes (timeout is 5 minutes)
```

**Expected:**
- Task cancelled after timeout
- Marked as Failed with timeout error
- May retry if attempts remaining

---

### 8.8 Storage Backend Failure During Execution

**Setup:**
```
Database connection drops mid-execution
```

**Expected:**
- Task result not persisted
- Error propagated
- DAG fails gracefully
- On resume: interrupted task re-runs

---

### 8.9 Event Handler Failure

**Setup:**
```
Event handler throws error or times out on ack
```

**Expected:**
- Scheduler receives `HandlerFailed` or `AckTimeout`
- DAG execution pauses or fails (configurable)
- Retry with backoff

---

### 8.10 Very Long Task Names

**Setup:**
```
task_name = "a".repeat(1000)  // 1000 character name
```

**Expected:**
- Either: Rejected at registration (max length)
- Or: Works but may truncate in logs/UI

---

### 8.11 Unicode Task Names

**Setup:**
```
task_name = "创建数据库"  // Chinese characters
```

**Expected:**
- Works correctly
- TaskId hash is stable for unicode

---

### 8.12 Concurrent Task Completion Race

**Setup:**
```
task_a and task_b running in parallel
Both complete at exact same moment
```

**Expected:**
- Both completions recorded atomically
- No lost updates
- DAG progress = 2

---

## Test Infrastructure

### Mock Helpers

```rust
/// Create a mock DAG with specified tasks
fn mock_dag_with_tasks(tasks: &[&str]) -> Dag {
    let mut dag = Dag::new("test", "1.0");
    for name in tasks {
        dag.add_task(Task::new(*name, || async { Ok(json!({})) }));
    }
    dag
}

/// Create a mock execution with task states
fn mock_execution(tasks: Vec<(&str, TaskStatus)>) -> DagExecution { ... }

/// Create in-memory backend for testing
fn test_backend() -> InMemoryBackend { ... }
```

### Test Categories for CI

```yaml
# Run fast unit tests
cargo test --lib

# Run integration tests (requires database)
cargo test --test scheduler_integration --features postgres

# Run version compatibility tests
cargo test --test version_scenarios --features postgres
```

---

## Issues Found During Implementation

During DES005-S03 integration testing, the following issues were discovered and resolved:

### Bug: Payload Storage Lost Trigger Output

**Symptom:** `tick()` failed with "missing field `test_id`" when trying to rebuild DAG from stored execution.

**Root Cause:** `initialize_execution_with_id` in `orchestration.rs` stored `payload: json!({})` (empty) instead of preserving the trigger output. When `tick()` called `get_global_registry().build_dag(&execution.dag_name, &execution.payload)`, the DAG couldn't be built because the payload was empty.

**Fix:** Added `payload` parameter to `initialize_execution_with_id` and `schedule_with_id`, passing `trigger_output` through the chain in `handle_trigger_event`.

**Files Modified:**
- `libs/orchestrator/src/scheduler/orchestration.rs`
- `libs/orchestrator/src/scheduler/mod.rs`

---

### Bug: mark_task_failed Didn't Persist Attempt Count

**Symptom:** DAG status stayed `Running` instead of transitioning to `Failed` when a task failed with no retries remaining.

**Root Cause:** The `TaskFailed` event contains the actual `attempt` count from the executor, but `mark_task_failed` ignored it. The persisted `attempt` stayed at its initial value, so `can_retry()` (which checks `attempt < max_attempts`) returned `true`, and `check_execution_status` thought the task could still retry.

**Fix:** Added `attempt` parameter to `mark_task_failed` and `handle_task_failed`, propagating the actual attempt count from the `TaskFailed` event to the persisted `TaskState`.

**Files Modified:**
- `libs/orchestrator/src/scheduler/orchestration.rs` - `mark_task_failed(task_state, error, attempt)`
- `libs/orchestrator/src/scheduler/mod.rs` - `handle_task_failed` now extracts and passes `attempt` from event

---

### Gap: Missing Cancellation Support

**Description:** No `DagStatus::Cancelled`, `TaskStatus::Cancelled`, or `scheduler.cancel()` method exists. The status enum only has `Pending | Running | Completed | Failed`.

**Impact:** Cannot cleanly cancel a running DAG execution.

**Tracking:** Created Trello card DES005-S04 for implementation.

---

## Summary

| Category | Test Count | Priority |
|----------|-----------|----------|
| Version Resolution | 6 | High |
| Compatibility Validation | 7 | High |
| Resume & Recovery | 8 | High |
| Rollback | 5 | Medium |
| Concurrent Execution | 4 | Medium |
| Schema Validation | 6 | Medium |
| Active Execution Protection | 5 | Medium |
| Edge Cases | 12 | Low |
| **Total** | **53** | |
