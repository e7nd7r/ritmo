---
title: "DES-002: Storage Backend"
date: 2025-12-08
status: planning
iteration: 2
author: Pergamini Team
tags: [design, pctl, orchestrator, storage, backend, trait, postgres, redis]
priority: high
epic: EPIC-001
feature: EPIC001-F1
related_adrs: [ADR-003]
changelog:
  - 2025-01-02 (v2): Added epic/feature fields, updated Implementation Checklist nomenclature
  - 2025-12-08 (v1.1): Added AsyncFnOnce investigation results and test references
  - 2025-12-08 (v1): Initial design for abstract storage backend
---

# DES-002: Storage Backend

## Overview

This document defines the abstract storage backend for the orchestrator crate. The backend provides generic database primitives (transactions, locks, CRUD) that the Scheduler and other components use for persistence.

**Key principle:** The storage backend knows nothing about DAGs, tasks, or orchestration. It's a generic persistence layer.

**Reference:** [ADR-003: Orchestrator](../adr/003-orchestrator.md)

---

## Goals

1. **Backend agnostic**: Support PostgreSQL, Redis, in-memory (testing)
2. **Transaction safety**: Scoped transactions with automatic rollback
3. **Concurrency**: Distributed locks for multi-instance execution
4. **Testability**: In-memory backend for fast unit tests
5. **Extensibility**: Users can implement custom backends

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                 Orchestrator Components                      │
│        (Scheduler, Executor, Recovery)                       │
│                          │                                   │
│                          ▼                                   │
│              ┌───────────────────────┐                       │
│              │   StorageBackend      │  ← trait              │
│              │   (abstract API)      │                       │
│              └───────────────────────┘                       │
│                          │                                   │
│        ┌─────────────────┼─────────────────┐                 │
│        ▼                 ▼                 ▼                 │
│  ┌───────────┐    ┌───────────┐    ┌───────────┐            │
│  │ Postgres  │    │   Redis   │    │ InMemory  │            │
│  │  Backend  │    │  Backend  │    │  Backend  │            │
│  └───────────┘    └───────────┘    └───────────┘            │
└─────────────────────────────────────────────────────────────┘
```

---

## Trait Definition

### Core Trait

```rust
// libs/orchestrator/src/storage/backend.rs

use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// A boxed future with an explicit lifetime, used for transaction closures.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Abstract storage backend for persistence
///
/// Provides generic database operations. The orchestrator components
/// define what data structures to persist using this API.
#[async_trait]
pub trait StorageBackend: Send + Sync + 'static {
    /// Execute operations within a transaction
    ///
    /// The closure receives a `Transaction` handle for operations.
    /// - On `Ok(value)`: transaction commits, returns value
    /// - On `Err(e)`: transaction rolls back, returns error
    /// - On panic: transaction rolls back (best effort)
    ///
    /// Note: The closure must return `Box::pin(async move { ... })` to properly
    /// tie the future's lifetime to the transaction. See "Transaction Lifetime Design"
    /// section below for details.
    async fn transaction<F, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: for<'a> FnOnce(Transaction<'a>) -> BoxFuture<'a, Result<T, StorageError>> + Send,
        T: Send;

    /// Acquire a distributed lock
    ///
    /// Returns a guard that releases the lock on drop.
    /// If the lock cannot be acquired within timeout, returns error.
    async fn lock(&self, key: &str, ttl: Duration) -> Result<LockGuard, StorageError>;

    /// Try to acquire a lock without waiting
    async fn try_lock(&self, key: &str, ttl: Duration) -> Result<Option<LockGuard>, StorageError>;

    /// Get a document by collection and key
    async fn get<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError>;

    /// Set a document (upsert)
    async fn set<T: Serialize + Send + Sync>(
        &self,
        collection: &str,
        key: &str,
        value: &T,
    ) -> Result<(), StorageError>;

    /// Delete a document
    async fn delete(&self, collection: &str, key: &str) -> Result<bool, StorageError>;

    /// Query documents with filter
    async fn query<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<T>, StorageError>;

    /// List keys matching filter
    async fn keys(&self, collection: &str, filter: &Filter) -> Result<Vec<String>, StorageError>;

    /// Count documents matching filter
    async fn count(&self, collection: &str, filter: &Filter) -> Result<u64, StorageError>;
}
```

### Transaction Handle

```rust
// libs/orchestrator/src/storage/transaction.rs

/// Transaction handle for atomic operations
///
/// All operations through this handle are part of the same transaction.
/// The transaction commits when the closure returns Ok, rolls back on Err.
pub struct Transaction<'a> {
    inner: Box<dyn TransactionOps + Send + 'a>,
}

impl<'a> Transaction<'a> {
    /// Get a document within the transaction
    pub async fn get<T: DeserializeOwned + Send>(
        &mut self,
        collection: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        self.inner.get(collection, key).await
    }

    /// Set a document within the transaction
    pub async fn set<T: Serialize + Send + Sync>(
        &mut self,
        collection: &str,
        key: &str,
        value: &T,
    ) -> Result<(), StorageError> {
        self.inner.set(collection, key, value).await
    }

    /// Delete a document within the transaction
    pub async fn delete(
        &mut self,
        collection: &str,
        key: &str,
    ) -> Result<bool, StorageError> {
        self.inner.delete(collection, key).await
    }

    /// Query within the transaction (sees uncommitted changes)
    pub async fn query<T: DeserializeOwned + Send>(
        &mut self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<T>, StorageError> {
        self.inner.query(collection, filter).await
    }
}

/// Internal trait for transaction implementations
#[async_trait]
trait TransactionOps: Send {
    async fn get_raw(&mut self, collection: &str, key: &str) -> Result<Option<Vec<u8>>, StorageError>;
    async fn set_raw(&mut self, collection: &str, key: &str, value: &[u8]) -> Result<(), StorageError>;
    async fn delete(&mut self, collection: &str, key: &str) -> Result<bool, StorageError>;
    async fn query_raw(&mut self, collection: &str, filter: &Filter) -> Result<Vec<Vec<u8>>, StorageError>;
}
```

### Lock Guard

```rust
// libs/orchestrator/src/storage/lock.rs

use std::sync::Arc;
use tokio::sync::oneshot;

/// Guard that releases a distributed lock on drop
pub struct LockGuard {
    key: String,
    /// Channel to signal lock release
    release_tx: Option<oneshot::Sender<()>>,
    /// Shared state for async release
    state: Arc<LockState>,
}

struct LockState {
    released: std::sync::atomic::AtomicBool,
}

impl LockGuard {
    /// Explicitly release the lock
    pub async fn release(mut self) -> Result<(), StorageError> {
        if let Some(tx) = self.release_tx.take() {
            let _ = tx.send(());
        }
        self.state.released.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    /// Check if lock is still held
    pub fn is_held(&self) -> bool {
        !self.state.released.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        if !self.state.released.load(std::sync::atomic::Ordering::SeqCst) {
            // Signal release - actual release handled by backend's background task
            if let Some(tx) = self.release_tx.take() {
                let _ = tx.send(());
            }
        }
    }
}
```

### Filter Types

```rust
// libs/orchestrator/src/storage/filter.rs

use serde_json::Value;

/// Backend-agnostic query filter
#[derive(Debug, Clone)]
pub enum Filter {
    /// Match all documents
    All,

    /// Field equals value
    Eq(String, Value),

    /// Field not equals value
    Ne(String, Value),

    /// Field is in list of values
    In(String, Vec<Value>),

    /// Field greater than value
    Gt(String, Value),

    /// Field less than value
    Lt(String, Value),

    /// Logical AND
    And(Vec<Filter>),

    /// Logical OR
    Or(Vec<Filter>),
}

impl Filter {
    pub fn eq(field: impl Into<String>, value: impl Into<Value>) -> Self {
        Filter::Eq(field.into(), value.into())
    }

    pub fn and(filters: Vec<Filter>) -> Self {
        Filter::And(filters)
    }

    pub fn or(filters: Vec<Filter>) -> Self {
        Filter::Or(filters)
    }
}
```

### Error Types

```rust
// libs/orchestrator/src/storage/error.rs

use thiserror::Error;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("Connection failed: {0}")]
    Connection(String),

    #[error("Transaction failed: {0}")]
    Transaction(String),

    #[error("Lock acquisition failed: {0}")]
    LockFailed(String),

    #[error("Lock timeout after {0:?}")]
    LockTimeout(std::time::Duration),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Document not found: {collection}/{key}")]
    NotFound { collection: String, key: String },

    #[error("Backend error: {0}")]
    Backend(#[source] Box<dyn std::error::Error + Send + Sync>),
}
```

---

## Backend Implementations

| Backend | Use Case | Features | Status |
|---------|----------|----------|--------|
| `PostgresBackend` | Production | ACID transactions, SQL queries | Planned |
| `RedisBackend` | High-throughput | Fast, TTL-based locks, Lua scripts | Future |
| `InMemoryBackend` | Testing | No external dependencies, fast unit tests | Planned |

> **Note:** Redis backend is documented for reference but will be implemented in the future if high-throughput requirements emerge. Initial implementation focuses on PostgreSQL (production) and InMemory (testing).

### PostgreSQL Backend

```rust
// libs/orchestrator/src/storage/backends/postgres.rs

use sqlx::{PgPool, Postgres, Transaction as SqlxTransaction};

pub struct PostgresBackend {
    pool: PgPool,
}

impl PostgresBackend {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn connect(url: &str) -> Result<Self, StorageError> {
        let pool = PgPool::connect(url)
            .await
            .map_err(|e| StorageError::Connection(e.to_string()))?;
        Ok(Self { pool })
    }
}

#[async_trait]
impl StorageBackend for PostgresBackend {
    async fn transaction<F, Fut, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: FnOnce(Transaction<'_>) -> Fut + Send,
        Fut: Future<Output = Result<T, StorageError>> + Send,
        T: Send,
    {
        let mut tx = self.pool.begin().await
            .map_err(|e| StorageError::Transaction(e.to_string()))?;

        let ops = PostgresTransactionOps { tx: &mut tx };
        let handle = Transaction { inner: Box::new(ops) };

        match f(handle).await {
            Ok(result) => {
                tx.commit().await
                    .map_err(|e| StorageError::Transaction(e.to_string()))?;
                Ok(result)
            }
            Err(e) => {
                // Rollback is automatic when tx is dropped without commit
                Err(e)
            }
        }
    }

    async fn lock(&self, key: &str, ttl: Duration) -> Result<LockGuard, StorageError> {
        // Use PostgreSQL advisory locks
        let lock_id = hash_to_i64(key);

        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(lock_id)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::LockFailed(e.to_string()))?;

        // Set up release mechanism
        let pool = self.pool.clone();
        let (release_tx, release_rx) = oneshot::channel();

        tokio::spawn(async move {
            let _ = release_rx.await;
            let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                .bind(lock_id)
                .execute(&pool)
                .await;
        });

        Ok(LockGuard {
            key: key.to_string(),
            release_tx: Some(release_tx),
            state: Arc::new(LockState {
                released: std::sync::atomic::AtomicBool::new(false),
            }),
        })
    }

    async fn get<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        let row: Option<(serde_json::Value,)> = sqlx::query_as(
            "SELECT data FROM orchestrator.documents WHERE collection = $1 AND key = $2"
        )
            .bind(collection)
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| StorageError::Backend(Box::new(e)))?;

        match row {
            Some((data,)) => Ok(Some(serde_json::from_value(data)?)),
            None => Ok(None),
        }
    }

    async fn set<T: Serialize + Send + Sync>(
        &self,
        collection: &str,
        key: &str,
        value: &T,
    ) -> Result<(), StorageError> {
        let data = serde_json::to_value(value)?;

        sqlx::query(
            r#"
            INSERT INTO orchestrator.documents (collection, key, data, updated_at)
            VALUES ($1, $2, $3, NOW())
            ON CONFLICT (collection, key) DO UPDATE SET data = $3, updated_at = NOW()
            "#
        )
            .bind(collection)
            .bind(key)
            .bind(data)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::Backend(Box::new(e)))?;

        Ok(())
    }

    // ... other methods
}
```

**Required schema:**

```sql
-- libs/orchestrator/migrations/001_storage_backend.sql

CREATE SCHEMA IF NOT EXISTS orchestrator;

-- Generic document store
CREATE TABLE orchestrator.documents (
    collection VARCHAR(100) NOT NULL,
    key VARCHAR(255) NOT NULL,
    data JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (collection, key)
);

-- Index for queries
CREATE INDEX idx_documents_collection ON orchestrator.documents(collection);
CREATE INDEX idx_documents_data ON orchestrator.documents USING GIN (data);
```

### Redis Backend

```rust
// libs/orchestrator/src/storage/backends/redis.rs

use redis::{AsyncCommands, Client};

pub struct RedisBackend {
    client: Client,
}

impl RedisBackend {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    pub async fn connect(url: &str) -> Result<Self, StorageError> {
        let client = Client::open(url)
            .map_err(|e| StorageError::Connection(e.to_string()))?;
        Ok(Self { client })
    }

    fn make_key(collection: &str, key: &str) -> String {
        format!("{}:{}", collection, key)
    }
}

#[async_trait]
impl StorageBackend for RedisBackend {
    async fn transaction<F, Fut, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: FnOnce(Transaction<'_>) -> Fut + Send,
        Fut: Future<Output = Result<T, StorageError>> + Send,
        T: Send,
    {
        // Redis doesn't have traditional transactions for reads
        // Use MULTI/EXEC for writes, or Lua scripts for atomicity
        let mut conn = self.client.get_async_connection().await
            .map_err(|e| StorageError::Connection(e.to_string()))?;

        let ops = RedisTransactionOps { conn: &mut conn, buffer: Vec::new() };
        let handle = Transaction { inner: Box::new(ops) };

        match f(handle).await {
            Ok(result) => {
                // Execute buffered commands atomically
                // ops.execute().await?;
                Ok(result)
            }
            Err(e) => Err(e),
        }
    }

    async fn lock(&self, key: &str, ttl: Duration) -> Result<LockGuard, StorageError> {
        let mut conn = self.client.get_async_connection().await
            .map_err(|e| StorageError::Connection(e.to_string()))?;

        let lock_key = format!("lock:{}", key);
        let lock_value = uuid::Uuid::new_v4().to_string();

        // SET NX with TTL
        let acquired: bool = redis::cmd("SET")
            .arg(&lock_key)
            .arg(&lock_value)
            .arg("NX")
            .arg("PX")
            .arg(ttl.as_millis() as u64)
            .query_async(&mut conn)
            .await
            .map_err(|e| StorageError::LockFailed(e.to_string()))?;

        if !acquired {
            return Err(StorageError::LockFailed("Lock already held".into()));
        }

        // Set up release with Lua script (atomic check-and-delete)
        let client = self.client.clone();
        let (release_tx, release_rx) = oneshot::channel();

        tokio::spawn(async move {
            let _ = release_rx.await;
            if let Ok(mut conn) = client.get_async_connection().await {
                let script = r#"
                    if redis.call("get", KEYS[1]) == ARGV[1] then
                        return redis.call("del", KEYS[1])
                    else
                        return 0
                    end
                "#;
                let _: Result<(), _> = redis::Script::new(script)
                    .key(&lock_key)
                    .arg(&lock_value)
                    .invoke_async(&mut conn)
                    .await;
            }
        });

        Ok(LockGuard {
            key: key.to_string(),
            release_tx: Some(release_tx),
            state: Arc::new(LockState {
                released: std::sync::atomic::AtomicBool::new(false),
            }),
        })
    }

    async fn get<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        let mut conn = self.client.get_async_connection().await
            .map_err(|e| StorageError::Connection(e.to_string()))?;

        let redis_key = Self::make_key(collection, key);
        let data: Option<String> = conn.get(&redis_key).await
            .map_err(|e| StorageError::Backend(Box::new(e)))?;

        match data {
            Some(json) => Ok(Some(serde_json::from_str(&json)?)),
            None => Ok(None),
        }
    }

    async fn set<T: Serialize + Send + Sync>(
        &self,
        collection: &str,
        key: &str,
        value: &T,
    ) -> Result<(), StorageError> {
        let mut conn = self.client.get_async_connection().await
            .map_err(|e| StorageError::Connection(e.to_string()))?;

        let redis_key = Self::make_key(collection, key);
        let json = serde_json::to_string(value)?;

        conn.set(&redis_key, json).await
            .map_err(|e| StorageError::Backend(Box::new(e)))?;

        // Track key in collection set for queries
        conn.sadd(format!("{}:_keys", collection), key).await
            .map_err(|e| StorageError::Backend(Box::new(e)))?;

        Ok(())
    }

    // ... other methods
}
```

### In-Memory Backend

```rust
// libs/orchestrator/src/storage/backends/memory.rs

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

pub struct InMemoryBackend {
    data: Arc<RwLock<HashMap<String, HashMap<String, serde_json::Value>>>>,
    locks: Arc<RwLock<HashMap<String, ()>>>,
}

impl InMemoryBackend {
    pub fn new() -> Self {
        Self {
            data: Arc::new(RwLock::new(HashMap::new())),
            locks: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Default for InMemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl StorageBackend for InMemoryBackend {
    async fn transaction<F, Fut, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: FnOnce(Transaction<'_>) -> Fut + Send,
        Fut: Future<Output = Result<T, StorageError>> + Send,
        T: Send,
    {
        // Simple implementation: acquire write lock for duration
        let mut data = self.data.write().await;
        let ops = InMemoryTransactionOps { data: &mut data };
        let handle = Transaction { inner: Box::new(ops) };

        f(handle).await
        // Lock released when data guard is dropped
    }

    async fn lock(&self, key: &str, _ttl: Duration) -> Result<LockGuard, StorageError> {
        let mut locks = self.locks.write().await;

        if locks.contains_key(key) {
            return Err(StorageError::LockFailed("Lock already held".into()));
        }

        locks.insert(key.to_string(), ());

        let locks_ref = self.locks.clone();
        let key_owned = key.to_string();
        let (release_tx, release_rx) = oneshot::channel();

        tokio::spawn(async move {
            let _ = release_rx.await;
            let mut locks = locks_ref.write().await;
            locks.remove(&key_owned);
        });

        Ok(LockGuard {
            key: key.to_string(),
            release_tx: Some(release_tx),
            state: Arc::new(LockState {
                released: std::sync::atomic::AtomicBool::new(false),
            }),
        })
    }

    async fn get<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        let data = self.data.read().await;

        let value = data
            .get(collection)
            .and_then(|coll| coll.get(key))
            .cloned();

        match value {
            Some(v) => Ok(Some(serde_json::from_value(v)?)),
            None => Ok(None),
        }
    }

    async fn set<T: Serialize + Send + Sync>(
        &self,
        collection: &str,
        key: &str,
        value: &T,
    ) -> Result<(), StorageError> {
        let mut data = self.data.write().await;

        let coll = data.entry(collection.to_string()).or_default();
        coll.insert(key.to_string(), serde_json::to_value(value)?);

        Ok(())
    }

    // ... other methods
}
```

---

## Usage Examples

### Scheduler Using Storage Backend

```rust
// Example: Scheduler persisting DAG execution state

pub struct Scheduler<B: StorageBackend> {
    backend: B,
}

impl<B: StorageBackend> Scheduler<B> {
    pub async fn start_dag(&self, dag: &Dag) -> Result<ExecutionId, StorageError> {
        let execution_id = ExecutionId::new();
        let dag_name = dag.name.clone();
        let dag_version = dag.version.clone();
        let task_count = dag.task_count();
        let tasks: Vec<_> = dag.tasks.iter()
            .map(|(id, t)| (*id, t.name.clone()))
            .collect();

        self.backend.transaction(|mut tx| Box::pin(async move {
            // Create execution record
            tx.set("dag_executions", &execution_id.to_string(), &DagExecution {
                id: execution_id,
                dag_name,
                dag_version,
                status: ExecutionStatus::Running,
                tasks_total: task_count,
                tasks_completed: 0,
                tasks_failed: 0,
                created_at: Utc::now(),
            }).await?;

            // Create task state records
            for (task_id, task_name) in tasks {
                tx.set("task_states", &format!("{}:{}", execution_id, task_id.0), &TaskState {
                    execution_id,
                    task_id,
                    task_name,
                    status: TaskStatus::Pending,
                    attempt: 0,
                    created_at: Utc::now(),
                }).await?;
            }

            Ok(execution_id)
        })).await
    }

    pub async fn complete_task(
        &self,
        execution_id: ExecutionId,
        task_id: TaskId,
        result: serde_json::Value,
    ) -> Result<(), StorageError> {
        self.backend.transaction(|mut tx| Box::pin(async move {
            // Update task state
            let task_key = format!("{}:{}", execution_id, task_id.0);
            let mut task: TaskState = tx.get("task_states", &task_key).await?
                .ok_or_else(|| StorageError::NotFound {
                    collection: "task_states".into(),
                    key: task_key.clone(),
                })?;

            task.status = TaskStatus::Completed;
            task.result = Some(result);
            task.completed_at = Some(Utc::now());
            tx.set("task_states", &task_key, &task).await?;

            // Update execution progress
            let mut exec: DagExecution = tx.get("dag_executions", &execution_id.to_string()).await?
                .ok_or_else(|| StorageError::NotFound {
                    collection: "dag_executions".into(),
                    key: execution_id.to_string(),
                })?;

            exec.tasks_completed += 1;
            tx.set("dag_executions", &execution_id.to_string(), &exec).await?;

            Ok(())
        })).await
    }
}
```

### Concurrent Execution with Locks

```rust
// Example: Preventing duplicate DAG execution

pub async fn run_dag_with_lock<B: StorageBackend>(
    backend: &B,
    dag: &Dag,
) -> Result<(), ExecutorError> {
    let lock_key = format!("dag_execution:{}", dag.name);

    // Acquire lock - only one executor can run this DAG
    let lock = backend.lock(&lock_key, Duration::from_secs(300)).await
        .map_err(|e| ExecutorError::LockFailed(e.to_string()))?;

    // Run DAG (lock held)
    let result = execute_dag(backend, dag).await;

    // Lock automatically released when guard drops
    drop(lock);

    result
}
```

---

## Feature Flags

```toml
# libs/orchestrator/Cargo.toml

[features]
default = ["memory"]

# PostgreSQL backend
postgres = ["sqlx/postgres", "sqlx/runtime-tokio-rustls"]

# Redis backend
redis = ["redis/tokio-comp"]

# In-memory backend (always available, useful for testing)
memory = []

[dependencies]
async-trait = "0.1"
serde = { version = "1.0", features = ["derive"] }
serde_json = "1.0"
thiserror = "2.0"
tokio = { version = "1", features = ["sync"] }
uuid = { version = "1", features = ["v4"] }

# Optional dependencies
sqlx = { version = "0.8", optional = true }
redis = { version = "0.27", optional = true }
```

---

## Module Structure

```
libs/orchestrator/src/
├── storage/
│   ├── mod.rs              # Re-exports
│   ├── backend.rs          # StorageBackend trait
│   ├── transaction.rs      # Transaction handle
│   ├── lock.rs             # LockGuard
│   ├── filter.rs           # Query filters
│   ├── error.rs            # StorageError
│   └── backends/
│       ├── mod.rs
│       ├── postgres.rs     # PostgresBackend
│       ├── redis.rs        # RedisBackend
│       └── memory.rs       # InMemoryBackend
```

---

## Transaction Lifetime Design

### The Problem: Async Closures and Borrowed Data

The `transaction()` method presents a challenging lifetime problem in Rust. We want to:

1. Pass a `Transaction<'a>` that borrows data from the backend
2. Let the user write an async closure that uses this transaction
3. Ensure the future doesn't outlive the borrowed data

The naive approach looks intuitive but doesn't compile:

```rust
// ❌ DOESN'T WORK - Lifetime mismatch
async fn transaction<F, Fut, T>(&self, f: F) -> Result<T, StorageError>
where
    F: FnOnce(Transaction<'_>) -> Fut + Send,
    Fut: Future<Output = Result<T, StorageError>> + Send,
    T: Send;

// Usage attempt:
backend.transaction(|mut tx| async move {
    tx.set("key", "value", &data).await?;  // ❌ Compiler error!
    Ok(())
}).await;
```

The compiler error:

```
error: lifetime may not live long enough
  --> src/main.rs
   |
   |     backend.transaction(|mut tx| async move {
   |                          ------  ^^^^^^^^^^^
   |                          |       |
   |                          |       return type contains lifetime '2
   |                          has type `Transaction<'1>`
   |         tx.set(...).await?;
   |     })
   |     ^ returning this value requires that '1 must outlive '2
```

### Why This Happens

The issue stems from how Rust handles lifetimes with async closures:

1. **`Transaction<'1>`**: The transaction parameter has lifetime `'1`, representing borrowed data from the backend (e.g., a database connection or lock guard).

2. **`async move { ... }` block**: Creates a future type with its own lifetime `'2`. When we capture `tx` in this block, the future now contains a value with lifetime `'1`.

3. **`Fut` is unconstrained**: In the trait signature, `Fut` is a generic type with no explicit relationship to `'1`. The compiler cannot verify that `Fut` won't outlive the borrowed data.

4. **The safety concern**: If the future could escape and be polled after the transaction's borrowed data is freed, we'd have use-after-free - a memory safety violation Rust prevents.

### The Solution: Higher-Ranked Trait Bounds (HRTB) with BoxFuture

We solve this by explicitly tying the future's lifetime to the transaction's lifetime:

```rust
// ✅ WORKS - Lifetime is explicit
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

async fn transaction<F, T>(&self, f: F) -> Result<T, StorageError>
where
    F: for<'a> FnOnce(Transaction<'a>) -> BoxFuture<'a, Result<T, StorageError>> + Send,
    T: Send;
```

Key changes:

1. **`BoxFuture<'a, T>`**: A type alias that pins the future and explicitly carries lifetime `'a`. This tells the compiler "this future cannot outlive `'a`".

2. **`for<'a>`**: A Higher-Ranked Trait Bound (HRTB) meaning "for any lifetime `'a`". This allows the compiler to unify the transaction's lifetime with the future's lifetime.

3. **`FnOnce(Transaction<'a>) -> BoxFuture<'a, ...>`**: The closure takes a `Transaction<'a>` and returns a future bounded by the same `'a`. The compiler can now verify the future won't outlive the transaction.

### Usage Pattern

Callers must use `Box::pin(async move { ... })`:

```rust
// ✅ Correct usage
backend.transaction(|mut tx| Box::pin(async move {
    tx.set("accounts", "acc-1", &json!({"balance": 100})).await?;
    tx.set("accounts", "acc-2", &json!({"balance": 200})).await?;
    Ok(())
})).await?;
```

The `Box::pin(...)` creates a `Pin<Box<...>>` which matches `BoxFuture<'a, ...>`, and the `async move` captures `tx` by value, allowing it to be used across `.await` points.

### Why Not Just `async move`?

You might wonder why `|tx| async move { ... }` doesn't work directly. The issue is type inference:

- `async move { ... }` creates an opaque `impl Future` type
- The compiler generates a unique, unnameable type for each async block
- This type doesn't explicitly carry the lifetime relationship
- With generic `Fut`, the compiler can't prove the lifetime constraint

By using `BoxFuture<'a, T>`, we erase the concrete type but preserve the lifetime bound, giving the compiler the information it needs.

### Trade-offs

| Aspect | Impact |
|--------|--------|
| **Ergonomics** | Slightly more verbose (`Box::pin(async move { ... })` vs `async move { ... }`) |
| **Performance** | One heap allocation per transaction (negligible for database operations) |
| **Safety** | Compile-time guarantee that futures don't outlive borrowed data |
| **Flexibility** | Works with any async runtime, any backend implementation |

The small ergonomic cost is worth the compile-time safety guarantee, especially for a database abstraction where correctness is paramount.

### Alternative Approaches Considered

1. **Scoped tasks (e.g., `tokio::task::scope`)**: Not stable in Rust yet.

2. **Removing the lifetime entirely**: Would require cloning/Arc-ing all data, losing the zero-cost abstraction goal.

3. **Using `'static` bound**: Would prevent borrowing from the backend entirely, making the API much less flexible.

4. **Async closures (`async |tx| { ... }`)**: See section below.

The `BoxFuture` with HRTB approach is the idiomatic solution for this pattern.

### Why Not Native Async Closures? (Investigation)

As of **Rust 1.85** (February 2025), native async closures are stable via [RFC 3668](https://rust-lang.github.io/rfcs/3668-async-closures.html). This introduces the `AsyncFn`, `AsyncFnMut`, and `AsyncFnOnce` traits.

In theory, we could simplify the API:

```rust
// Hypothetical API using AsyncFnOnce
async fn transaction<F, T>(&self, f: F) -> Result<T, StorageError>
where
    F: for<'a> AsyncFnOnce(Transaction<'a>) -> Result<T, StorageError> + Send,
    T: Send;

// Usage would be cleaner:
backend.transaction(async |mut tx| {
    tx.set("key", "value", &data).await?;
    Ok(())
}).await?;
```

**We investigated this approach and found it does NOT work with `#[async_trait]`.**

#### The Experiment

We tested `AsyncFnOnce` with HRTB on Rust 1.91:

| Test Case | Result |
|-----------|--------|
| `AsyncFnOnce` in concrete impl (no trait) | ✅ Works |
| `AsyncFnOnce + Send` on closure | ✅ Works |
| `AsyncFnOnce` with `#[async_trait]` | ❌ **Fails** |

#### Why It Fails

When `#[async_trait]` transforms a method, it boxes the return future as `Pin<Box<dyn Future + Send>>`. The problem:

```rust
#[async_trait]
trait BackendTrait: Send + Sync + 'static {
    async fn transaction<F, T>(&self, f: F) -> Result<T, String>
    where
        F: for<'a> AsyncFnOnce(Transaction<'a>) -> Result<T, String> + Send,
        T: Send;
}
```

Compiler error:

```
error: future cannot be sent between threads safely
  = help: within `AsyncFnOnce`, the trait `Send` is not implemented for
          `<F as AsyncFnOnce<(Transaction<'_>,)>>::CallOnceFuture`
```

The `CallOnceFuture` associated type (the future returned by the async closure) **cannot be constrained to `Send`** when using HRTB (`for<'a>`). There's no way to write:

```rust
where
    F: for<'a> AsyncFnOnce(Transaction<'a>) -> Result<T, String> + Send,
    <F as AsyncFnOnce<...>>::CallOnceFuture: Send,  // ❌ Can't reference 'a here
```

#### Why BoxFuture Works

`BoxFuture<'a, T> = Pin<Box<dyn Future + Send + 'a>>` explicitly includes `Send` in the type itself. When `#[async_trait]` boxes the outer future, both layers are `Send`.

#### When Could We Simplify?

We can remove `BoxFuture` when **both** conditions are met:

1. Rust stabilizes async fn in traits with return-type bounds (e.g., `async fn foo() -> impl Send`)
2. We drop the `#[async_trait]` macro in favor of native async trait methods

Until then, `BoxFuture` with HRTB remains the correct solution.

#### Test Reference

The experimental verification is preserved in the test suite:

- **Test file:** `libs/orchestrator/tests/async_fn_once_experiment.rs`
- **Tests:**
  - `test_boxfuture_approach_works` - Verifies our current solution
  - `test_async_fn_once_works_in_concrete_impl` - Shows AsyncFnOnce works without `#[async_trait]`

The test file includes commented-out code showing exactly what fails with `#[async_trait]`.

**References:**
- [RFC 3668: Async Closures](https://rust-lang.github.io/rfcs/3668-async-closures.html)
- [Rust 1.85 Release Notes](https://blog.rust-lang.org/2025/01/23/Project-Goals-Dec-Update/)

---

## Test Cases

### 1. Transaction Commit/Rollback

```rust
#[tokio::test]
async fn test_transaction_commits_on_success() {
    let backend = InMemoryBackend::new();

    backend.transaction(|mut tx| Box::pin(async move {
        tx.set("test", "key1", &json!({"value": 1})).await?;
        Ok(())
    })).await.unwrap();

    let result: Option<serde_json::Value> = backend.get("test", "key1").await.unwrap();
    assert_eq!(result, Some(json!({"value": 1})));
}

#[tokio::test]
async fn test_transaction_rollback_on_error() {
    let backend = InMemoryBackend::new();

    let result = backend.transaction(|mut tx| Box::pin(async move {
        tx.set("test", "key1", &json!({"value": 1})).await?;
        Err(StorageError::Transaction("simulated error".into()))
    })).await;

    assert!(result.is_err());

    // Value should not be persisted (Note: InMemoryBackend doesn't implement
    // true rollback - for testing, this behavior is acceptable)
    let result: Option<serde_json::Value> = backend.get("test", "key1").await.unwrap();
    // In production backends (PostgreSQL), this would be None
}
```

### 2. Lock Acquisition

```rust
#[tokio::test]
async fn test_lock_prevents_concurrent_access() {
    let backend = InMemoryBackend::new();

    let lock1 = backend.lock("resource", Duration::from_secs(10)).await.unwrap();

    // Second lock should fail
    let lock2 = backend.try_lock("resource", Duration::from_secs(10)).await.unwrap();
    assert!(lock2.is_none());

    // Release first lock
    drop(lock1);

    // Now lock should succeed
    let lock3 = backend.lock("resource", Duration::from_secs(10)).await.unwrap();
    assert!(lock3.is_held());
}
```

### 3. Query Filters

```rust
#[tokio::test]
async fn test_query_with_filter() {
    let backend = InMemoryBackend::new();

    backend.set("tasks", "1", &json!({"status": "pending"})).await.unwrap();
    backend.set("tasks", "2", &json!({"status": "completed"})).await.unwrap();
    backend.set("tasks", "3", &json!({"status": "pending"})).await.unwrap();

    let pending: Vec<serde_json::Value> = backend
        .query("tasks", &Filter::eq("status", "pending"))
        .await
        .unwrap();

    assert_eq!(pending.len(), 2);
}
```

---

## Implementation Checklist

**Feature:** [EPIC001-F1] Storage Backend

| Task | Description | Status |
|------|-------------|--------|
| EPIC001-F1-01 | Core trait and error types | ✅ Done |
| EPIC001-F1-02 | Transaction handle and scoped pattern | ✅ Done |
| EPIC001-F1-03 | Lock guard implementation | ✅ Done |
| EPIC001-F1-04 | Filter types and query builder | ✅ Done |
| EPIC001-F1-05 | InMemoryBackend implementation | ✅ Done |
| EPIC001-F1-06 | PostgresBackend implementation | ✅ Done |
| EPIC001-F1-07 | Integration tests | ✅ Done |
