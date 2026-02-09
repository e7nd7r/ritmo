//! PostgreSQL storage backend implementation.
//!
//! This backend stores documents in a PostgreSQL database using JSONB columns.
//! It provides full transaction support via sqlx and distributed locking via
//! PostgreSQL advisory locks.
//!
//! # Schema
//!
//! The backend requires a `orchestrator.documents` table with the following schema:
//!
//! ```sql
//! CREATE SCHEMA IF NOT EXISTS orchestrator;
//!
//! CREATE TABLE orchestrator.documents (
//!     collection VARCHAR(100) NOT NULL,
//!     key VARCHAR(255) NOT NULL,
//!     data JSONB NOT NULL,
//!     created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
//!     updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
//!     PRIMARY KEY (collection, key)
//! );
//!
//! CREATE INDEX idx_documents_collection ON orchestrator.documents(collection);
//! CREATE INDEX idx_documents_data ON orchestrator.documents USING GIN (data);
//! ```
//!
//! # Advisory Locks
//!
//! Distributed locks are implemented using PostgreSQL advisory locks. The lock key
//! is hashed to a 64-bit integer using a simple hash function. Advisory locks are
//! session-level, meaning they're released when the connection is closed.
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::storage::{PostgresBackend, StorageBackend};
//! use serde_json::json;
//!
//! let backend = PostgresBackend::connect("postgres://localhost/mydb").await?;
//!
//! // Store a document
//! backend.set("users", "user-1", &json!({"name": "Alice"})).await?;
//!
//! // Use transactions
//! backend.transaction(|mut tx| Box::pin(async move {
//!     tx.set("users", "user-1", &json!({"name": "Alice", "age": 30})).await?;
//!     Ok(())
//! })).await?;
//! ```

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::time::Duration;

use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::{PgConnection, Row};
use tokio::sync::oneshot;

use crate::storage::error::StorageError;
use crate::storage::filter::Filter;
use crate::storage::lock::LockGuard;
use crate::storage::transaction::{Transaction, TransactionOps};
use crate::storage::StorageBackend;

/// PostgreSQL storage backend.
///
/// Uses a connection pool for efficient connection management.
/// All operations are performed using prepared statements.
#[derive(Clone)]
pub struct PostgresBackend {
    /// Connection pool.
    pool: PgPool,
}

impl PostgresBackend {
    /// Create a new backend from an existing connection pool.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Connect to a PostgreSQL database.
    ///
    /// # Arguments
    ///
    /// * `url` - Database connection URL (e.g., `postgres://user:pass@localhost/db`)
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Connection` if the connection fails.
    pub async fn connect(url: &str) -> Result<Self, StorageError> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(url)
            .await
            .map_err(|e| StorageError::connection(e.to_string()))?;

        Ok(Self { pool })
    }

    /// Connect with custom pool options.
    pub async fn connect_with_options(
        url: &str,
        options: PgPoolOptions,
    ) -> Result<Self, StorageError> {
        let pool = options
            .connect(url)
            .await
            .map_err(|e| StorageError::connection(e.to_string()))?;

        Ok(Self { pool })
    }

    /// Get a reference to the connection pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

impl std::fmt::Debug for PostgresBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresBackend")
            .field("pool_size", &self.pool.size())
            .finish()
    }
}

#[async_trait]
impl StorageBackend for PostgresBackend {
    async fn transaction<F, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: for<'a> FnOnce(
                Transaction<'a>,
            ) -> crate::storage::BoxFuture<'a, Result<T, StorageError>>
            + Send,
        T: Send,
    {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StorageError::transaction(e.to_string()))?;

        // Create transaction ops with the sqlx transaction
        let ops = PostgresTransactionOps { tx: &mut tx };
        let handle = Transaction::new(Box::new(ops));

        // Execute the user's closure
        match f(handle).await {
            Ok(result) => {
                // Commit on success
                tx.commit()
                    .await
                    .map_err(|e| StorageError::transaction(e.to_string()))?;
                Ok(result)
            }
            Err(e) => {
                // Rollback on error (explicit for clarity, would happen on drop anyway)
                let _ = tx.rollback().await;
                Err(e)
            }
        }
    }

    async fn lock(&self, key: &str, ttl: Duration) -> Result<LockGuard, StorageError> {
        let lock_id = hash_key_to_i64(key);

        // Acquire advisory lock (blocks until acquired)
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(lock_id)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::lock_failed(e.to_string()))?;

        // Set up release mechanism
        let pool = self.pool.clone();
        let (release_tx, release_rx) = oneshot::channel();
        let guard = LockGuard::new(key.to_string(), release_tx);

        // Spawn task to release lock when guard is dropped
        tokio::spawn(async move {
            // Wait for release signal or timeout
            let result = tokio::time::timeout(ttl, release_rx).await;

            // Release the advisory lock
            let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                .bind(lock_id)
                .execute(&pool)
                .await;

            // If we timed out (guard wasn't dropped), log it
            if result.is_err() {
                tracing::warn!(lock_id, "Advisory lock released due to TTL expiry");
            }
        });

        Ok(guard)
    }

    async fn try_lock(&self, key: &str, ttl: Duration) -> Result<Option<LockGuard>, StorageError> {
        let lock_id = hash_key_to_i64(key);

        // Try to acquire advisory lock (non-blocking)
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(lock_id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::lock_failed(e.to_string()))?;

        if !acquired {
            return Ok(None);
        }

        // Set up release mechanism
        let pool = self.pool.clone();
        let (release_tx, release_rx) = oneshot::channel();
        let guard = LockGuard::new(key.to_string(), release_tx);

        // Spawn task to release lock when guard is dropped
        tokio::spawn(async move {
            let result = tokio::time::timeout(ttl, release_rx).await;

            let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                .bind(lock_id)
                .execute(&pool)
                .await;

            if result.is_err() {
                tracing::warn!(lock_id, "Advisory lock released due to TTL expiry");
            }
        });

        Ok(Some(guard))
    }

    async fn get<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        let row: Option<(Value,)> = sqlx::query_as(
            "SELECT data FROM orchestrator.documents WHERE collection = $1 AND key = $2",
        )
        .bind(collection)
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(StorageError::backend)?;

        match row {
            Some((data,)) => {
                let value = serde_json::from_value(data)?;
                Ok(Some(value))
            }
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
            INSERT INTO orchestrator.documents (collection, key, data, created_at, updated_at)
            VALUES ($1, $2, $3, NOW(), NOW())
            ON CONFLICT (collection, key) DO UPDATE SET data = $3, updated_at = NOW()
            "#,
        )
        .bind(collection)
        .bind(key)
        .bind(data)
        .execute(&self.pool)
        .await
        .map_err(StorageError::backend)?;

        Ok(())
    }

    async fn delete(&self, collection: &str, key: &str) -> Result<bool, StorageError> {
        let result =
            sqlx::query("DELETE FROM orchestrator.documents WHERE collection = $1 AND key = $2")
                .bind(collection)
                .bind(key)
                .execute(&self.pool)
                .await
                .map_err(StorageError::backend)?;

        Ok(result.rows_affected() > 0)
    }

    async fn query<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<T>, StorageError> {
        let (where_clause, params) = filter_to_sql(filter);

        let query = format!(
            "SELECT data FROM orchestrator.documents WHERE collection = $1{}",
            if where_clause.is_empty() {
                String::new()
            } else {
                format!(" AND {}", where_clause)
            }
        );

        // Build the query with dynamic parameters
        let rows = execute_query_with_params(&self.pool, &query, collection, &params).await?;

        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            let data: Value = row.get("data");
            let value = serde_json::from_value(data)?;
            results.push(value);
        }

        Ok(results)
    }

    async fn keys(&self, collection: &str, filter: &Filter) -> Result<Vec<String>, StorageError> {
        let (where_clause, params) = filter_to_sql(filter);

        let query = format!(
            "SELECT key FROM orchestrator.documents WHERE collection = $1{}",
            if where_clause.is_empty() {
                String::new()
            } else {
                format!(" AND {}", where_clause)
            }
        );

        let rows = execute_query_with_params(&self.pool, &query, collection, &params).await?;

        let keys: Vec<String> = rows.iter().map(|row| row.get("key")).collect();
        Ok(keys)
    }

    async fn count(&self, collection: &str, filter: &Filter) -> Result<u64, StorageError> {
        let (where_clause, params) = filter_to_sql(filter);

        let query = format!(
            "SELECT COUNT(*) as count FROM orchestrator.documents WHERE collection = $1{}",
            if where_clause.is_empty() {
                String::new()
            } else {
                format!(" AND {}", where_clause)
            }
        );

        let rows = execute_query_with_params(&self.pool, &query, collection, &params).await?;

        let count: i64 = rows.first().map(|r| r.get("count")).unwrap_or(0);
        Ok(count as u64)
    }

    async fn claim<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        filter: &Filter,
        owner_id: &str,
        limit: usize,
        lease_duration: Duration,
    ) -> Result<Vec<T>, StorageError> {
        // Parameter indices for claim query:
        // $1 = owner_id, $2 = lease_duration (seconds), $3 = collection, $4 = limit
        // Filter params start at $5+
        let mut params = Vec::new();
        let filter_clause = filter_to_sql_inner(filter, &mut params, 5);
        let filter_sql = if filter_clause.is_empty() {
            String::new()
        } else {
            format!(" AND {}", filter_clause)
        };

        let query = format!(
            r#"
            UPDATE orchestrator.documents
            SET owner_id = $1,
                lease_until = NOW() + ($2::text || ' seconds')::interval,
                updated_at = NOW()
            WHERE (collection, key) IN (
                SELECT collection, key FROM orchestrator.documents
                WHERE collection = $3
                  AND (owner_id IS NULL OR lease_until < NOW())
                  {filter_sql}
                ORDER BY created_at
                LIMIT $4
                FOR UPDATE SKIP LOCKED
            )
            RETURNING data
            "#,
        );

        let mut query_builder = sqlx::query(&query)
            .bind(owner_id)
            .bind(lease_duration.as_secs() as i64)
            .bind(collection)
            .bind(limit as i64);

        for param in &params {
            query_builder = match param {
                SqlParam::Json(v) => query_builder.bind(json_to_text(v)),
                SqlParam::JsonArray(arr) => {
                    let json = Value::Array(arr.clone());
                    query_builder.bind(json)
                }
                SqlParam::Jsonb(v) => query_builder.bind(v.clone()),
            };
        }

        let rows = query_builder
            .fetch_all(&self.pool)
            .await
            .map_err(StorageError::backend)?;

        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            let data: Value = row.get("data");
            let value = serde_json::from_value(data)?;
            results.push(value);
        }

        Ok(results)
    }

    async fn renew(
        &self,
        collection: &str,
        owner_id: &str,
        lease_duration: Duration,
    ) -> Result<usize, StorageError> {
        let result = sqlx::query(
            r#"
            UPDATE orchestrator.documents
            SET lease_until = NOW() + ($1::text || ' seconds')::interval,
                updated_at = NOW()
            WHERE collection = $2 AND owner_id = $3
            "#,
        )
        .bind(lease_duration.as_secs() as i64)
        .bind(collection)
        .bind(owner_id)
        .execute(&self.pool)
        .await
        .map_err(StorageError::backend)?;

        Ok(result.rows_affected() as usize)
    }

    async fn release(&self, collection: &str, key: &str) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            UPDATE orchestrator.documents
            SET owner_id = NULL,
                lease_until = NULL,
                updated_at = NOW()
            WHERE collection = $1 AND key = $2
            "#,
        )
        .bind(collection)
        .bind(key)
        .execute(&self.pool)
        .await
        .map_err(StorageError::backend)?;

        Ok(())
    }
}

/// Transaction operations for PostgreSQL.
struct PostgresTransactionOps<'a> {
    tx: &'a mut sqlx::Transaction<'static, sqlx::Postgres>,
}

#[async_trait]
impl<'a> TransactionOps for PostgresTransactionOps<'a> {
    async fn get_raw(
        &mut self,
        collection: &str,
        key: &str,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let row: Option<(Value,)> = sqlx::query_as(
            "SELECT data FROM orchestrator.documents WHERE collection = $1 AND key = $2",
        )
        .bind(collection)
        .bind(key)
        .fetch_optional(&mut **self.tx)
        .await
        .map_err(StorageError::backend)?;

        match row {
            Some((data,)) => {
                let bytes = serde_json::to_vec(&data)?;
                Ok(Some(bytes))
            }
            None => Ok(None),
        }
    }

    async fn set_raw(
        &mut self,
        collection: &str,
        key: &str,
        value: &[u8],
    ) -> Result<(), StorageError> {
        let data: Value = serde_json::from_slice(value)?;

        sqlx::query(
            r#"
            INSERT INTO orchestrator.documents (collection, key, data, created_at, updated_at)
            VALUES ($1, $2, $3, NOW(), NOW())
            ON CONFLICT (collection, key) DO UPDATE SET data = $3, updated_at = NOW()
            "#,
        )
        .bind(collection)
        .bind(key)
        .bind(data)
        .execute(&mut **self.tx)
        .await
        .map_err(StorageError::backend)?;

        Ok(())
    }

    async fn delete(&mut self, collection: &str, key: &str) -> Result<bool, StorageError> {
        let result =
            sqlx::query("DELETE FROM orchestrator.documents WHERE collection = $1 AND key = $2")
                .bind(collection)
                .bind(key)
                .execute(&mut **self.tx)
                .await
                .map_err(StorageError::backend)?;

        Ok(result.rows_affected() > 0)
    }

    async fn query_raw(
        &mut self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        let (where_clause, params) = filter_to_sql(filter);

        let query = format!(
            "SELECT data FROM orchestrator.documents WHERE collection = $1{}",
            if where_clause.is_empty() {
                String::new()
            } else {
                format!(" AND {}", where_clause)
            }
        );

        let rows =
            execute_query_with_params_tx(self.tx.as_mut(), &query, collection, &params).await?;

        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            let data: Value = row.get("data");
            let bytes = serde_json::to_vec(&data)?;
            results.push(bytes);
        }

        Ok(results)
    }

    async fn keys(
        &mut self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<String>, StorageError> {
        let (where_clause, params) = filter_to_sql(filter);

        let query = format!(
            "SELECT key FROM orchestrator.documents WHERE collection = $1{}",
            if where_clause.is_empty() {
                String::new()
            } else {
                format!(" AND {}", where_clause)
            }
        );

        let rows =
            execute_query_with_params_tx(self.tx.as_mut(), &query, collection, &params).await?;

        let keys: Vec<String> = rows.iter().map(|row| row.get("key")).collect();
        Ok(keys)
    }

    async fn count(&mut self, collection: &str, filter: &Filter) -> Result<u64, StorageError> {
        let (where_clause, params) = filter_to_sql(filter);

        let query = format!(
            "SELECT COUNT(*) as count FROM orchestrator.documents WHERE collection = $1{}",
            if where_clause.is_empty() {
                String::new()
            } else {
                format!(" AND {}", where_clause)
            }
        );

        let rows =
            execute_query_with_params_tx(self.tx.as_mut(), &query, collection, &params).await?;

        let count: i64 = rows.first().map(|r| r.get("count")).unwrap_or(0);
        Ok(count as u64)
    }
}

/// Hash a lock key to a 64-bit integer for PostgreSQL advisory locks.
fn hash_key_to_i64(key: &str) -> i64 {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    hasher.finish() as i64
}

/// SQL parameter value for dynamic query building.
#[derive(Clone, Debug)]
enum SqlParam {
    /// JSON value (converted to text for comparison)
    Json(Value),
    /// JSON array for IN queries
    JsonArray(Vec<Value>),
    /// JSONB object for containment (@>) queries — uses GIN index
    Jsonb(Value),
}

/// Convert a Filter to a SQL WHERE clause fragment and parameters.
///
/// Returns a tuple of (where_clause, parameters) where:
/// - `where_clause` is the SQL fragment (without leading "AND")
/// - `parameters` is a list of values to bind
///
/// Parameter placeholders use $N notation starting from $2 (since $1 is collection).
fn filter_to_sql(filter: &Filter) -> (String, Vec<SqlParam>) {
    let mut params = Vec::new();
    let clause = filter_to_sql_inner(filter, &mut params, 2);
    (clause, params)
}

fn filter_to_sql_inner(filter: &Filter, params: &mut Vec<SqlParam>, param_offset: usize) -> String {
    match filter {
        Filter::All => String::new(),

        Filter::Eq(field, value) => {
            let param_idx = param_offset + params.len();
            let obj = serde_json::json!({ field: value });
            params.push(SqlParam::Jsonb(obj));
            format!("data @> ${param_idx}::jsonb")
        }

        Filter::Ne(field, value) => {
            let param_idx = param_offset + params.len();
            params.push(SqlParam::Json(value.clone()));
            format!("(data->>'{field}' IS NULL OR data->>'{field}' != ${param_idx}::text)")
        }

        Filter::In(field, values) => {
            if values.is_empty() {
                return "FALSE".to_string();
            }
            let param_idx = param_offset + params.len();
            params.push(SqlParam::JsonArray(values.clone()));
            format!("data->>'{field}' = ANY(SELECT jsonb_array_elements_text(${param_idx}::jsonb))")
        }

        Filter::NotIn(field, values) => {
            if values.is_empty() {
                return "TRUE".to_string();
            }
            let param_idx = param_offset + params.len();
            params.push(SqlParam::JsonArray(values.clone()));
            format!(
                "data->>'{field}' NOT IN (SELECT jsonb_array_elements_text(${param_idx}::jsonb))"
            )
        }

        Filter::Gt(field, value) => {
            let param_idx = param_offset + params.len();
            params.push(SqlParam::Json(value.clone()));
            // Cast to numeric for comparison if it's a number
            if value.is_number() {
                format!("(data->>'{field}')::numeric > ${param_idx}::numeric")
            } else {
                format!("data->>'{field}' > ${param_idx}::text")
            }
        }

        Filter::Gte(field, value) => {
            let param_idx = param_offset + params.len();
            params.push(SqlParam::Json(value.clone()));
            if value.is_number() {
                format!("(data->>'{field}')::numeric >= ${param_idx}::numeric")
            } else {
                format!("data->>'{field}' >= ${param_idx}::text")
            }
        }

        Filter::Lt(field, value) => {
            let param_idx = param_offset + params.len();
            params.push(SqlParam::Json(value.clone()));
            if value.is_number() {
                format!("(data->>'{field}')::numeric < ${param_idx}::numeric")
            } else {
                format!("data->>'{field}' < ${param_idx}::text")
            }
        }

        Filter::Lte(field, value) => {
            let param_idx = param_offset + params.len();
            params.push(SqlParam::Json(value.clone()));
            if value.is_number() {
                format!("(data->>'{field}')::numeric <= ${param_idx}::numeric")
            } else {
                format!("data->>'{field}' <= ${param_idx}::text")
            }
        }

        Filter::And(filters) => {
            let clauses: Vec<String> = filters
                .iter()
                .map(|f| filter_to_sql_inner(f, params, param_offset))
                .filter(|s| !s.is_empty())
                .collect();

            if clauses.is_empty() {
                String::new()
            } else if clauses.len() == 1 {
                clauses.into_iter().next().unwrap()
            } else {
                format!("({})", clauses.join(" AND "))
            }
        }

        Filter::Or(filters) => {
            let clauses: Vec<String> = filters
                .iter()
                .map(|f| filter_to_sql_inner(f, params, param_offset))
                .filter(|s| !s.is_empty())
                .collect();

            if clauses.is_empty() {
                String::new()
            } else if clauses.len() == 1 {
                clauses.into_iter().next().unwrap()
            } else {
                format!("({})", clauses.join(" OR "))
            }
        }

        Filter::Not(inner) => {
            let clause = filter_to_sql_inner(inner, params, param_offset);
            if clause.is_empty() {
                String::new()
            } else {
                format!("NOT ({})", clause)
            }
        }
    }
}

/// Convert a JSON value to text for SQL comparison.
fn json_to_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null => "null".to_string(),
        _ => v.to_string(),
    }
}

/// Execute a query with dynamic parameters on a pool.
async fn execute_query_with_params(
    pool: &PgPool,
    query: &str,
    collection: &str,
    params: &[SqlParam],
) -> Result<Vec<PgRow>, StorageError> {
    // Build the query dynamically
    let mut query_builder = sqlx::query(query).bind(collection);

    for param in params {
        query_builder = match param {
            SqlParam::Json(v) => query_builder.bind(json_to_text(v)),
            SqlParam::JsonArray(arr) => {
                let json = Value::Array(arr.clone());
                query_builder.bind(json)
            }
            SqlParam::Jsonb(v) => query_builder.bind(v.clone()),
        };
    }

    query_builder
        .fetch_all(pool)
        .await
        .map_err(StorageError::backend)
}

/// Execute a query with dynamic parameters within a transaction.
async fn execute_query_with_params_tx(
    tx: &mut PgConnection,
    query: &str,
    collection: &str,
    params: &[SqlParam],
) -> Result<Vec<PgRow>, StorageError> {
    let mut query_builder = sqlx::query(query).bind(collection);

    for param in params {
        query_builder = match param {
            SqlParam::Json(v) => query_builder.bind(json_to_text(v)),
            SqlParam::JsonArray(arr) => {
                let json = Value::Array(arr.clone());
                query_builder.bind(json)
            }
            SqlParam::Jsonb(v) => query_builder.bind(v.clone()),
        };
    }

    query_builder
        .fetch_all(tx)
        .await
        .map_err(StorageError::backend)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_hash_key_to_i64() {
        let hash1 = hash_key_to_i64("test-key");
        let hash2 = hash_key_to_i64("test-key");
        let hash3 = hash_key_to_i64("different-key");

        assert_eq!(hash1, hash2);
        assert_ne!(hash1, hash3);
    }

    #[test]
    fn test_filter_to_sql_all() {
        let (clause, params) = filter_to_sql(&Filter::All);
        assert!(clause.is_empty());
        assert!(params.is_empty());
    }

    #[test]
    fn test_filter_to_sql_eq() {
        let (clause, params) = filter_to_sql(&Filter::eq("status", "pending"));
        assert_eq!(clause, "data @> $2::jsonb");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn test_filter_to_sql_gt_numeric() {
        let (clause, params) = filter_to_sql(&Filter::gt("priority", 5));
        assert_eq!(clause, "(data->>'priority')::numeric > $2::numeric");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn test_filter_to_sql_and() {
        let filter = Filter::and(vec![
            Filter::eq("status", "pending"),
            Filter::gt("priority", 5),
        ]);
        let (clause, params) = filter_to_sql(&filter);
        assert!(clause.contains("AND"));
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_filter_to_sql_or() {
        let filter = Filter::or(vec![
            Filter::eq("status", "pending"),
            Filter::eq("status", "running"),
        ]);
        let (clause, params) = filter_to_sql(&filter);
        assert!(clause.contains("OR"));
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_filter_to_sql_not() {
        let filter = Filter::negate(Filter::eq("status", "completed"));
        let (clause, params) = filter_to_sql(&filter);
        assert!(clause.starts_with("NOT"));
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn test_filter_to_sql_in_empty() {
        let filter = Filter::in_values("status", vec![]);
        let (clause, _) = filter_to_sql(&filter);
        assert_eq!(clause, "FALSE");
    }

    #[test]
    fn test_filter_to_sql_in() {
        let filter = Filter::in_values("status", vec![json!("pending"), json!("running")]);
        let (clause, params) = filter_to_sql(&filter);
        assert!(clause.contains("ANY"));
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn test_filter_to_sql_complex() {
        // (status = "pending" AND priority > 5) OR status = "urgent"
        let filter = Filter::or(vec![
            Filter::and(vec![
                Filter::eq("status", "pending"),
                Filter::gt("priority", 5),
            ]),
            Filter::eq("status", "urgent"),
        ]);
        let (clause, params) = filter_to_sql(&filter);
        assert!(clause.contains("OR"));
        assert!(clause.contains("AND"));
        assert_eq!(params.len(), 3);
    }
}
