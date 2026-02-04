//! In-memory storage backend implementation.
//!
//! This backend stores all data in memory using `HashMap` structures.
//! It's ideal for testing and development where persistence isn't required.
//!
//! # Thread Safety
//!
//! The backend uses `RwLock` for thread-safe access. Multiple readers can
//! access data concurrently, but writes require exclusive access.
//!
//! # Transactions
//!
//! Transactions acquire a write lock for the duration of the closure,
//! providing isolation. Changes are applied directly (no rollback on error
//! for the in-memory implementation - this is acceptable for testing).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use tokio::sync::{oneshot, RwLock};

use crate::storage::error::StorageError;
use crate::storage::filter::Filter;
use crate::storage::lock::LockGuard;
use crate::storage::transaction::{Transaction, TransactionOps};
use crate::storage::StorageBackend;

/// Type alias for the in-memory data store: Collection → Key → Value (as bytes).
type DataStore = HashMap<String, HashMap<String, Vec<u8>>>;

/// In-memory storage backend.
///
/// All data is stored in memory and will be lost when the backend is dropped.
/// This backend is primarily intended for testing.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::storage::{InMemoryBackend, StorageBackend};
/// use serde_json::json;
///
/// # tokio_test::block_on(async {
/// let backend = InMemoryBackend::new();
///
/// // Store a document
/// backend.set("users", "user-1", &json!({"name": "Alice"})).await.unwrap();
///
/// // Retrieve it
/// let user: Option<serde_json::Value> = backend.get("users", "user-1").await.unwrap();
/// assert!(user.is_some());
/// # });
/// ```
#[derive(Debug)]
pub struct InMemoryBackend {
    /// The data store.
    data: Arc<RwLock<DataStore>>,
    /// Lock key → Expiry time
    locks: Arc<RwLock<HashMap<String, Instant>>>,
}

impl InMemoryBackend {
    /// Create a new empty in-memory backend.
    pub fn new() -> Self {
        Self {
            data: Arc::new(RwLock::new(HashMap::new())),
            locks: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Clean up expired locks.
    async fn cleanup_expired_locks(&self) {
        let mut locks = self.locks.write().await;
        let now = Instant::now();
        locks.retain(|_, expiry| *expiry > now);
    }
}

impl Default for InMemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for InMemoryBackend {
    fn clone(&self) -> Self {
        Self {
            data: Arc::clone(&self.data),
            locks: Arc::clone(&self.locks),
        }
    }
}

#[async_trait]
impl StorageBackend for InMemoryBackend {
    async fn transaction<F, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: for<'a> FnOnce(
                Transaction<'a>,
            ) -> crate::storage::BoxFuture<'a, Result<T, StorageError>>
            + Send,
        T: Send,
    {
        // Acquire write lock for the duration of the transaction
        let mut data = self.data.write().await;

        // Create transaction ops with mutable reference to data
        let ops = InMemoryTransactionOps { data: &mut data };
        let tx = Transaction::new(Box::new(ops));

        // Execute the transaction closure
        f(tx).await
    }

    async fn lock(&self, key: &str, ttl: Duration) -> Result<LockGuard, StorageError> {
        // Clean up expired locks first
        self.cleanup_expired_locks().await;

        let expiry = Instant::now() + ttl;

        loop {
            {
                let mut locks = self.locks.write().await;
                let now = Instant::now();

                // Check if lock exists and is still valid
                if let Some(existing_expiry) = locks.get(key) {
                    if *existing_expiry > now {
                        // Lock is held, wait and retry
                        drop(locks);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                }

                // Acquire the lock
                locks.insert(key.to_string(), expiry);
            }

            // Create release channel
            let (release_tx, release_rx) = oneshot::channel();
            let guard = LockGuard::new(key.to_string(), release_tx);

            // Spawn task to release lock when guard is dropped
            let locks = Arc::clone(&self.locks);
            let key = key.to_string();
            tokio::spawn(async move {
                let _ = release_rx.await;
                let mut locks = locks.write().await;
                locks.remove(&key);
            });

            return Ok(guard);
        }
    }

    async fn try_lock(&self, key: &str, ttl: Duration) -> Result<Option<LockGuard>, StorageError> {
        // Clean up expired locks first
        self.cleanup_expired_locks().await;

        let expiry = Instant::now() + ttl;

        {
            let mut locks = self.locks.write().await;
            let now = Instant::now();

            // Check if lock exists and is still valid
            if let Some(existing_expiry) = locks.get(key) {
                if *existing_expiry > now {
                    // Lock is held by someone else
                    return Ok(None);
                }
            }

            // Acquire the lock
            locks.insert(key.to_string(), expiry);
        }

        // Create release channel
        let (release_tx, release_rx) = oneshot::channel();
        let guard = LockGuard::new(key.to_string(), release_tx);

        // Spawn task to release lock when guard is dropped
        let locks = Arc::clone(&self.locks);
        let key = key.to_string();
        tokio::spawn(async move {
            let _ = release_rx.await;
            let mut locks = locks.write().await;
            locks.remove(&key);
        });

        Ok(Some(guard))
    }

    async fn get<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        let data = self.data.read().await;

        let Some(collection_data) = data.get(collection) else {
            return Ok(None);
        };

        let Some(bytes) = collection_data.get(key) else {
            return Ok(None);
        };

        let value = serde_json::from_slice(bytes)?;
        Ok(Some(value))
    }

    async fn set<T: Serialize + Send + Sync>(
        &self,
        collection: &str,
        key: &str,
        value: &T,
    ) -> Result<(), StorageError> {
        let bytes = serde_json::to_vec(value)?;
        let mut data = self.data.write().await;

        data.entry(collection.to_string())
            .or_default()
            .insert(key.to_string(), bytes);

        Ok(())
    }

    async fn delete(&self, collection: &str, key: &str) -> Result<bool, StorageError> {
        let mut data = self.data.write().await;

        let Some(collection_data) = data.get_mut(collection) else {
            return Ok(false);
        };

        Ok(collection_data.remove(key).is_some())
    }

    async fn query<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<T>, StorageError> {
        let data = self.data.read().await;

        let Some(collection_data) = data.get(collection) else {
            return Ok(Vec::new());
        };

        let mut results = Vec::new();
        for bytes in collection_data.values() {
            let value: Value = serde_json::from_slice(bytes)?;
            if matches_filter(&value, filter) {
                let typed: T = serde_json::from_value(value)?;
                results.push(typed);
            }
        }

        Ok(results)
    }

    async fn keys(&self, collection: &str, filter: &Filter) -> Result<Vec<String>, StorageError> {
        let data = self.data.read().await;

        let Some(collection_data) = data.get(collection) else {
            return Ok(Vec::new());
        };

        let mut keys = Vec::new();
        for (key, bytes) in collection_data {
            let value: Value = serde_json::from_slice(bytes)?;
            if matches_filter(&value, filter) {
                keys.push(key.clone());
            }
        }

        Ok(keys)
    }

    async fn count(&self, collection: &str, filter: &Filter) -> Result<u64, StorageError> {
        let data = self.data.read().await;

        let Some(collection_data) = data.get(collection) else {
            return Ok(0);
        };

        let mut count = 0u64;
        for bytes in collection_data.values() {
            let value: Value = serde_json::from_slice(bytes)?;
            if matches_filter(&value, filter) {
                count += 1;
            }
        }

        Ok(count)
    }
}

/// Transaction operations for in-memory backend.
struct InMemoryTransactionOps<'a> {
    data: &'a mut HashMap<String, HashMap<String, Vec<u8>>>,
}

#[async_trait]
impl TransactionOps for InMemoryTransactionOps<'_> {
    async fn get_raw(
        &mut self,
        collection: &str,
        key: &str,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let Some(collection_data) = self.data.get(collection) else {
            return Ok(None);
        };

        Ok(collection_data.get(key).cloned())
    }

    async fn set_raw(
        &mut self,
        collection: &str,
        key: &str,
        value: &[u8],
    ) -> Result<(), StorageError> {
        self.data
            .entry(collection.to_string())
            .or_default()
            .insert(key.to_string(), value.to_vec());

        Ok(())
    }

    async fn delete(&mut self, collection: &str, key: &str) -> Result<bool, StorageError> {
        let Some(collection_data) = self.data.get_mut(collection) else {
            return Ok(false);
        };

        Ok(collection_data.remove(key).is_some())
    }

    async fn query_raw(
        &mut self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        let Some(collection_data) = self.data.get(collection) else {
            return Ok(Vec::new());
        };

        let mut results = Vec::new();
        for bytes in collection_data.values() {
            let value: Value = serde_json::from_slice(bytes)?;
            if matches_filter(&value, filter) {
                results.push(bytes.clone());
            }
        }

        Ok(results)
    }

    async fn keys(
        &mut self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<String>, StorageError> {
        let Some(collection_data) = self.data.get(collection) else {
            return Ok(Vec::new());
        };

        let mut keys = Vec::new();
        for (key, bytes) in collection_data.iter() {
            let value: Value = serde_json::from_slice(bytes)?;
            if matches_filter(&value, filter) {
                keys.push(key.clone());
            }
        }

        Ok(keys)
    }

    async fn count(&mut self, collection: &str, filter: &Filter) -> Result<u64, StorageError> {
        let Some(collection_data) = self.data.get(collection) else {
            return Ok(0);
        };

        let mut count = 0u64;
        for bytes in collection_data.values() {
            let value: Value = serde_json::from_slice(bytes)?;
            if matches_filter(&value, filter) {
                count += 1;
            }
        }

        Ok(count)
    }
}

/// Check if a JSON value matches a filter.
fn matches_filter(value: &Value, filter: &Filter) -> bool {
    match filter {
        Filter::All => true,

        Filter::Eq(field, expected) => get_field(value, field)
            .map(|v| v == expected)
            .unwrap_or(false),

        Filter::Ne(field, expected) => get_field(value, field)
            .map(|v| v != expected)
            .unwrap_or(true),

        Filter::In(field, values) => get_field(value, field)
            .map(|v| values.contains(v))
            .unwrap_or(false),

        Filter::NotIn(field, values) => get_field(value, field)
            .map(|v| !values.contains(v))
            .unwrap_or(true),

        Filter::Gt(field, threshold) => get_field(value, field)
            .map(|v| compare_values(v, threshold) == Some(std::cmp::Ordering::Greater))
            .unwrap_or(false),

        Filter::Gte(field, threshold) => get_field(value, field)
            .map(|v| {
                matches!(
                    compare_values(v, threshold),
                    Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                )
            })
            .unwrap_or(false),

        Filter::Lt(field, threshold) => get_field(value, field)
            .map(|v| compare_values(v, threshold) == Some(std::cmp::Ordering::Less))
            .unwrap_or(false),

        Filter::Lte(field, threshold) => get_field(value, field)
            .map(|v| {
                matches!(
                    compare_values(v, threshold),
                    Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                )
            })
            .unwrap_or(false),

        Filter::And(filters) => filters.iter().all(|f| matches_filter(value, f)),

        Filter::Or(filters) => filters.iter().any(|f| matches_filter(value, f)),

        Filter::Not(inner) => !matches_filter(value, inner),
    }
}

/// Get a field from a JSON value, supporting dot notation for nested fields.
fn get_field<'a>(value: &'a Value, field: &str) -> Option<&'a Value> {
    let mut current = value;

    for part in field.split('.') {
        match current {
            Value::Object(map) => {
                current = map.get(part)?;
            }
            _ => return None,
        }
    }

    Some(current)
}

/// Compare two JSON values.
fn compare_values(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => {
            let a = a.as_f64()?;
            let b = b.as_f64()?;
            a.partial_cmp(&b)
        }
        (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn test_get_set() {
        let backend = InMemoryBackend::new();

        backend
            .set("users", "user-1", &json!({"name": "Alice", "age": 30}))
            .await
            .unwrap();

        let user: Option<Value> = backend.get("users", "user-1").await.unwrap();
        assert_eq!(user, Some(json!({"name": "Alice", "age": 30})));
    }

    #[tokio::test]
    async fn test_get_nonexistent() {
        let backend = InMemoryBackend::new();

        let result: Option<Value> = backend.get("users", "nonexistent").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_get_nonexistent_collection() {
        let backend = InMemoryBackend::new();

        let result: Option<Value> = backend.get("nonexistent", "key").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_delete() {
        let backend = InMemoryBackend::new();

        backend
            .set("users", "user-1", &json!({"name": "Alice"}))
            .await
            .unwrap();

        let deleted = backend.delete("users", "user-1").await.unwrap();
        assert!(deleted);

        let deleted_again = backend.delete("users", "user-1").await.unwrap();
        assert!(!deleted_again);

        let result: Option<Value> = backend.get("users", "user-1").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_delete_nonexistent() {
        let backend = InMemoryBackend::new();

        let deleted = backend.delete("users", "nonexistent").await.unwrap();
        assert!(!deleted);
    }

    #[tokio::test]
    async fn test_query_all() {
        let backend = InMemoryBackend::new();

        backend
            .set("users", "user-1", &json!({"name": "Alice"}))
            .await
            .unwrap();
        backend
            .set("users", "user-2", &json!({"name": "Bob"}))
            .await
            .unwrap();

        let users: Vec<Value> = backend.query("users", &Filter::All).await.unwrap();
        assert_eq!(users.len(), 2);
    }

    #[tokio::test]
    async fn test_query_eq() {
        let backend = InMemoryBackend::new();

        backend
            .set("tasks", "task-1", &json!({"status": "pending"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-2", &json!({"status": "completed"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-3", &json!({"status": "pending"}))
            .await
            .unwrap();

        let pending: Vec<Value> = backend
            .query("tasks", &Filter::eq("status", "pending"))
            .await
            .unwrap();
        assert_eq!(pending.len(), 2);
    }

    #[tokio::test]
    async fn test_query_gt() {
        let backend = InMemoryBackend::new();

        backend
            .set("tasks", "task-1", &json!({"priority": 1}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-2", &json!({"priority": 5}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-3", &json!({"priority": 10}))
            .await
            .unwrap();

        let high_priority: Vec<Value> = backend
            .query("tasks", &Filter::gt("priority", 3))
            .await
            .unwrap();
        assert_eq!(high_priority.len(), 2);
    }

    #[tokio::test]
    async fn test_query_and() {
        let backend = InMemoryBackend::new();

        backend
            .set(
                "tasks",
                "task-1",
                &json!({"status": "pending", "priority": 1}),
            )
            .await
            .unwrap();
        backend
            .set(
                "tasks",
                "task-2",
                &json!({"status": "pending", "priority": 10}),
            )
            .await
            .unwrap();
        backend
            .set(
                "tasks",
                "task-3",
                &json!({"status": "completed", "priority": 10}),
            )
            .await
            .unwrap();

        let filter = Filter::and(vec![
            Filter::eq("status", "pending"),
            Filter::gt("priority", 5),
        ]);

        let results: Vec<Value> = backend.query("tasks", &filter).await.unwrap();
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn test_query_or() {
        let backend = InMemoryBackend::new();

        backend
            .set("tasks", "task-1", &json!({"status": "pending"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-2", &json!({"status": "running"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-3", &json!({"status": "completed"}))
            .await
            .unwrap();

        let filter = Filter::or(vec![
            Filter::eq("status", "pending"),
            Filter::eq("status", "running"),
        ]);

        let results: Vec<Value> = backend.query("tasks", &filter).await.unwrap();
        assert_eq!(results.len(), 2);
    }

    #[tokio::test]
    async fn test_query_in() {
        let backend = InMemoryBackend::new();

        backend
            .set("tasks", "task-1", &json!({"status": "pending"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-2", &json!({"status": "running"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-3", &json!({"status": "completed"}))
            .await
            .unwrap();

        let filter = Filter::in_values("status", vec![json!("pending"), json!("running")]);

        let results: Vec<Value> = backend.query("tasks", &filter).await.unwrap();
        assert_eq!(results.len(), 2);
    }

    #[tokio::test]
    async fn test_query_nested_field() {
        let backend = InMemoryBackend::new();

        backend
            .set("users", "user-1", &json!({"profile": {"city": "New York"}}))
            .await
            .unwrap();
        backend
            .set(
                "users",
                "user-2",
                &json!({"profile": {"city": "Los Angeles"}}),
            )
            .await
            .unwrap();

        let results: Vec<Value> = backend
            .query("users", &Filter::eq("profile.city", "New York"))
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn test_keys() {
        let backend = InMemoryBackend::new();

        backend
            .set("tasks", "task-1", &json!({"status": "pending"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-2", &json!({"status": "completed"}))
            .await
            .unwrap();

        let mut keys = backend
            .keys("tasks", &Filter::eq("status", "pending"))
            .await
            .unwrap();
        keys.sort();
        assert_eq!(keys, vec!["task-1"]);
    }

    #[tokio::test]
    async fn test_count() {
        let backend = InMemoryBackend::new();

        backend
            .set("tasks", "task-1", &json!({"status": "pending"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-2", &json!({"status": "pending"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-3", &json!({"status": "completed"}))
            .await
            .unwrap();

        let count = backend
            .count("tasks", &Filter::eq("status", "pending"))
            .await
            .unwrap();
        assert_eq!(count, 2);
    }

    #[tokio::test]
    async fn test_transaction() {
        let backend = InMemoryBackend::new();

        backend
            .transaction(|mut tx| {
                Box::pin(async move {
                    tx.set("accounts", "acc-1", &json!({"balance": 100}))
                        .await?;
                    tx.set("accounts", "acc-2", &json!({"balance": 200}))
                        .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        let acc1: Option<Value> = backend.get("accounts", "acc-1").await.unwrap();
        let acc2: Option<Value> = backend.get("accounts", "acc-2").await.unwrap();

        assert_eq!(acc1, Some(json!({"balance": 100})));
        assert_eq!(acc2, Some(json!({"balance": 200})));
    }

    #[tokio::test]
    async fn test_transaction_with_return_value() {
        let backend = InMemoryBackend::new();

        backend
            .set("counters", "count", &json!({"value": 10}))
            .await
            .unwrap();

        let new_value: i64 = backend
            .transaction(|mut tx| {
                Box::pin(async move {
                    let counter: Value = tx
                        .get("counters", "count")
                        .await?
                        .ok_or_else(|| StorageError::not_found("counters", "count"))?;

                    let current = counter["value"].as_i64().unwrap();
                    let new_value = current + 1;

                    tx.set("counters", "count", &json!({"value": new_value}))
                        .await?;

                    Ok(new_value)
                })
            })
            .await
            .unwrap();

        assert_eq!(new_value, 11);
    }

    #[tokio::test]
    async fn test_try_lock_success() {
        let backend = InMemoryBackend::new();

        let guard = backend
            .try_lock("resource-1", Duration::from_secs(10))
            .await
            .unwrap();
        assert!(guard.is_some());

        let guard = guard.unwrap();
        assert!(guard.is_held());
    }

    #[tokio::test]
    async fn test_try_lock_already_held() {
        let backend = InMemoryBackend::new();

        let _guard1 = backend
            .try_lock("resource-1", Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();

        let guard2 = backend
            .try_lock("resource-1", Duration::from_secs(10))
            .await
            .unwrap();
        assert!(guard2.is_none());
    }

    #[tokio::test]
    async fn test_lock_release_on_drop() {
        let backend = InMemoryBackend::new();

        {
            let _guard = backend
                .try_lock("resource-1", Duration::from_secs(10))
                .await
                .unwrap()
                .unwrap();
            // Guard is held
        }

        // Give the release task time to run
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Should be able to acquire again
        let guard = backend
            .try_lock("resource-1", Duration::from_secs(10))
            .await
            .unwrap();
        assert!(guard.is_some());
    }

    #[tokio::test]
    async fn test_lock_ttl_expiry() {
        let backend = InMemoryBackend::new();

        // Acquire lock with short TTL
        let _guard = backend
            .try_lock("resource-1", Duration::from_millis(50))
            .await
            .unwrap()
            .unwrap();

        // Forget the guard (simulates crash without release)
        std::mem::forget(_guard);

        // Wait for TTL to expire
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Should be able to acquire again due to TTL expiry
        let guard = backend
            .try_lock("resource-1", Duration::from_secs(10))
            .await
            .unwrap();
        assert!(guard.is_some());
    }

    #[tokio::test]
    async fn test_lock_blocking() {
        let backend = InMemoryBackend::new();
        let backend2 = backend.clone();

        // Acquire lock
        let guard = backend
            .lock("resource-1", Duration::from_secs(10))
            .await
            .unwrap();

        // Spawn task that will try to acquire the same lock
        let handle = tokio::spawn(async move {
            let start = Instant::now();
            let _guard = backend2
                .lock("resource-1", Duration::from_secs(10))
                .await
                .unwrap();
            start.elapsed()
        });

        // Wait a bit then release
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(guard);

        // The spawned task should have waited
        let elapsed = handle.await.unwrap();
        assert!(elapsed >= Duration::from_millis(50));
    }

    #[tokio::test]
    async fn test_clone_shares_data() {
        let backend1 = InMemoryBackend::new();
        let backend2 = backend1.clone();

        backend1
            .set("test", "key", &json!({"value": 1}))
            .await
            .unwrap();

        let result: Option<Value> = backend2.get("test", "key").await.unwrap();
        assert_eq!(result, Some(json!({"value": 1})));
    }

    #[tokio::test]
    async fn test_filter_not() {
        let backend = InMemoryBackend::new();

        backend
            .set("tasks", "task-1", &json!({"status": "pending"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-2", &json!({"status": "completed"}))
            .await
            .unwrap();

        let filter = Filter::negate(Filter::eq("status", "completed"));
        let results: Vec<Value> = backend.query("tasks", &filter).await.unwrap();
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn test_filter_ne() {
        let backend = InMemoryBackend::new();

        backend
            .set("tasks", "task-1", &json!({"status": "pending"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-2", &json!({"status": "completed"}))
            .await
            .unwrap();

        let results: Vec<Value> = backend
            .query("tasks", &Filter::ne("status", "completed"))
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
    }

    #[tokio::test]
    async fn test_filter_not_in() {
        let backend = InMemoryBackend::new();

        backend
            .set("tasks", "task-1", &json!({"status": "pending"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-2", &json!({"status": "running"}))
            .await
            .unwrap();
        backend
            .set("tasks", "task-3", &json!({"status": "completed"}))
            .await
            .unwrap();

        let filter = Filter::not_in("status", vec![json!("completed"), json!("failed")]);
        let results: Vec<Value> = backend.query("tasks", &filter).await.unwrap();
        assert_eq!(results.len(), 2);
    }

    #[tokio::test]
    async fn test_filter_lte_gte() {
        let backend = InMemoryBackend::new();

        backend
            .set("items", "item-1", &json!({"value": 1}))
            .await
            .unwrap();
        backend
            .set("items", "item-2", &json!({"value": 5}))
            .await
            .unwrap();
        backend
            .set("items", "item-3", &json!({"value": 10}))
            .await
            .unwrap();

        // GTE
        let results: Vec<Value> = backend
            .query("items", &Filter::gte("value", 5))
            .await
            .unwrap();
        assert_eq!(results.len(), 2);

        // LTE
        let results: Vec<Value> = backend
            .query("items", &Filter::lte("value", 5))
            .await
            .unwrap();
        assert_eq!(results.len(), 2);

        // LT
        let results: Vec<Value> = backend
            .query("items", &Filter::lt("value", 5))
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
    }

    #[test]
    fn test_backend_is_send_sync() {
        fn assert_send_sync<T: Send + Sync + 'static>() {}
        assert_send_sync::<InMemoryBackend>();
    }
}
