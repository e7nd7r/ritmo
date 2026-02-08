//! Storage backend trait definition.
//!
//! The `StorageBackend` trait defines the interface for persistence backends.
//! It provides generic database primitives that orchestrator components use
//! for storing and retrieving data.
//!
//! **Key principle:** The storage backend knows nothing about DAGs, tasks, or
//! orchestration. It's a generic persistence layer with collections and keys.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};

use super::error::StorageError;
use super::filter::Filter;
use super::lock::LockGuard;
use super::transaction::Transaction;

/// A boxed future with an explicit lifetime, used for transaction closures.
///
/// This type alias ensures the future's lifetime is tied to the transaction's
/// borrowed data, preventing lifetime-related issues with async closures.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Abstract storage backend for persistence.
///
/// This trait provides generic database operations. The orchestrator components
/// define what data structures to persist using this API.
///
/// # Implementation Notes
///
/// Implementations must be `Send + Sync + 'static` to allow use across threads
/// and in async contexts. All methods use generic serialization via serde.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::storage::{StorageBackend, InMemoryBackend};
///
/// let backend = InMemoryBackend::new();
///
/// // Store a value
/// backend.set("tasks", "task-1", &json!({"status": "pending"})).await?;
///
/// // Retrieve it
/// let task: Option<serde_json::Value> = backend.get("tasks", "task-1").await?;
///
/// // Use transactions for atomic operations
/// backend.transaction(|mut tx| Box::pin(async move {
///     tx.set("tasks", "task-1", &json!({"status": "running"})).await?;
///     tx.set("tasks", "task-2", &json!({"status": "pending"})).await?;
///     Ok(())
/// })).await?;
/// ```
#[async_trait]
pub trait StorageBackend: Send + Sync + 'static {
    /// Execute operations within a transaction.
    ///
    /// The closure receives a `Transaction` handle for operations.
    /// - On `Ok(value)`: transaction commits, returns value
    /// - On `Err(e)`: transaction rolls back, returns error
    /// - On panic: transaction rolls back (best effort)
    ///
    /// # Example
    ///
    /// ```ignore
    /// backend.transaction(|mut tx| Box::pin(async move {
    ///     tx.set("accounts", "acc-1", &json!({"balance": 100})).await?;
    ///     tx.set("accounts", "acc-2", &json!({"balance": 200})).await?;
    ///     Ok(())
    /// })).await?;
    /// ```
    ///
    /// Note: The closure must return `Box::pin(async move { ... })` to properly
    /// tie the future's lifetime to the transaction.
    async fn transaction<F, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: for<'a> FnOnce(Transaction<'a>) -> BoxFuture<'a, Result<T, StorageError>> + Send,
        T: Send;

    /// Acquire a distributed lock.
    ///
    /// Returns a guard that releases the lock on drop.
    /// Blocks until the lock is acquired or the operation fails.
    ///
    /// # Arguments
    ///
    /// * `key` - Unique identifier for the lock
    /// * `ttl` - Time-to-live for the lock (auto-release safety)
    ///
    /// # Errors
    ///
    /// Returns `StorageError::LockFailed` if the lock cannot be acquired.
    async fn lock(&self, key: &str, ttl: Duration) -> Result<LockGuard, StorageError>;

    /// Try to acquire a lock without waiting.
    ///
    /// Returns `Some(guard)` if the lock was acquired, `None` if it's already held.
    async fn try_lock(&self, key: &str, ttl: Duration) -> Result<Option<LockGuard>, StorageError>;

    /// Get a document by collection and key.
    ///
    /// Returns `None` if the document doesn't exist.
    async fn get<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError>;

    /// Set a document (upsert).
    ///
    /// Creates the document if it doesn't exist, updates it if it does.
    async fn set<T: Serialize + Send + Sync>(
        &self,
        collection: &str,
        key: &str,
        value: &T,
    ) -> Result<(), StorageError>;

    /// Delete a document.
    ///
    /// Returns `true` if the document existed and was deleted, `false` if it didn't exist.
    async fn delete(&self, collection: &str, key: &str) -> Result<bool, StorageError>;

    /// Query documents with a filter.
    ///
    /// Returns all documents in the collection that match the filter.
    async fn query<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<T>, StorageError>;

    /// List keys matching a filter.
    ///
    /// Returns the keys of documents that match the filter, without loading their values.
    async fn keys(&self, collection: &str, filter: &Filter) -> Result<Vec<String>, StorageError>;

    /// Count documents matching a filter.
    async fn count(&self, collection: &str, filter: &Filter) -> Result<u64, StorageError>;

    /// Claim up to `limit` unowned or expired-lease documents from a collection.
    ///
    /// Sets `owner_id` and `lease_until` on claimed documents. Only documents
    /// matching the filter that have no owner (or an expired lease) are eligible.
    /// Results are ordered by creation time (oldest first).
    ///
    /// This is the foundation for distributed work distribution — multiple
    /// processes can call `claim` concurrently and each gets a disjoint set.
    async fn claim<T: DeserializeOwned + Send>(
        &self,
        collection: &str,
        filter: &Filter,
        owner_id: &str,
        limit: usize,
        lease_duration: Duration,
    ) -> Result<Vec<T>, StorageError>;

    /// Extend lease for all documents owned by this owner in a collection.
    ///
    /// Returns the number of leases renewed. Used as a heartbeat to prevent
    /// owned documents from being reclaimed by other processes.
    async fn renew(
        &self,
        collection: &str,
        owner_id: &str,
        lease_duration: Duration,
    ) -> Result<usize, StorageError>;

    /// Release ownership of a document (clear owner_id and lease_until).
    ///
    /// Called when a document reaches terminal state and no longer needs
    /// to be owned by any process.
    async fn release(&self, collection: &str, key: &str) -> Result<(), StorageError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    // Note: StorageBackend is NOT dyn-compatible due to generic methods.
    // We use static dispatch (impl StorageBackend or <B: StorageBackend>).

    // Test that bounds are correct
    fn _assert_send_sync<T: Send + Sync + 'static>() {}

    #[test]
    fn test_trait_bounds() {
        // This test just ensures the trait bounds compile correctly
        fn _use_backend<B: StorageBackend>(_b: B) {}
    }
}
