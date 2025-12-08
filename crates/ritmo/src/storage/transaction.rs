//! Transaction handle for atomic operations.
//!
//! Transactions provide atomic, isolated operations across multiple documents.
//! The scoped pattern ensures transactions are always committed or rolled back.

use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};

use super::error::StorageError;
use super::filter::Filter;

/// Transaction handle for atomic operations.
///
/// All operations through this handle are part of the same transaction.
/// The transaction commits when the closure returns `Ok`, rolls back on `Err`.
///
/// # Example
///
/// ```ignore
/// backend.transaction(|mut tx| async move {
///     // Read current balance
///     let account: Account = tx.get("accounts", "acc-1").await?
///         .ok_or_else(|| StorageError::not_found("accounts", "acc-1"))?;
///
///     // Update balance
///     let updated = Account { balance: account.balance + 100, ..account };
///     tx.set("accounts", "acc-1", &updated).await?;
///
///     Ok(())
/// }).await?;
/// ```
pub struct Transaction<'a> {
    /// The inner transaction operations implementation.
    inner: Box<dyn TransactionOps + Send + 'a>,
}

impl<'a> Transaction<'a> {
    /// Create a new transaction handle.
    ///
    /// This is typically called by backend implementations, not by users.
    pub fn new(inner: Box<dyn TransactionOps + Send + 'a>) -> Self {
        Self { inner }
    }

    /// Get a document within the transaction.
    ///
    /// Returns `None` if the document doesn't exist.
    pub async fn get<T: DeserializeOwned + Send>(
        &mut self,
        collection: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        match self.inner.get_raw(collection, key).await? {
            Some(bytes) => {
                let value = serde_json::from_slice(&bytes)?;
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }

    /// Set a document within the transaction.
    ///
    /// Creates the document if it doesn't exist, updates it if it does.
    pub async fn set<T: Serialize + Send + Sync>(
        &mut self,
        collection: &str,
        key: &str,
        value: &T,
    ) -> Result<(), StorageError> {
        let bytes = serde_json::to_vec(value)?;
        self.inner.set_raw(collection, key, &bytes).await
    }

    /// Delete a document within the transaction.
    ///
    /// Returns `true` if the document existed and was deleted.
    pub async fn delete(&mut self, collection: &str, key: &str) -> Result<bool, StorageError> {
        self.inner.delete(collection, key).await
    }

    /// Query documents within the transaction.
    ///
    /// This sees uncommitted changes from the current transaction.
    pub async fn query<T: DeserializeOwned + Send>(
        &mut self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<T>, StorageError> {
        let raw_results = self.inner.query_raw(collection, filter).await?;
        raw_results
            .into_iter()
            .map(|bytes| serde_json::from_slice(&bytes).map_err(StorageError::from))
            .collect()
    }

    /// Check if a document exists within the transaction.
    pub async fn exists(&mut self, collection: &str, key: &str) -> Result<bool, StorageError> {
        self.inner.exists(collection, key).await
    }

    /// List keys matching a filter within the transaction.
    ///
    /// Returns the keys of documents that match the filter.
    pub async fn keys(
        &mut self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<String>, StorageError> {
        self.inner.keys(collection, filter).await
    }

    /// Count documents matching a filter within the transaction.
    pub async fn count(&mut self, collection: &str, filter: &Filter) -> Result<u64, StorageError> {
        self.inner.count(collection, filter).await
    }
}

/// Internal trait for transaction implementations.
///
/// Backend implementations provide this trait to handle raw bytes.
/// The `Transaction` wrapper handles serialization/deserialization.
#[async_trait]
pub trait TransactionOps: Send {
    /// Get raw bytes for a document.
    async fn get_raw(
        &mut self,
        collection: &str,
        key: &str,
    ) -> Result<Option<Vec<u8>>, StorageError>;

    /// Set raw bytes for a document.
    async fn set_raw(
        &mut self,
        collection: &str,
        key: &str,
        value: &[u8],
    ) -> Result<(), StorageError>;

    /// Delete a document.
    async fn delete(&mut self, collection: &str, key: &str) -> Result<bool, StorageError>;

    /// Query raw bytes for documents matching a filter.
    async fn query_raw(
        &mut self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<Vec<u8>>, StorageError>;

    /// Check if a document exists.
    async fn exists(&mut self, collection: &str, key: &str) -> Result<bool, StorageError> {
        Ok(self.get_raw(collection, key).await?.is_some())
    }

    /// List keys matching a filter.
    async fn keys(
        &mut self,
        collection: &str,
        filter: &Filter,
    ) -> Result<Vec<String>, StorageError>;

    /// Count documents matching a filter.
    async fn count(&mut self, collection: &str, filter: &Filter) -> Result<u64, StorageError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    // Mock implementation for testing
    struct MockTransactionOps {
        data: std::collections::HashMap<(String, String), Vec<u8>>,
    }

    #[async_trait]
    impl TransactionOps for MockTransactionOps {
        async fn get_raw(
            &mut self,
            collection: &str,
            key: &str,
        ) -> Result<Option<Vec<u8>>, StorageError> {
            Ok(self
                .data
                .get(&(collection.to_string(), key.to_string()))
                .cloned())
        }

        async fn set_raw(
            &mut self,
            collection: &str,
            key: &str,
            value: &[u8],
        ) -> Result<(), StorageError> {
            self.data
                .insert((collection.to_string(), key.to_string()), value.to_vec());
            Ok(())
        }

        async fn delete(&mut self, collection: &str, key: &str) -> Result<bool, StorageError> {
            Ok(self
                .data
                .remove(&(collection.to_string(), key.to_string()))
                .is_some())
        }

        async fn query_raw(
            &mut self,
            collection: &str,
            _filter: &Filter,
        ) -> Result<Vec<Vec<u8>>, StorageError> {
            Ok(self
                .data
                .iter()
                .filter(|((c, _), _)| c == collection)
                .map(|(_, v)| v.clone())
                .collect())
        }

        async fn keys(
            &mut self,
            collection: &str,
            _filter: &Filter,
        ) -> Result<Vec<String>, StorageError> {
            Ok(self
                .data
                .keys()
                .filter(|(c, _)| c == collection)
                .map(|(_, k)| k.clone())
                .collect())
        }

        async fn count(&mut self, collection: &str, _filter: &Filter) -> Result<u64, StorageError> {
            Ok(self.data.keys().filter(|(c, _)| c == collection).count() as u64)
        }
    }

    #[tokio::test]
    async fn test_transaction_get_set() {
        let ops = MockTransactionOps {
            data: std::collections::HashMap::new(),
        };
        let mut tx = Transaction::new(Box::new(ops));

        // Set a value
        tx.set("test", "key1", &serde_json::json!({"value": 42}))
            .await
            .unwrap();

        // Get it back
        let result: Option<serde_json::Value> = tx.get("test", "key1").await.unwrap();
        assert_eq!(result, Some(serde_json::json!({"value": 42})));
    }

    #[tokio::test]
    async fn test_transaction_get_nonexistent() {
        let ops = MockTransactionOps {
            data: std::collections::HashMap::new(),
        };
        let mut tx = Transaction::new(Box::new(ops));

        let result: Option<serde_json::Value> = tx.get("test", "nonexistent").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_transaction_delete() {
        let ops = MockTransactionOps {
            data: std::collections::HashMap::new(),
        };
        let mut tx = Transaction::new(Box::new(ops));

        // Set a value
        tx.set("test", "key1", &serde_json::json!({"value": 42}))
            .await
            .unwrap();

        // Delete it
        let deleted = tx.delete("test", "key1").await.unwrap();
        assert!(deleted);

        // Verify it's gone
        let result: Option<serde_json::Value> = tx.get("test", "key1").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_transaction_exists() {
        let ops = MockTransactionOps {
            data: std::collections::HashMap::new(),
        };
        let mut tx = Transaction::new(Box::new(ops));

        assert!(!tx.exists("test", "key1").await.unwrap());

        tx.set("test", "key1", &serde_json::json!({"value": 42}))
            .await
            .unwrap();

        assert!(tx.exists("test", "key1").await.unwrap());
    }

    #[tokio::test]
    async fn test_transaction_keys() {
        let ops = MockTransactionOps {
            data: std::collections::HashMap::new(),
        };
        let mut tx = Transaction::new(Box::new(ops));

        // Initially empty
        let keys = tx.keys("test", &Filter::All).await.unwrap();
        assert!(keys.is_empty());

        // Add some documents
        tx.set("test", "key1", &serde_json::json!({"value": 1}))
            .await
            .unwrap();
        tx.set("test", "key2", &serde_json::json!({"value": 2}))
            .await
            .unwrap();
        tx.set("other", "key3", &serde_json::json!({"value": 3}))
            .await
            .unwrap();

        // Should only return keys from "test" collection
        let mut keys = tx.keys("test", &Filter::All).await.unwrap();
        keys.sort();
        assert_eq!(keys, vec!["key1", "key2"]);
    }

    #[tokio::test]
    async fn test_transaction_count() {
        let ops = MockTransactionOps {
            data: std::collections::HashMap::new(),
        };
        let mut tx = Transaction::new(Box::new(ops));

        // Initially zero
        assert_eq!(tx.count("test", &Filter::All).await.unwrap(), 0);

        // Add documents
        tx.set("test", "key1", &serde_json::json!({"value": 1}))
            .await
            .unwrap();
        tx.set("test", "key2", &serde_json::json!({"value": 2}))
            .await
            .unwrap();
        tx.set("other", "key3", &serde_json::json!({"value": 3}))
            .await
            .unwrap();

        // Count should only include "test" collection
        assert_eq!(tx.count("test", &Filter::All).await.unwrap(), 2);
        assert_eq!(tx.count("other", &Filter::All).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_transaction_query() {
        let ops = MockTransactionOps {
            data: std::collections::HashMap::new(),
        };
        let mut tx = Transaction::new(Box::new(ops));

        // Add documents
        tx.set("test", "key1", &serde_json::json!({"status": "pending"}))
            .await
            .unwrap();
        tx.set("test", "key2", &serde_json::json!({"status": "completed"}))
            .await
            .unwrap();

        // Query all (our mock doesn't filter, just returns all in collection)
        let results: Vec<serde_json::Value> = tx.query("test", &Filter::All).await.unwrap();
        assert_eq!(results.len(), 2);
    }
}
