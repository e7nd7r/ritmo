//! Error types for storage operations.

use std::time::Duration;
use thiserror::Error;

/// Error type for storage backend operations.
///
/// Storage errors are categorized by their nature:
/// - **Connection**: Failed to connect to the backend
/// - **Transaction**: Transaction commit/rollback failed
/// - **Lock**: Lock acquisition/release failed
/// - **Serialization**: JSON serialization/deserialization failed
/// - **NotFound**: Requested document does not exist
/// - **Backend**: Backend-specific error (e.g., SQL error, Redis error)
#[derive(Debug, Error)]
pub enum StorageError {
    /// Failed to connect to the storage backend.
    #[error("connection failed: {0}")]
    Connection(String),

    /// Transaction operation failed.
    #[error("transaction failed: {0}")]
    Transaction(String),

    /// Lock acquisition failed.
    #[error("lock acquisition failed: {0}")]
    LockFailed(String),

    /// Lock acquisition timed out.
    #[error("lock timeout after {0:?}")]
    LockTimeout(Duration),

    /// Serialization or deserialization error.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Requested document was not found.
    #[error("document not found: {collection}/{key}")]
    NotFound {
        /// Collection name where the document was expected.
        collection: String,
        /// Key that was not found.
        key: String,
    },

    /// Backend-specific error.
    #[error("backend error: {0}")]
    Backend(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl StorageError {
    /// Create a connection error.
    pub fn connection(message: impl Into<String>) -> Self {
        Self::Connection(message.into())
    }

    /// Create a transaction error.
    pub fn transaction(message: impl Into<String>) -> Self {
        Self::Transaction(message.into())
    }

    /// Create a lock failed error.
    pub fn lock_failed(message: impl Into<String>) -> Self {
        Self::LockFailed(message.into())
    }

    /// Create a lock timeout error.
    pub fn lock_timeout(duration: Duration) -> Self {
        Self::LockTimeout(duration)
    }

    /// Create a not found error.
    pub fn not_found(collection: impl Into<String>, key: impl Into<String>) -> Self {
        Self::NotFound {
            collection: collection.into(),
            key: key.into(),
        }
    }

    /// Create a backend error from any error type.
    pub fn backend(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Backend(Box::new(error))
    }

    /// Check if this is a connection error.
    pub fn is_connection(&self) -> bool {
        matches!(self, Self::Connection(_))
    }

    /// Check if this is a transaction error.
    pub fn is_transaction(&self) -> bool {
        matches!(self, Self::Transaction(_))
    }

    /// Check if this is a lock-related error.
    pub fn is_lock_error(&self) -> bool {
        matches!(self, Self::LockFailed(_) | Self::LockTimeout(_))
    }

    /// Check if this is a not found error.
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound { .. })
    }

    /// Check if this error is potentially retryable.
    ///
    /// Connection and lock timeout errors are typically retryable.
    /// Serialization and not found errors are typically not.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Connection(_) | Self::LockTimeout(_) | Self::Transaction(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_connection_error() {
        let err = StorageError::connection("failed to connect");
        assert!(err.is_connection());
        assert!(err.is_retryable());
        assert_eq!(format!("{}", err), "connection failed: failed to connect");
    }

    #[test]
    fn test_transaction_error() {
        let err = StorageError::transaction("commit failed");
        assert!(err.is_transaction());
        assert!(err.is_retryable());
        assert_eq!(format!("{}", err), "transaction failed: commit failed");
    }

    #[test]
    fn test_lock_failed_error() {
        let err = StorageError::lock_failed("already held");
        assert!(err.is_lock_error());
        assert!(!err.is_retryable()); // LockFailed is not retryable
        assert_eq!(format!("{}", err), "lock acquisition failed: already held");
    }

    #[test]
    fn test_lock_timeout_error() {
        let err = StorageError::lock_timeout(Duration::from_secs(30));
        assert!(err.is_lock_error());
        assert!(err.is_retryable());
        assert_eq!(format!("{}", err), "lock timeout after 30s");
    }

    #[test]
    fn test_not_found_error() {
        let err = StorageError::not_found("tasks", "task-123");
        assert!(err.is_not_found());
        assert!(!err.is_retryable());
        assert_eq!(format!("{}", err), "document not found: tasks/task-123");
    }

    #[test]
    fn test_serialization_error() {
        let json_err = serde_json::from_str::<serde_json::Value>("invalid").unwrap_err();
        let err = StorageError::from(json_err);
        assert!(!err.is_retryable());
    }

    #[test]
    fn test_backend_error() {
        let io_err = std::io::Error::other("disk full");
        let err = StorageError::backend(io_err);
        assert!(matches!(err, StorageError::Backend(_)));
    }
}
