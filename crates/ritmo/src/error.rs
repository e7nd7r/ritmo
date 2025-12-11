//! Error types for the orchestrator.

use std::convert::Infallible;
use thiserror::Error;

/// Error returned by task execution.
///
/// Tasks can fail in two ways:
/// - **Retryable**: Transient failures that may succeed on retry (e.g., network timeout)
/// - **Fatal**: Permanent failures that should not be retried (e.g., invalid input)
#[derive(Debug, Error)]
pub enum TaskError {
    /// A retryable error - the task may succeed if retried.
    ///
    /// Use this for transient failures like network timeouts, rate limits,
    /// or temporary service unavailability.
    #[error("retryable error: {message}")]
    Retryable {
        /// Human-readable error message.
        message: String,
        /// Optional underlying error source.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// A fatal error - the task should not be retried.
    ///
    /// Use this for permanent failures like validation errors, missing
    /// resources that won't appear on retry, or business logic violations.
    #[error("fatal error: {message}")]
    Fatal {
        /// Human-readable error message.
        message: String,
        /// Optional underlying error source.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
}

impl TaskError {
    /// Create a retryable error with the given message.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::TaskError;
    ///
    /// let err = TaskError::retryable("connection timed out");
    /// assert!(err.is_retryable());
    /// ```
    pub fn retryable(message: impl Into<String>) -> Self {
        Self::Retryable {
            message: message.into(),
            source: None,
        }
    }

    /// Create a retryable error with a source error.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::TaskError;
    /// use std::io;
    ///
    /// let io_err = io::Error::new(io::ErrorKind::TimedOut, "connection timed out");
    /// let err = TaskError::retryable_with_source("network failure", io_err);
    /// assert!(err.is_retryable());
    /// ```
    pub fn retryable_with_source(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Retryable {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Create a fatal error with the given message.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::TaskError;
    ///
    /// let err = TaskError::fatal("invalid tenant ID");
    /// assert!(!err.is_retryable());
    /// ```
    pub fn fatal(message: impl Into<String>) -> Self {
        Self::Fatal {
            message: message.into(),
            source: None,
        }
    }

    /// Create a fatal error with a source error.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::TaskError;
    /// use std::io;
    ///
    /// let io_err = io::Error::new(io::ErrorKind::NotFound, "file not found");
    /// let err = TaskError::fatal_with_source("config missing", io_err);
    /// assert!(!err.is_retryable());
    /// ```
    pub fn fatal_with_source(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Fatal {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Check if this error is retryable.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Retryable { .. })
    }

    /// Check if this error is fatal.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Self::Fatal { .. })
    }

    /// Get the error message.
    pub fn message(&self) -> &str {
        match self {
            Self::Retryable { message, .. } => message,
            Self::Fatal { message, .. } => message,
        }
    }
}

/// Convert `Infallible` to `TaskError`.
///
/// This implementation exists to support extractors that can never fail
/// (e.g., `Dep<T>` when state implements `AsRef<T>`). Since `Infallible`
/// can never be constructed, this conversion is never actually called.
impl From<Infallible> for TaskError {
    fn from(infallible: Infallible) -> Self {
        match infallible {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error;

    #[test]
    fn test_retryable_error() {
        let err = TaskError::retryable("connection failed");
        assert!(err.is_retryable());
        assert!(!err.is_fatal());
        assert_eq!(err.message(), "connection failed");
        assert_eq!(format!("{}", err), "retryable error: connection failed");
    }

    #[test]
    fn test_fatal_error() {
        let err = TaskError::fatal("invalid input");
        assert!(!err.is_retryable());
        assert!(err.is_fatal());
        assert_eq!(err.message(), "invalid input");
        assert_eq!(format!("{}", err), "fatal error: invalid input");
    }

    #[test]
    fn test_retryable_with_source() {
        let source = std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out");
        let err = TaskError::retryable_with_source("network error", source);
        assert!(err.is_retryable());
        assert!(err.source().is_some());
    }

    #[test]
    fn test_fatal_with_source() {
        let source = std::io::Error::new(std::io::ErrorKind::NotFound, "not found");
        let err = TaskError::fatal_with_source("resource missing", source);
        assert!(err.is_fatal());
        assert!(err.source().is_some());
    }
}
