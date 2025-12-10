//! Trigger abstraction for DAG execution.
//!
//! Triggers transform external requests into DAG-ready output. They act as the
//! entry point for DAG executions, validating and enriching input before tasks run.
//!
//! # Overview
//!
//! A trigger receives external input (e.g., from an HTTP request, Kafka message, or
//! cron job) and produces output that becomes the initial payload for root tasks.
//!
//! ```text
//! External Request → Trigger::execute() → Output → Root Tasks
//! ```
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::{Trigger, TriggerContext, TriggerError};
//! use serde::{Deserialize, Serialize};
//! use uuid::Uuid;
//!
//! // External request from HTTP/Kafka/etc
//! #[derive(Deserialize)]
//! struct CreateAccountRequest {
//!     name: String,
//!     region: String,
//! }
//!
//! // Output fed to root tasks
//! #[derive(Serialize)]
//! struct CreateAccountOutput {
//!     account_id: Uuid,
//!     name: String,
//!     region: String,
//! }
//!
//! struct CreateAccountTrigger;
//!
//! #[async_trait::async_trait]
//! impl Trigger for CreateAccountTrigger {
//!     type Input = CreateAccountRequest;
//!     type Output = CreateAccountOutput;
//!
//!     async fn execute(
//!         input: Self::Input,
//!         _ctx: TriggerContext,
//!     ) -> Result<Self::Output, TriggerError> {
//!         // Validate and enrich the input
//!         if input.name.is_empty() {
//!             return Err(TriggerError::validation("name cannot be empty"));
//!         }
//!
//!         Ok(CreateAccountOutput {
//!             account_id: Uuid::now_v7(),
//!             name: input.name,
//!             region: input.region,
//!         })
//!     }
//! }
//! ```
//!
//! # Architecture
//!
//! Triggers are part of a larger dispatch architecture:
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────┐
//! │                     APPLICATION                          │
//! │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐   │
//! │  │ HTTP Handler │  │ Kafka Consumer│  │ Cron Job    │   │
//! │  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘   │
//! │         └────────────────┬┴─────────────────┘           │
//! │                          ▼                              │
//! │                   ┌──────────────┐                      │
//! │                   │  Dispatcher  │  ← Application       │
//! │                   └──────┬───────┘                      │
//! └──────────────────────────┼──────────────────────────────┘
//!                            │ TriggerEvent
//!                            ▼
//! ┌──────────────────────────────────────────────────────────┐
//! │                       SCHEDULER                           │
//! │                   ┌──────────────┐                        │
//! │                   │ Trigger::    │                        │
//! │                   │ execute()    │  ← Scheduler executes  │
//! │                   └──────┬───────┘                        │
//! │                          ▼                                │
//! │                   ┌──────────────┐                        │
//! │                   │  Root Tasks  │                        │
//! │                   └──────────────┘                        │
//! └──────────────────────────────────────────────────────────┘
//! ```

use serde::de::DeserializeOwned;
use serde::Serialize;
use thiserror::Error;
use uuid::Uuid;

/// Context provided to triggers during execution.
///
/// Contains metadata about the execution environment that triggers
/// may need for validation, logging, or enrichment.
#[derive(Debug, Clone)]
pub struct TriggerContext {
    /// Unique identifier for this execution.
    ///
    /// Generated before trigger execution and used throughout the DAG lifecycle.
    pub execution_id: Uuid,

    /// Name of the DAG being triggered.
    pub dag_name: String,

    /// Version of the DAG being triggered.
    pub dag_version: String,
}

impl TriggerContext {
    /// Create a new trigger context.
    pub fn new(
        execution_id: Uuid,
        dag_name: impl Into<String>,
        dag_version: impl Into<String>,
    ) -> Self {
        Self {
            execution_id,
            dag_name: dag_name.into(),
            dag_version: dag_version.into(),
        }
    }
}

/// Error returned by trigger execution.
///
/// Triggers can fail in two ways:
/// - **Validation**: Input failed validation (e.g., missing required fields)
/// - **External**: Error from external service during enrichment
#[derive(Debug, Error)]
pub enum TriggerError {
    /// Input validation failed.
    ///
    /// Use this when the trigger input doesn't meet requirements
    /// (e.g., missing fields, invalid format, business rule violations).
    #[error("validation failed: {message}")]
    Validation {
        /// Human-readable validation error message.
        message: String,
        /// Optional field path where validation failed (e.g., "address.zip_code").
        field: Option<String>,
    },

    /// External service error during trigger execution.
    ///
    /// Use this when the trigger needs to call external services
    /// (e.g., ID generation service, enrichment API) and they fail.
    #[error("external error: {message}")]
    External {
        /// Human-readable error message.
        message: String,
        /// Whether this error is retryable.
        retryable: bool,
        /// Optional underlying error source.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Serialization/deserialization error.
    ///
    /// Use this when input cannot be deserialized or output cannot be serialized.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

impl TriggerError {
    /// Create a validation error with the given message.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::TriggerError;
    ///
    /// let err = TriggerError::validation("name cannot be empty");
    /// assert!(err.is_validation());
    /// ```
    pub fn validation(message: impl Into<String>) -> Self {
        Self::Validation {
            message: message.into(),
            field: None,
        }
    }

    /// Create a validation error for a specific field.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::TriggerError;
    ///
    /// let err = TriggerError::validation_field("must be a valid email", "user.email");
    /// assert!(err.is_validation());
    /// ```
    pub fn validation_field(message: impl Into<String>, field: impl Into<String>) -> Self {
        Self::Validation {
            message: message.into(),
            field: Some(field.into()),
        }
    }

    /// Create an external error with the given message.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::TriggerError;
    ///
    /// let err = TriggerError::external("ID service unavailable", true);
    /// assert!(err.is_external());
    /// assert!(err.is_retryable());
    /// ```
    pub fn external(message: impl Into<String>, retryable: bool) -> Self {
        Self::External {
            message: message.into(),
            retryable,
            source: None,
        }
    }

    /// Create an external error with a source error.
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::TriggerError;
    /// use std::io;
    ///
    /// let io_err = io::Error::new(io::ErrorKind::TimedOut, "connection timed out");
    /// let err = TriggerError::external_with_source("service call failed", true, io_err);
    /// assert!(err.is_external());
    /// ```
    pub fn external_with_source(
        message: impl Into<String>,
        retryable: bool,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::External {
            message: message.into(),
            retryable,
            source: Some(Box::new(source)),
        }
    }

    /// Check if this is a validation error.
    pub fn is_validation(&self) -> bool {
        matches!(self, Self::Validation { .. })
    }

    /// Check if this is an external error.
    pub fn is_external(&self) -> bool {
        matches!(self, Self::External { .. })
    }

    /// Check if this is a serialization error.
    pub fn is_serialization(&self) -> bool {
        matches!(self, Self::Serialization(_))
    }

    /// Check if this error is retryable.
    ///
    /// Validation errors are never retryable.
    /// External errors are retryable based on their `retryable` flag.
    /// Serialization errors are never retryable.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Validation { .. } => false,
            Self::External { retryable, .. } => *retryable,
            Self::Serialization(_) => false,
        }
    }

    /// Get the error message.
    pub fn message(&self) -> &str {
        match self {
            Self::Validation { message, .. } => message,
            Self::External { message, .. } => message,
            Self::Serialization(e) => e.to_string().leak(), // Not ideal but works for debugging
        }
    }
}

/// Trigger trait for transforming external input into DAG-ready output.
///
/// Triggers are the entry point for DAG executions. They receive external input
/// (e.g., HTTP request body, Kafka message payload) and produce output that
/// becomes available to root tasks.
///
/// # Type Parameters
///
/// - `Input`: The external request type (must be deserializable)
/// - `Output`: The trigger output type (must be serializable)
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{Trigger, TriggerContext, TriggerError};
/// use serde::{Deserialize, Serialize};
/// use uuid::Uuid;
///
/// #[derive(Deserialize)]
/// struct PaymentRequest {
///     amount: u64,
///     currency: String,
///     customer_id: Uuid,
/// }
///
/// #[derive(Serialize)]
/// struct PaymentTriggerOutput {
///     payment_id: Uuid,
///     amount: u64,
///     currency: String,
///     customer_id: Uuid,
/// }
///
/// struct ProcessPaymentTrigger;
///
/// #[async_trait::async_trait]
/// impl Trigger for ProcessPaymentTrigger {
///     type Input = PaymentRequest;
///     type Output = PaymentTriggerOutput;
///
///     async fn execute(
///         input: Self::Input,
///         ctx: TriggerContext,
///     ) -> Result<Self::Output, TriggerError> {
///         // Validate amount
///         if input.amount == 0 {
///             return Err(TriggerError::validation_field(
///                 "amount must be greater than 0",
///                 "amount"
///             ));
///         }
///
///         // Generate payment ID and enrich
///         Ok(PaymentTriggerOutput {
///             payment_id: Uuid::now_v7(),
///             amount: input.amount,
///             currency: input.currency,
///             customer_id: input.customer_id,
///         })
///     }
///
///     fn name() -> &'static str {
///         "process_payment"
///     }
/// }
/// ```
#[async_trait::async_trait]
pub trait Trigger: Sized + Send + Sync {
    /// The input type received from external sources.
    ///
    /// This type must be deserializable from JSON (or other formats).
    type Input: DeserializeOwned + Send;

    /// The output type produced by the trigger.
    ///
    /// This type is serialized and made available to root tasks.
    type Output: Serialize + Send;

    /// Execute the trigger with the given input and context.
    ///
    /// This method should:
    /// 1. Validate the input
    /// 2. Enrich the input (e.g., generate IDs, fetch additional data)
    /// 3. Return the output that will be available to root tasks
    ///
    /// # Errors
    ///
    /// Returns `TriggerError` if validation fails or external services are unavailable.
    async fn execute(input: Self::Input, ctx: TriggerContext)
        -> Result<Self::Output, TriggerError>;

    /// The name of this trigger.
    ///
    /// Used for:
    /// - Routing trigger events to the correct DAG
    /// - Naming the trigger output field in root task input (e.g., `_trigger_process_payment`)
    /// - Logging and debugging
    ///
    /// Defaults to the type name, but can be overridden.
    fn name() -> &'static str {
        std::any::type_name::<Self>()
            .rsplit("::")
            .next()
            .unwrap_or("UnknownTrigger")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Deserialize)]
    struct TestInput {
        name: String,
        value: i32,
    }

    #[derive(Debug, Serialize, PartialEq)]
    struct TestOutput {
        id: Uuid,
        name: String,
        value: i32,
    }

    struct TestTrigger;

    #[async_trait::async_trait]
    impl Trigger for TestTrigger {
        type Input = TestInput;
        type Output = TestOutput;

        async fn execute(
            input: Self::Input,
            ctx: TriggerContext,
        ) -> Result<Self::Output, TriggerError> {
            if input.name.is_empty() {
                return Err(TriggerError::validation_field(
                    "name cannot be empty",
                    "name",
                ));
            }

            if input.value < 0 {
                return Err(TriggerError::validation("value must be non-negative"));
            }

            Ok(TestOutput {
                id: ctx.execution_id,
                name: input.name,
                value: input.value,
            })
        }

        fn name() -> &'static str {
            "test_trigger"
        }
    }

    #[tokio::test]
    async fn test_trigger_success() {
        let input = TestInput {
            name: "test".to_string(),
            value: 42,
        };
        let ctx = TriggerContext::new(Uuid::nil(), "test_dag", "1.0");

        let result = TestTrigger::execute(input, ctx).await;
        assert!(result.is_ok());

        let output = result.unwrap();
        assert_eq!(output.name, "test");
        assert_eq!(output.value, 42);
    }

    #[tokio::test]
    async fn test_trigger_validation_error() {
        let input = TestInput {
            name: "".to_string(),
            value: 42,
        };
        let ctx = TriggerContext::new(Uuid::nil(), "test_dag", "1.0");

        let result = TestTrigger::execute(input, ctx).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(err.is_validation());
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_trigger_name() {
        assert_eq!(TestTrigger::name(), "test_trigger");
    }

    #[test]
    fn test_trigger_context_new() {
        let ctx = TriggerContext::new(Uuid::nil(), "my_dag", "2.0");
        assert_eq!(ctx.dag_name, "my_dag");
        assert_eq!(ctx.dag_version, "2.0");
    }

    #[test]
    fn test_trigger_error_validation() {
        let err = TriggerError::validation("invalid input");
        assert!(err.is_validation());
        assert!(!err.is_external());
        assert!(!err.is_retryable());
    }

    #[test]
    fn test_trigger_error_validation_field() {
        let err = TriggerError::validation_field("must be positive", "amount");
        assert!(err.is_validation());

        if let TriggerError::Validation { field, .. } = &err {
            assert_eq!(field.as_deref(), Some("amount"));
        } else {
            panic!("expected Validation error");
        }
    }

    #[test]
    fn test_trigger_error_external_retryable() {
        let err = TriggerError::external("service unavailable", true);
        assert!(err.is_external());
        assert!(err.is_retryable());
    }

    #[test]
    fn test_trigger_error_external_non_retryable() {
        let err = TriggerError::external("invalid API key", false);
        assert!(err.is_external());
        assert!(!err.is_retryable());
    }

    #[test]
    fn test_trigger_error_external_with_source() {
        let source = std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out");
        let err = TriggerError::external_with_source("request failed", true, source);
        assert!(err.is_external());
        assert!(err.is_retryable());
    }

    #[test]
    fn test_trigger_error_display() {
        let validation = TriggerError::validation("bad input");
        assert_eq!(format!("{}", validation), "validation failed: bad input");

        let external = TriggerError::external("service down", true);
        assert_eq!(format!("{}", external), "external error: service down");
    }
}
