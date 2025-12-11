//! Extractors for task input data and infrastructure dependencies.
//!
//! This module provides two extraction patterns:
//!
//! 1. **Task Input Extraction** ([`FromTaskContext`], [`Input<T>`]):
//!    Extract typed data from dependency task outputs.
//!
//! 2. **Infrastructure Dependency Injection** ([`FromDeps`]):
//!    Extract infrastructure dependencies (database pools, cloud providers, etc.)
//!    from worker state, similar to Axum's `FromRequest` pattern.
//!
//! # Task Input Example
//!
//! ```ignore
//! #[derive(Deserialize)]
//! struct MigrationInput {
//!     create_database: DbOutput,
//! }
//!
//! #[task(dag = MyDag, depends_on = [create_database])]
//! async fn run_migrations(
//!     ctx: TaskContext<MyDag>,
//!     Input(input): Input<MigrationInput>,
//! ) -> TaskResult<MigrationOutput> { ... }
//! ```
//!
//! # Infrastructure Dependency Example
//!
//! ```ignore
//! // Worker state contains infrastructure
//! struct WorkerState {
//!     db_pool: DbPool,
//!     cloud: CloudProvider,
//! }
//!
//! // Dep<T> extracts from state via AsRef
//! #[task(dag = MyDag)]
//! async fn create_database(
//!     ctx: TaskContext<MyDag>,
//!     Dep(cloud): Dep<CloudProvider>,
//! ) -> TaskResult<DbOutput> { ... }
//! ```

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use thiserror::Error;

use crate::TaskContext;

/// Error type for input extraction failures.
#[derive(Debug, Error)]
pub enum InputError {
    /// Failed to deserialize input JSON into the expected type.
    #[error("failed to deserialize input: {0}")]
    Deserialization(#[from] serde_json::Error),
}

/// Trait for extracting data from task context.
///
/// Types implementing this trait can be used as parameters in task functions
/// to extract typed data from the task's input.
pub trait FromTaskContext<D>: Sized {
    /// The error type returned when extraction fails.
    type Rejection: Into<crate::TaskError>;

    /// Extract the value from the task context.
    fn from_context(ctx: &TaskContext<D>) -> Result<Self, Self::Rejection>;
}

/// Extractor for typed task input.
///
/// `Input<T>` deserializes the merged output from dependency tasks into type `T`.
/// The input JSON structure follows the namespaced output convention where each
/// dependency's output is keyed by task name.
///
/// # Example
///
/// ```ignore
/// #[derive(Deserialize)]
/// struct MigrationInput {
///     create_database: DbOutput,  // Output from "create_database" task
/// }
///
/// #[task(dag = MyDag, depends_on = [create_database])]
/// async fn run_migrations(
///     ctx: TaskContext<MyDag>,
///     Input(input): Input<MigrationInput>,
/// ) -> TaskResult<MigrationOutput> {
///     let db_url = &input.create_database.db_url;
///     // ...
/// }
/// ```
#[derive(Debug, Clone)]
pub struct Input<T>(pub T);

impl<T> Input<T> {
    /// Unwrap the inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T: DeserializeOwned, D> FromTaskContext<D> for Input<T> {
    type Rejection = InputError;

    fn from_context(ctx: &TaskContext<D>) -> Result<Self, Self::Rejection> {
        let value: T = serde_json::from_value(ctx.input_raw().clone())?;
        Ok(Input(value))
    }
}

// Convert InputError to TaskError
impl From<InputError> for crate::TaskError {
    fn from(err: InputError) -> Self {
        crate::TaskError::fatal(err.to_string())
    }
}

// ============================================================================
// Infrastructure Dependency Injection
// ============================================================================

/// Trait for extracting infrastructure dependencies from worker state.
///
/// This trait enables Axum-style dependency injection for task functions.
/// Types implementing this trait can be used as parameters in task functions
/// to extract infrastructure dependencies (database pools, cloud providers, etc.)
/// from the worker's state.
///
/// # Comparison to Axum
///
/// This pattern mirrors Axum's `FromRequest` trait:
/// - Axum: `FromRequest<S>` extracts from HTTP request + app state
/// - Pergamini: `FromDeps<S>` extracts from worker state
///
/// # Example
///
/// ```ignore
/// use async_trait::async_trait;
/// use std::convert::Infallible;
///
/// struct DbPool { /* ... */ }
///
/// struct WorkerState {
///     db_pool: DbPool,
/// }
///
/// impl AsRef<DbPool> for WorkerState {
///     fn as_ref(&self) -> &DbPool {
///         &self.db_pool
///     }
/// }
///
/// // Dep<T> implements FromDeps for any T where S: AsRef<T>
/// #[task(dag = MyDag)]
/// async fn my_task(
///     ctx: TaskContext<MyDag>,
///     Dep(db): Dep<DbPool>,
/// ) -> TaskResult<Output> {
///     // Use db...
/// }
/// ```
#[async_trait]
pub trait FromDeps<S>: Sized + Send {
    /// The error type returned when extraction fails.
    ///
    /// This type must be convertible to `TaskError` so that extraction
    /// failures can be properly reported in the task execution context.
    type Rejection: Into<crate::TaskError>;

    /// Extract the value from the worker state.
    ///
    /// This method is called by the task executor to extract infrastructure
    /// dependencies before invoking the task function.
    async fn from_deps(state: &S) -> Result<Self, Self::Rejection>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EventSender;
    use serde::Deserialize;
    use serde_json::json;
    use std::sync::Arc;
    use tokio::sync::mpsc;
    use uuid::Uuid;

    #[derive(Debug, Clone)]
    struct TestDag;

    fn create_test_context(input: serde_json::Value) -> TaskContext<TestDag> {
        let (tx, _rx) = mpsc::channel(10);
        let events = EventSender::new(
            Uuid::now_v7(),
            "test_dag",
            Uuid::now_v7(),
            "test_task",
            json!({}),
            tx,
        );

        TaskContext::new(
            Uuid::now_v7(),
            "test_dag",
            "1.0",
            "test_task",
            1,
            3,
            Arc::new(TestDag),
            events,
            input,
        )
    }

    #[test]
    fn test_input_extraction_success() {
        #[derive(Debug, Deserialize, PartialEq)]
        struct DbOutput {
            db_url: String,
            port: u32,
        }

        #[derive(Debug, Deserialize)]
        struct TaskInput {
            create_database: DbOutput,
        }

        let ctx = create_test_context(json!({
            "create_database": {
                "db_url": "postgres://localhost",
                "port": 5432
            }
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.create_database.db_url, "postgres://localhost");
        assert_eq!(input.create_database.port, 5432);
    }

    #[test]
    fn test_input_extraction_missing_field() {
        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            create_database: String,
        }

        let ctx = create_test_context(json!({
            "other_task": "value"
        }));

        let result = Input::<TaskInput>::from_context(&ctx);
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(err.to_string().contains("missing field"));
    }

    #[test]
    fn test_input_extraction_wrong_type() {
        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            value: u32,
        }

        let ctx = create_test_context(json!({
            "value": "not a number"
        }));

        let result = Input::<TaskInput>::from_context(&ctx);
        assert!(result.is_err());
    }

    #[test]
    fn test_input_into_inner() {
        let input = Input("hello".to_string());
        assert_eq!(input.into_inner(), "hello");
    }

    #[test]
    fn test_input_error_display() {
        let json_err = serde_json::from_str::<String>("not valid json").unwrap_err();
        let err = InputError::Deserialization(json_err);
        assert!(err.to_string().contains("failed to deserialize"));
    }

    #[test]
    fn test_input_error_to_task_error() {
        let json_err = serde_json::from_str::<String>("123").unwrap_err();
        let input_err = InputError::Deserialization(json_err);
        let task_err: crate::TaskError = input_err.into();
        assert!(!task_err.is_retryable());
    }

    // ========================================================================
    // FromDeps tests
    // ========================================================================

    mod from_deps_tests {
        use super::*;
        use std::convert::Infallible;

        // Example worker state with infrastructure dependencies
        #[derive(Clone)]
        struct DbPool {
            connection_string: String,
        }

        #[derive(Clone)]
        struct CloudProvider {
            region: String,
        }

        struct WorkerState {
            db_pool: DbPool,
            cloud: CloudProvider,
        }

        impl AsRef<DbPool> for WorkerState {
            fn as_ref(&self) -> &DbPool {
                &self.db_pool
            }
        }

        impl AsRef<CloudProvider> for WorkerState {
            fn as_ref(&self) -> &CloudProvider {
                &self.cloud
            }
        }

        // Example extractor that uses AsRef pattern
        struct TestDep<T>(T);

        #[async_trait]
        impl<S, T> FromDeps<S> for TestDep<T>
        where
            S: AsRef<T> + Send + Sync,
            T: Clone + Send + Sync,
        {
            type Rejection = Infallible;

            async fn from_deps(state: &S) -> Result<Self, Self::Rejection> {
                Ok(TestDep(state.as_ref().clone()))
            }
        }

        #[tokio::test]
        async fn test_from_deps_extraction() {
            let state = WorkerState {
                db_pool: DbPool {
                    connection_string: "postgres://localhost".to_string(),
                },
                cloud: CloudProvider {
                    region: "us-east-1".to_string(),
                },
            };

            // Extract DbPool
            let TestDep(db) = TestDep::<DbPool>::from_deps(&state).await.unwrap();
            assert_eq!(db.connection_string, "postgres://localhost");

            // Extract CloudProvider
            let TestDep(cloud) = TestDep::<CloudProvider>::from_deps(&state).await.unwrap();
            assert_eq!(cloud.region, "us-east-1");
        }

        // For Arc-wrapped state, we need impls at module level
        mod arc_tests {
            use super::*;
            use std::sync::Arc;

            // Newtype to allow local impl
            struct ArcWorkerState(Arc<WorkerState>);

            impl AsRef<DbPool> for ArcWorkerState {
                fn as_ref(&self) -> &DbPool {
                    &self.0.db_pool
                }
            }

            #[tokio::test]
            async fn test_from_deps_with_arc_wrapped_state() {
                let state = ArcWorkerState(Arc::new(WorkerState {
                    db_pool: DbPool {
                        connection_string: "postgres://localhost".to_string(),
                    },
                    cloud: CloudProvider {
                        region: "us-east-1".to_string(),
                    },
                }));

                let TestDep(db) = TestDep::<DbPool>::from_deps(&state).await.unwrap();
                assert_eq!(db.connection_string, "postgres://localhost");
            }
        }
    }
}
