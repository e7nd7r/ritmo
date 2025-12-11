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

/// Extractor for infrastructure dependencies.
///
/// `Dep<T>` extracts a dependency of type `T` from the worker state `S` using
/// the `AsRef<T>` trait. This enables tasks to declare their infrastructure
/// dependencies (database pools, cloud providers, HTTP clients, etc.) in their
/// function signature.
///
/// # How It Works
///
/// The worker state type `S` implements `AsRef<T>` for each dependency type `T`
/// it provides. When a task declares `Dep<T>` as a parameter, the executor:
/// 1. Calls `state.as_ref()` to get a reference to `T`
/// 2. Clones the value (typically cheap for `Arc`-wrapped types)
/// 3. Wraps it in `Dep<T>` and passes it to the task
///
/// # Example
///
/// ```ignore
/// use std::sync::Arc;
///
/// // Infrastructure types (typically Arc-wrapped for cheap cloning)
/// #[derive(Clone)]
/// struct DbPool(Arc<PoolInner>);
///
/// #[derive(Clone)]
/// struct CloudProvider(Arc<CloudInner>);
///
/// // Worker state provides dependencies via AsRef
/// struct WorkerState {
///     db: DbPool,
///     cloud: CloudProvider,
/// }
///
/// impl AsRef<DbPool> for WorkerState {
///     fn as_ref(&self) -> &DbPool { &self.db }
/// }
///
/// impl AsRef<CloudProvider> for WorkerState {
///     fn as_ref(&self) -> &CloudProvider { &self.cloud }
/// }
///
/// // Tasks declare dependencies in their signature
/// #[task(dag = MyDag)]
/// async fn create_database(
///     ctx: TaskContext<MyDag>,
///     Dep(cloud): Dep<CloudProvider>,
///     Dep(db): Dep<DbPool>,
/// ) -> TaskResult<DbOutput> {
///     // Use cloud and db...
/// }
/// ```
#[derive(Debug, Clone)]
pub struct Dep<T>(pub T);

impl<T> Dep<T> {
    /// Unwrap the inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

#[async_trait]
impl<S, T> FromDeps<S> for Dep<T>
where
    S: AsRef<T> + Send + Sync,
    T: Clone + Send + Sync,
{
    type Rejection = std::convert::Infallible;

    async fn from_deps(state: &S) -> Result<Self, Self::Rejection> {
        Ok(Dep(state.as_ref().clone()))
    }
}

// ============================================================================
// FromDeps implementations for common types
// ============================================================================

/// `Option<T>` implementation for soft failure.
///
/// If extraction of `T` fails, returns `Ok(None)` instead of an error.
/// This is useful for optional dependencies that may or may not be available.
///
/// # Example
///
/// ```ignore
/// // Optional cache dependency - task works with or without it
/// #[task(dag = MyDag)]
/// async fn my_task(
///     ctx: TaskContext<MyDag>,
///     cache: Option<Dep<CachePool>>,
/// ) -> TaskResult<Output> {
///     if let Some(Dep(cache)) = cache {
///         // Use cache if available
///     }
///     // Continue without cache...
/// }
/// ```
#[async_trait]
impl<S, T> FromDeps<S> for Option<T>
where
    S: Send + Sync,
    T: FromDeps<S>,
{
    type Rejection = std::convert::Infallible;

    async fn from_deps(state: &S) -> Result<Self, Self::Rejection> {
        match T::from_deps(state).await {
            Ok(value) => Ok(Some(value)),
            Err(_) => Ok(None),
        }
    }
}

/// Tuple implementation for extracting two dependencies.
///
/// Both dependencies are extracted concurrently using `tokio::join!`.
/// If either extraction fails, the error from the first failing extractor is returned.
///
/// # Example
///
/// ```ignore
/// #[task(dag = MyDag)]
/// async fn my_task(
///     ctx: TaskContext<MyDag>,
///     (Dep(db), Dep(cloud)): (Dep<DbPool>, Dep<CloudProvider>),
/// ) -> TaskResult<Output> {
///     // Use both dependencies...
/// }
/// ```
#[async_trait]
impl<S, T1, T2> FromDeps<S> for (T1, T2)
where
    S: Send + Sync,
    T1: FromDeps<S>,
    T2: FromDeps<S>,
    T1::Rejection: Send,
    T2::Rejection: Send,
{
    type Rejection = crate::TaskError;

    async fn from_deps(state: &S) -> Result<Self, Self::Rejection> {
        let (r1, r2) = tokio::join!(T1::from_deps(state), T2::from_deps(state));

        Ok((r1.map_err(Into::into)?, r2.map_err(Into::into)?))
    }
}

/// Tuple implementation for extracting three dependencies.
///
/// All dependencies are extracted concurrently using `tokio::join!`.
/// If any extraction fails, the error from the first failing extractor is returned.
///
/// # Example
///
/// ```ignore
/// #[task(dag = MyDag)]
/// async fn my_task(
///     ctx: TaskContext<MyDag>,
///     (Dep(db), Dep(cloud), Dep(cache)): (Dep<DbPool>, Dep<CloudProvider>, Dep<Cache>),
/// ) -> TaskResult<Output> {
///     // Use all three dependencies...
/// }
/// ```
#[async_trait]
impl<S, T1, T2, T3> FromDeps<S> for (T1, T2, T3)
where
    S: Send + Sync,
    T1: FromDeps<S>,
    T2: FromDeps<S>,
    T3: FromDeps<S>,
    T1::Rejection: Send,
    T2::Rejection: Send,
    T3::Rejection: Send,
{
    type Rejection = crate::TaskError;

    async fn from_deps(state: &S) -> Result<Self, Self::Rejection> {
        let (r1, r2, r3) = tokio::join!(
            T1::from_deps(state),
            T2::from_deps(state),
            T3::from_deps(state)
        );

        Ok((
            r1.map_err(Into::into)?,
            r2.map_err(Into::into)?,
            r3.map_err(Into::into)?,
        ))
    }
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
    // Dep<T> extractor tests
    // ========================================================================

    mod dep_tests {
        use super::*;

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

        #[tokio::test]
        async fn test_dep_extraction() {
            let state = WorkerState {
                db_pool: DbPool {
                    connection_string: "postgres://localhost".to_string(),
                },
                cloud: CloudProvider {
                    region: "us-east-1".to_string(),
                },
            };

            // Extract DbPool
            let Dep(db) = Dep::<DbPool>::from_deps(&state).await.unwrap();
            assert_eq!(db.connection_string, "postgres://localhost");

            // Extract CloudProvider
            let Dep(cloud) = Dep::<CloudProvider>::from_deps(&state).await.unwrap();
            assert_eq!(cloud.region, "us-east-1");
        }

        #[tokio::test]
        async fn test_dep_into_inner() {
            let dep = Dep("hello".to_string());
            assert_eq!(dep.into_inner(), "hello");
        }

        #[tokio::test]
        async fn test_dep_multiple_dependencies() {
            let state = WorkerState {
                db_pool: DbPool {
                    connection_string: "postgres://localhost:5432".to_string(),
                },
                cloud: CloudProvider {
                    region: "eu-west-1".to_string(),
                },
            };

            // Extract both dependencies from same state
            let Dep(db) = Dep::<DbPool>::from_deps(&state).await.unwrap();
            let Dep(cloud) = Dep::<CloudProvider>::from_deps(&state).await.unwrap();

            assert_eq!(db.connection_string, "postgres://localhost:5432");
            assert_eq!(cloud.region, "eu-west-1");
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
            async fn test_dep_with_arc_wrapped_state() {
                let state = ArcWorkerState(Arc::new(WorkerState {
                    db_pool: DbPool {
                        connection_string: "postgres://localhost".to_string(),
                    },
                    cloud: CloudProvider {
                        region: "us-east-1".to_string(),
                    },
                }));

                let Dep(db) = Dep::<DbPool>::from_deps(&state).await.unwrap();
                assert_eq!(db.connection_string, "postgres://localhost");
            }
        }
    }

    // ========================================================================
    // Option<T> FromDeps tests
    // ========================================================================

    mod option_tests {
        use super::*;

        #[derive(Clone)]
        struct AvailableDep {
            value: String,
        }

        struct StateWithDep {
            dep: AvailableDep,
        }

        impl AsRef<AvailableDep> for StateWithDep {
            fn as_ref(&self) -> &AvailableDep {
                &self.dep
            }
        }

        #[tokio::test]
        async fn test_option_some_when_available() {
            let state = StateWithDep {
                dep: AvailableDep {
                    value: "hello".to_string(),
                },
            };

            let result: Option<Dep<AvailableDep>> = Option::from_deps(&state).await.unwrap();

            assert!(result.is_some());
            let Dep(dep) = result.unwrap();
            assert_eq!(dep.value, "hello");
        }

        #[tokio::test]
        async fn test_option_nested_option() {
            // Option<Option<T>> should work
            let state = StateWithDep {
                dep: AvailableDep {
                    value: "nested".to_string(),
                },
            };

            let result: Option<Option<Dep<AvailableDep>>> =
                Option::from_deps(&state).await.unwrap();

            assert!(result.is_some());
            let inner = result.unwrap();
            assert!(inner.is_some());
        }
    }

    // ========================================================================
    // Tuple FromDeps tests
    // ========================================================================

    mod tuple_tests {
        use super::*;

        #[derive(Clone, Debug, PartialEq)]
        struct DbPool {
            name: String,
        }

        #[derive(Clone, Debug, PartialEq)]
        struct CachePool {
            name: String,
        }

        #[derive(Clone, Debug, PartialEq)]
        struct CloudProvider {
            name: String,
        }

        struct FullState {
            db: DbPool,
            cache: CachePool,
            cloud: CloudProvider,
        }

        impl AsRef<DbPool> for FullState {
            fn as_ref(&self) -> &DbPool {
                &self.db
            }
        }

        impl AsRef<CachePool> for FullState {
            fn as_ref(&self) -> &CachePool {
                &self.cache
            }
        }

        impl AsRef<CloudProvider> for FullState {
            fn as_ref(&self) -> &CloudProvider {
                &self.cloud
            }
        }

        #[tokio::test]
        async fn test_tuple_2_extraction() {
            let state = FullState {
                db: DbPool {
                    name: "db".to_string(),
                },
                cache: CachePool {
                    name: "cache".to_string(),
                },
                cloud: CloudProvider {
                    name: "cloud".to_string(),
                },
            };

            let (Dep(db), Dep(cache)): (Dep<DbPool>, Dep<CachePool>) =
                FromDeps::from_deps(&state).await.unwrap();

            assert_eq!(db.name, "db");
            assert_eq!(cache.name, "cache");
        }

        #[tokio::test]
        async fn test_tuple_3_extraction() {
            let state = FullState {
                db: DbPool {
                    name: "db".to_string(),
                },
                cache: CachePool {
                    name: "cache".to_string(),
                },
                cloud: CloudProvider {
                    name: "cloud".to_string(),
                },
            };

            let (Dep(db), Dep(cache), Dep(cloud)): (
                Dep<DbPool>,
                Dep<CachePool>,
                Dep<CloudProvider>,
            ) = FromDeps::from_deps(&state).await.unwrap();

            assert_eq!(db.name, "db");
            assert_eq!(cache.name, "cache");
            assert_eq!(cloud.name, "cloud");
        }

        #[tokio::test]
        async fn test_tuple_with_option() {
            // Tuple containing Option should work
            let state = FullState {
                db: DbPool {
                    name: "db".to_string(),
                },
                cache: CachePool {
                    name: "cache".to_string(),
                },
                cloud: CloudProvider {
                    name: "cloud".to_string(),
                },
            };

            let (Dep(db), maybe_cache): (Dep<DbPool>, Option<Dep<CachePool>>) =
                FromDeps::from_deps(&state).await.unwrap();

            assert_eq!(db.name, "db");
            assert!(maybe_cache.is_some());
            assert_eq!(maybe_cache.unwrap().0.name, "cache");
        }

        #[tokio::test]
        async fn test_tuple_same_type_twice() {
            // Can extract the same type multiple times (useful for aliased dependencies)
            let state = FullState {
                db: DbPool {
                    name: "db".to_string(),
                },
                cache: CachePool {
                    name: "cache".to_string(),
                },
                cloud: CloudProvider {
                    name: "cloud".to_string(),
                },
            };

            let (Dep(db1), Dep(db2)): (Dep<DbPool>, Dep<DbPool>) =
                FromDeps::from_deps(&state).await.unwrap();

            assert_eq!(db1, db2);
        }
    }
}
