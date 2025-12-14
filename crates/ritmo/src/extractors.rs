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
            Uuid::now_v7(),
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
    // Input<T> extractor - Extended tests (DES007-19)
    // ========================================================================

    #[test]
    fn test_input_extraction_nested_structs() {
        // Test deeply nested struct extraction
        #[derive(Debug, Deserialize, PartialEq)]
        struct InnerConfig {
            host: String,
            port: u32,
        }

        #[derive(Debug, Deserialize, PartialEq)]
        struct DbOutput {
            config: InnerConfig,
            max_connections: u32,
        }

        #[derive(Debug, Deserialize)]
        struct TaskInput {
            create_database: DbOutput,
        }

        let ctx = create_test_context(json!({
            "create_database": {
                "config": {
                    "host": "localhost",
                    "port": 5432
                },
                "max_connections": 100
            }
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.create_database.config.host, "localhost");
        assert_eq!(input.create_database.config.port, 5432);
        assert_eq!(input.create_database.max_connections, 100);
    }

    #[test]
    fn test_input_extraction_optional_fields() {
        // Test with Option<T> fields that are present
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            required_field: String,
            optional_field: Option<String>,
            optional_number: Option<u32>,
        }

        let ctx = create_test_context(json!({
            "required_field": "hello",
            "optional_field": "world",
            "optional_number": 42
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.required_field, "hello");
        assert_eq!(input.optional_field, Some("world".to_string()));
        assert_eq!(input.optional_number, Some(42));
    }

    #[test]
    fn test_input_extraction_optional_fields_missing() {
        // Test with Option<T> fields that are absent
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            required_field: String,
            optional_field: Option<String>,
            optional_number: Option<u32>,
        }

        let ctx = create_test_context(json!({
            "required_field": "hello"
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.required_field, "hello");
        assert_eq!(input.optional_field, None);
        assert_eq!(input.optional_number, None);
    }

    #[test]
    fn test_input_extraction_optional_fields_null() {
        // Test with Option<T> fields that are explicitly null
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            required_field: String,
            optional_field: Option<String>,
        }

        let ctx = create_test_context(json!({
            "required_field": "hello",
            "optional_field": null
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.required_field, "hello");
        assert_eq!(input.optional_field, None);
    }

    #[test]
    fn test_input_error_includes_field_path() {
        // Test that error messages include the field path for nested errors
        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct Inner {
            required_field: String,
        }

        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            nested: Inner,
        }

        let ctx = create_test_context(json!({
            "nested": {
                "wrong_field": "value"
            }
        }));

        let result = Input::<TaskInput>::from_context(&ctx);
        assert!(result.is_err());

        let err_msg = result.unwrap_err().to_string();
        // Error should mention the missing field
        assert!(
            err_msg.contains("required_field") || err_msg.contains("missing field"),
            "Error message should include field name: {}",
            err_msg
        );
    }

    #[test]
    fn test_input_error_nested_type_mismatch() {
        // Test error on nested type mismatch
        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct Inner {
            count: u32,
        }

        #[allow(dead_code)]
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            data: Inner,
        }

        let ctx = create_test_context(json!({
            "data": {
                "count": "not a number"
            }
        }));

        let result = Input::<TaskInput>::from_context(&ctx);
        assert!(result.is_err());

        let err_msg = result.unwrap_err().to_string();
        // Error should indicate type mismatch
        assert!(
            err_msg.contains("invalid type") || err_msg.contains("expected"),
            "Error message should indicate type mismatch: {}",
            err_msg
        );
    }

    #[test]
    fn test_input_extraction_root_task_structure() {
        // Root tasks receive _trigger_*, _dag, and _ctx fields
        #[derive(Debug, Deserialize)]
        struct TriggerOutput {
            tenant_id: String,
            plan: String,
        }

        #[derive(Debug, Deserialize)]
        struct DagFields {
            dag_field: String,
        }

        #[derive(Debug, Deserialize)]
        struct ExecutionContext {
            execution_id: String,
            attempt: u32,
            max_attempts: u32,
        }

        #[derive(Debug, Deserialize)]
        struct RootTaskInput {
            #[serde(rename = "_trigger_create_tenant")]
            trigger: TriggerOutput,
            #[serde(rename = "_dag")]
            dag: DagFields,
            #[serde(rename = "_ctx")]
            ctx: ExecutionContext,
        }

        let ctx = create_test_context(json!({
            "_trigger_create_tenant": {
                "tenant_id": "tenant-123",
                "plan": "premium"
            },
            "_dag": {
                "dag_field": "value"
            },
            "_ctx": {
                "execution_id": "exec-456",
                "attempt": 1,
                "max_attempts": 3
            }
        }));

        let Input(input) = Input::<RootTaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.trigger.tenant_id, "tenant-123");
        assert_eq!(input.trigger.plan, "premium");
        assert_eq!(input.dag.dag_field, "value");
        assert_eq!(input.ctx.execution_id, "exec-456");
        assert_eq!(input.ctx.attempt, 1);
        assert_eq!(input.ctx.max_attempts, 3);
    }

    #[test]
    fn test_input_extraction_multiple_dependencies() {
        // Dependent tasks receive outputs from multiple dependencies
        #[derive(Debug, Deserialize)]
        struct DbOutput {
            db_url: String,
        }

        #[derive(Debug, Deserialize)]
        struct CacheOutput {
            cache_host: String,
        }

        #[derive(Debug, Deserialize)]
        struct ConfigOutput {
            max_connections: u32,
        }

        #[derive(Debug, Deserialize)]
        struct ExecutionContext {
            execution_id: String,
        }

        #[derive(Debug, Deserialize)]
        struct MultiDepInput {
            create_database: DbOutput,
            create_cache: CacheOutput,
            load_config: ConfigOutput,
            #[serde(rename = "_ctx")]
            ctx: ExecutionContext,
        }

        let ctx = create_test_context(json!({
            "create_database": {
                "db_url": "postgres://localhost:5432"
            },
            "create_cache": {
                "cache_host": "redis://localhost:6379"
            },
            "load_config": {
                "max_connections": 50
            },
            "_ctx": {
                "execution_id": "exec-789"
            }
        }));

        let Input(input) = Input::<MultiDepInput>::from_context(&ctx).unwrap();
        assert_eq!(input.create_database.db_url, "postgres://localhost:5432");
        assert_eq!(input.create_cache.cache_host, "redis://localhost:6379");
        assert_eq!(input.load_config.max_connections, 50);
        assert_eq!(input.ctx.execution_id, "exec-789");
    }

    #[test]
    fn test_input_extraction_with_arrays() {
        // Test extraction with array fields
        #[derive(Debug, Deserialize)]
        struct TaskOutput {
            items: Vec<String>,
            counts: Vec<u32>,
        }

        #[derive(Debug, Deserialize)]
        struct TaskInput {
            dependency: TaskOutput,
        }

        let ctx = create_test_context(json!({
            "dependency": {
                "items": ["a", "b", "c"],
                "counts": [1, 2, 3]
            }
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.dependency.items, vec!["a", "b", "c"]);
        assert_eq!(input.dependency.counts, vec![1, 2, 3]);
    }

    #[test]
    fn test_input_extraction_with_hashmap() {
        // Test extraction with HashMap fields
        use std::collections::HashMap;

        #[derive(Debug, Deserialize)]
        struct TaskOutput {
            metadata: HashMap<String, String>,
        }

        #[derive(Debug, Deserialize)]
        struct TaskInput {
            dependency: TaskOutput,
        }

        let ctx = create_test_context(json!({
            "dependency": {
                "metadata": {
                    "key1": "value1",
                    "key2": "value2"
                }
            }
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(
            input.dependency.metadata.get("key1"),
            Some(&"value1".to_string())
        );
        assert_eq!(
            input.dependency.metadata.get("key2"),
            Some(&"value2".to_string())
        );
    }

    #[test]
    fn test_input_extraction_empty_object() {
        // Test extraction when input is empty object
        #[derive(Debug, Deserialize)]
        struct EmptyInput {}

        let ctx = create_test_context(json!({}));

        let result = Input::<EmptyInput>::from_context(&ctx);
        assert!(result.is_ok());
    }

    #[test]
    fn test_input_extraction_with_default() {
        // Test extraction with #[serde(default)] fields
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            name: String,
            #[serde(default)]
            count: u32,
            #[serde(default)]
            enabled: bool,
        }

        let ctx = create_test_context(json!({
            "name": "test"
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.name, "test");
        assert_eq!(input.count, 0); // default for u32
        assert!(!input.enabled); // default for bool
    }

    #[test]
    fn test_input_extraction_with_flatten() {
        // Test extraction with #[serde(flatten)]
        #[derive(Debug, Deserialize)]
        struct CommonFields {
            id: String,
            name: String,
        }

        #[derive(Debug, Deserialize)]
        struct TaskInput {
            #[serde(flatten)]
            common: CommonFields,
            extra: String,
        }

        let ctx = create_test_context(json!({
            "id": "123",
            "name": "test",
            "extra": "extra_value"
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.common.id, "123");
        assert_eq!(input.common.name, "test");
        assert_eq!(input.extra, "extra_value");
    }

    #[test]
    fn test_input_extraction_raw_json_value() {
        // Test extraction of raw serde_json::Value for dynamic schemas
        #[derive(Debug, Deserialize)]
        struct TaskInput {
            known_field: String,
            dynamic_data: serde_json::Value,
        }

        let ctx = create_test_context(json!({
            "known_field": "hello",
            "dynamic_data": {
                "any": "structure",
                "works": ["here", 123, true]
            }
        }));

        let Input(input) = Input::<TaskInput>::from_context(&ctx).unwrap();
        assert_eq!(input.known_field, "hello");
        assert_eq!(input.dynamic_data["any"], "structure");
        assert!(input.dynamic_data["works"].is_array());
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

    // ========================================================================
    // Dep<T> extractor - Extended tests (DES007-20)
    // ========================================================================

    mod dep_extended_tests {
        use super::*;
        use std::sync::Arc;

        // ====================================================================
        // Arc-wrapped dependency patterns
        // ====================================================================

        /// Simulates a real database connection pool (Arc-wrapped for sharing)
        #[derive(Clone)]
        struct DbConnectionPool {
            inner: Arc<DbPoolInner>,
        }

        struct DbPoolInner {
            connection_string: String,
            max_connections: u32,
        }

        impl DbConnectionPool {
            fn new(conn_str: &str, max_conn: u32) -> Self {
                Self {
                    inner: Arc::new(DbPoolInner {
                        connection_string: conn_str.to_string(),
                        max_connections: max_conn,
                    }),
                }
            }

            fn connection_string(&self) -> &str {
                &self.inner.connection_string
            }

            fn max_connections(&self) -> u32 {
                self.inner.max_connections
            }
        }

        /// Simulates a real HTTP client (Arc-wrapped)
        #[derive(Clone)]
        struct HttpClient {
            inner: Arc<HttpClientInner>,
        }

        #[allow(dead_code)]
        struct HttpClientInner {
            base_url: String,
            timeout_secs: u64,
        }

        impl HttpClient {
            fn new(base_url: &str, timeout: u64) -> Self {
                Self {
                    inner: Arc::new(HttpClientInner {
                        base_url: base_url.to_string(),
                        timeout_secs: timeout,
                    }),
                }
            }

            fn base_url(&self) -> &str {
                &self.inner.base_url
            }
        }

        /// Worker state with Arc-wrapped dependencies (real-world pattern)
        struct ProductionWorkerState {
            db_pool: DbConnectionPool,
            http_client: HttpClient,
        }

        impl AsRef<DbConnectionPool> for ProductionWorkerState {
            fn as_ref(&self) -> &DbConnectionPool {
                &self.db_pool
            }
        }

        impl AsRef<HttpClient> for ProductionWorkerState {
            fn as_ref(&self) -> &HttpClient {
                &self.http_client
            }
        }

        #[tokio::test]
        async fn test_dep_arc_wrapped_real_world_pattern() {
            // This test demonstrates the real-world pattern of Arc-wrapped deps
            let state = ProductionWorkerState {
                db_pool: DbConnectionPool::new("postgres://prod:5432/mydb", 20),
                http_client: HttpClient::new("https://api.example.com", 30),
            };

            let Dep(db) = Dep::<DbConnectionPool>::from_deps(&state).await.unwrap();
            let Dep(http) = Dep::<HttpClient>::from_deps(&state).await.unwrap();

            assert_eq!(db.connection_string(), "postgres://prod:5432/mydb");
            assert_eq!(db.max_connections(), 20);
            assert_eq!(http.base_url(), "https://api.example.com");
        }

        #[tokio::test]
        async fn test_dep_arc_cheap_clone() {
            // Verify that cloning Arc-wrapped deps is cheap (same Arc pointer)
            let state = ProductionWorkerState {
                db_pool: DbConnectionPool::new("postgres://localhost", 10),
                http_client: HttpClient::new("http://localhost", 5),
            };

            let Dep(db1) = Dep::<DbConnectionPool>::from_deps(&state).await.unwrap();
            let db2 = db1.clone();

            // Both should point to the same Arc
            assert!(Arc::ptr_eq(&db1.inner, &db2.inner));
        }

        // ====================================================================
        // Concurrent extraction tests
        // ====================================================================

        #[tokio::test]
        async fn test_dep_concurrent_extraction() {
            // Test that multiple deps can be extracted concurrently
            let state = Arc::new(ProductionWorkerState {
                db_pool: DbConnectionPool::new("postgres://concurrent", 50),
                http_client: HttpClient::new("https://concurrent.example.com", 10),
            });

            let state1 = Arc::clone(&state);
            let state2 = Arc::clone(&state);

            // Extract concurrently using tokio::join!
            let (db_result, http_result) = tokio::join!(
                async move { Dep::<DbConnectionPool>::from_deps(state1.as_ref()).await },
                async move { Dep::<HttpClient>::from_deps(state2.as_ref()).await }
            );

            let Dep(db) = db_result.unwrap();
            let Dep(http) = http_result.unwrap();

            assert_eq!(db.connection_string(), "postgres://concurrent");
            assert_eq!(http.base_url(), "https://concurrent.example.com");
        }

        #[tokio::test]
        async fn test_dep_extraction_from_shared_state() {
            // Test extraction from Arc<State> pattern
            let state = Arc::new(ProductionWorkerState {
                db_pool: DbConnectionPool::new("postgres://shared", 100),
                http_client: HttpClient::new("https://shared.api.com", 60),
            });

            // Multiple extractions from the same Arc<State>
            let Dep(db1) = Dep::<DbConnectionPool>::from_deps(state.as_ref())
                .await
                .unwrap();
            let Dep(db2) = Dep::<DbConnectionPool>::from_deps(state.as_ref())
                .await
                .unwrap();
            let Dep(http) = Dep::<HttpClient>::from_deps(state.as_ref()).await.unwrap();

            // All extractions should succeed
            assert_eq!(db1.connection_string(), "postgres://shared");
            assert_eq!(db2.connection_string(), "postgres://shared");
            assert_eq!(http.base_url(), "https://shared.api.com");

            // db1 and db2 should be independent clones
            assert!(Arc::ptr_eq(&db1.inner, &db2.inner));
        }

        // ====================================================================
        // Debug and Clone trait tests
        // ====================================================================

        #[test]
        fn test_dep_debug_impl() {
            let dep = Dep("test_value".to_string());
            let debug_str = format!("{:?}", dep);
            assert!(debug_str.contains("Dep"));
            assert!(debug_str.contains("test_value"));
        }

        #[test]
        fn test_dep_clone_impl() {
            let dep1 = Dep("original".to_string());
            let dep2 = dep1.clone();

            assert_eq!(dep1.0, dep2.0);
            assert_eq!(dep1.0, "original");
            assert_eq!(dep2.0, "original");
        }

        #[test]
        fn test_dep_clone_independence() {
            // Verify cloned Dep values are independent for non-Arc types
            let mut dep1 = Dep("original".to_string());
            let dep2 = dep1.clone();

            dep1.0.push_str("_modified");

            assert_eq!(dep1.0, "original_modified");
            assert_eq!(dep2.0, "original"); // Unchanged
        }

        // ====================================================================
        // Real-world infrastructure patterns
        // ====================================================================

        /// Simulates a cache client
        #[derive(Clone)]
        struct CacheClient {
            host: String,
        }

        /// Simulates a message queue client
        #[derive(Clone)]
        struct MessageQueue {
            broker_url: String,
        }

        /// Simulates a metrics collector
        #[derive(Clone)]
        struct MetricsCollector {
            endpoint: String,
        }

        /// Full infrastructure state with many dependencies
        struct InfrastructureState {
            db: DbConnectionPool,
            cache: CacheClient,
            queue: MessageQueue,
            metrics: MetricsCollector,
            http: HttpClient,
        }

        impl AsRef<DbConnectionPool> for InfrastructureState {
            fn as_ref(&self) -> &DbConnectionPool {
                &self.db
            }
        }

        impl AsRef<CacheClient> for InfrastructureState {
            fn as_ref(&self) -> &CacheClient {
                &self.cache
            }
        }

        impl AsRef<MessageQueue> for InfrastructureState {
            fn as_ref(&self) -> &MessageQueue {
                &self.queue
            }
        }

        impl AsRef<MetricsCollector> for InfrastructureState {
            fn as_ref(&self) -> &MetricsCollector {
                &self.metrics
            }
        }

        impl AsRef<HttpClient> for InfrastructureState {
            fn as_ref(&self) -> &HttpClient {
                &self.http
            }
        }

        #[tokio::test]
        async fn test_dep_full_infrastructure_extraction() {
            // Simulates a real worker with many infrastructure dependencies
            let state = InfrastructureState {
                db: DbConnectionPool::new("postgres://prod:5432/main", 50),
                cache: CacheClient {
                    host: "redis://cache:6379".to_string(),
                },
                queue: MessageQueue {
                    broker_url: "amqp://rabbitmq:5672".to_string(),
                },
                metrics: MetricsCollector {
                    endpoint: "http://prometheus:9090".to_string(),
                },
                http: HttpClient::new("https://api.internal.com", 30),
            };

            // Extract all dependencies
            let Dep(db) = Dep::<DbConnectionPool>::from_deps(&state).await.unwrap();
            let Dep(cache) = Dep::<CacheClient>::from_deps(&state).await.unwrap();
            let Dep(queue) = Dep::<MessageQueue>::from_deps(&state).await.unwrap();
            let Dep(metrics) = Dep::<MetricsCollector>::from_deps(&state).await.unwrap();
            let Dep(http) = Dep::<HttpClient>::from_deps(&state).await.unwrap();

            assert_eq!(db.connection_string(), "postgres://prod:5432/main");
            assert_eq!(cache.host, "redis://cache:6379");
            assert_eq!(queue.broker_url, "amqp://rabbitmq:5672");
            assert_eq!(metrics.endpoint, "http://prometheus:9090");
            assert_eq!(http.base_url(), "https://api.internal.com");
        }

        #[tokio::test]
        async fn test_dep_selective_extraction() {
            // A task might only need some dependencies
            let state = InfrastructureState {
                db: DbConnectionPool::new("postgres://localhost", 10),
                cache: CacheClient {
                    host: "redis://localhost".to_string(),
                },
                queue: MessageQueue {
                    broker_url: "amqp://localhost".to_string(),
                },
                metrics: MetricsCollector {
                    endpoint: "http://localhost:9090".to_string(),
                },
                http: HttpClient::new("http://localhost:8080", 5),
            };

            // Task only needs db and cache
            let Dep(db) = Dep::<DbConnectionPool>::from_deps(&state).await.unwrap();
            let Dep(cache) = Dep::<CacheClient>::from_deps(&state).await.unwrap();

            assert_eq!(db.connection_string(), "postgres://localhost");
            assert_eq!(cache.host, "redis://localhost");

            // Other dependencies are available but not extracted
            // This demonstrates that tasks only pay for what they use
        }

        // ====================================================================
        // Option<Dep<T>> additional tests
        // ====================================================================

        /// State that only provides some dependencies
        struct PartialState {
            db: DbConnectionPool,
            // No cache, queue, etc.
        }

        impl AsRef<DbConnectionPool> for PartialState {
            fn as_ref(&self) -> &DbConnectionPool {
                &self.db
            }
        }

        // Note: PartialState does NOT implement AsRef<CacheClient>

        #[tokio::test]
        async fn test_option_dep_when_state_provides_dependency() {
            let state = PartialState {
                db: DbConnectionPool::new("postgres://partial", 5),
            };

            // DbConnectionPool is available
            let result: Option<Dep<DbConnectionPool>> = Option::from_deps(&state).await.unwrap();
            assert!(result.is_some());
            assert_eq!(result.unwrap().0.connection_string(), "postgres://partial");
        }

        // ====================================================================
        // Infallible rejection tests
        // ====================================================================

        #[tokio::test]
        async fn test_dep_infallible_rejection() {
            // Dep<T> has Rejection = Infallible, meaning extraction cannot fail
            // if the state implements AsRef<T>
            let state = ProductionWorkerState {
                db_pool: DbConnectionPool::new("postgres://infallible", 1),
                http_client: HttpClient::new("http://infallible", 1),
            };

            // This will always succeed - the type system guarantees it
            let result = Dep::<DbConnectionPool>::from_deps(&state).await;
            assert!(result.is_ok());
        }
    }
}
