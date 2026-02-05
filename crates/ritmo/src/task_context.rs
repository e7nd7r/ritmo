//! Task execution context.
//!
//! Provides task metadata, DAG context, and input data to tasks during execution.

use std::sync::Arc;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::events::EventSender;

/// Context provided to tasks during execution.
///
/// `TaskContext<D>` is created by the scheduler and passed to tasks. Users don't
/// construct this directly - they receive it as a parameter in their task function.
///
/// Provides access to:
/// - Task metadata (execution ID, task name, attempt number)
/// - DAG context (the user-defined DAG struct)
/// - Event sender for emitting messages
/// - Raw input JSON from dependency outputs
/// - Cancellation checking via `is_cancelled()`
///
/// # Type Parameter
///
/// `D` is the user-defined DAG struct that holds DAG-level configuration.
///
/// # Example
///
/// ```ignore
/// #[task(dag = ProvisionDag, depends_on = [create_database])]
/// async fn run_migrations(
///     ctx: TaskContext<ProvisionDag>,
///     Input(input): Input<MigrationInput>,
/// ) -> TaskResult<MigrationOutput> {
///     // Access DAG context
///     let tenant_id = &ctx.dag().tenant_id;
///
///     // Access task metadata
///     println!("Execution: {}", ctx.execution_id());
///     println!("Task: {} (attempt {})", ctx.task_name(), ctx.attempt());
///
///     // Check for cancellation
///     if ctx.is_cancelled() {
///         return Err(TaskError::cancelled("task cancelled"));
///     }
///
///     // Emit events
///     ctx.events().message("progress", json!({"step": 1})).await?;
///
///     Ok(MigrationOutput { success: true })
/// }
/// ```
#[derive(Clone)]
pub struct TaskContext<D> {
    /// Unique identifier for this DAG execution instance.
    execution_id: Uuid,

    /// Name of the DAG being executed.
    dag_name: String,

    /// Version of the DAG being executed.
    dag_version: String,

    /// Name of this task within the DAG.
    task_name: String,

    /// Current attempt number (1-indexed).
    attempt: u32,

    /// Maximum number of attempts allowed.
    max_attempts: u32,

    /// The user-defined DAG context.
    dag: Arc<D>,

    /// Event sender for emitting messages.
    events: EventSender,

    /// Raw input JSON from dependency outputs.
    ///
    /// For root tasks, this contains the DAG payload, context fields, and execution metadata.
    /// For non-root tasks, this contains outputs from completed dependencies.
    input: serde_json::Value,

    /// Cancellation token for cooperative cancellation.
    ///
    /// When present, tasks can check `is_cancelled()` to detect cancellation
    /// requests and exit gracefully.
    cancellation_token: Option<CancellationToken>,
}

impl<D> TaskContext<D> {
    /// Create a new task context.
    ///
    /// This is called internally by the scheduler/executor and by the
    /// macro-generated factory code.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        execution_id: Uuid,
        dag_name: impl Into<String>,
        dag_version: impl Into<String>,
        task_name: impl Into<String>,
        attempt: u32,
        max_attempts: u32,
        dag: Arc<D>,
        events: EventSender,
        input: serde_json::Value,
    ) -> Self {
        Self {
            execution_id,
            dag_name: dag_name.into(),
            dag_version: dag_version.into(),
            task_name: task_name.into(),
            attempt,
            max_attempts,
            dag,
            events,
            input,
            cancellation_token: None,
        }
    }

    /// Add a cancellation token to this context.
    ///
    /// This is called by the Worker when setting up task execution with
    /// cancellation support.
    pub fn with_cancellation_token(mut self, token: CancellationToken) -> Self {
        self.cancellation_token = Some(token);
        self
    }

    /// Check if the task has been cancelled.
    ///
    /// Returns `true` if a cancellation token was provided and it has been
    /// signalled. Tasks should check this periodically and exit gracefully
    /// when cancelled.
    ///
    /// # Example
    ///
    /// ```ignore
    /// async fn my_task(ctx: TaskContext<MyDag>) -> TaskResult<Output> {
    ///     for item in items {
    ///         if ctx.is_cancelled() {
    ///             cleanup().await;
    ///             return Err(TaskError::cancelled("task cancelled"));
    ///         }
    ///         process(item).await?;
    ///     }
    ///     Ok(output)
    /// }
    /// ```
    pub fn is_cancelled(&self) -> bool {
        self.cancellation_token
            .as_ref()
            .map(|t| t.is_cancelled())
            .unwrap_or(false)
    }

    /// Get the unique execution ID for this DAG run.
    ///
    /// This is a UUIDv7 that uniquely identifies this execution instance.
    pub fn execution_id(&self) -> Uuid {
        self.execution_id
    }

    /// Get the name of the DAG being executed.
    pub fn dag_name(&self) -> &str {
        &self.dag_name
    }

    /// Get the version of the DAG being executed.
    pub fn dag_version(&self) -> &str {
        &self.dag_version
    }

    /// Get the name of this task.
    pub fn task_name(&self) -> &str {
        &self.task_name
    }

    /// Get the current attempt number (1-indexed).
    ///
    /// First attempt is 1, first retry is 2, etc.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Get the maximum number of attempts allowed for this task.
    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    /// Check if this is a retry attempt (not the first attempt).
    pub fn is_retry(&self) -> bool {
        self.attempt > 1
    }

    /// Get the user-defined DAG context.
    ///
    /// This provides access to DAG-level configuration and data.
    pub fn dag(&self) -> &D {
        &self.dag
    }

    /// Get an `Arc` reference to the DAG context.
    ///
    /// Useful when you need to share the DAG context across async boundaries.
    pub fn dag_arc(&self) -> Arc<D> {
        Arc::clone(&self.dag)
    }

    /// Get the event sender for emitting messages.
    ///
    /// Use this to emit progress updates, checkpoints, or other messages
    /// during task execution.
    pub fn events(&self) -> &EventSender {
        &self.events
    }

    /// Get the raw input JSON from dependency outputs.
    ///
    /// This is the merged JSON containing outputs from all completed dependencies.
    /// Use the `Input<T>` extractor for type-safe deserialization.
    pub fn input_raw(&self) -> &serde_json::Value {
        &self.input
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::sync::mpsc;

    #[derive(Debug, Clone)]
    struct TestDag {
        tenant_id: String,
    }

    fn create_test_events() -> EventSender {
        let (tx, _rx) = mpsc::channel(10);
        EventSender::new(
            Uuid::now_v7(),
            "test_dag",
            Uuid::now_v7(),
            "test_task",
            Uuid::now_v7(),
            json!({}),
            tx,
        )
    }

    #[test]
    fn test_task_context_accessors() {
        let execution_id = Uuid::now_v7();
        let dag = Arc::new(TestDag {
            tenant_id: "tenant-123".to_string(),
        });
        let events = create_test_events();
        let input = json!({"create_database": {"db_url": "postgres://..."}});

        let ctx = TaskContext::new(
            execution_id,
            "provision_dag",
            "1.0.0",
            "run_migrations",
            1,
            3,
            dag,
            events,
            input.clone(),
        );

        assert_eq!(ctx.execution_id(), execution_id);
        assert_eq!(ctx.dag_name(), "provision_dag");
        assert_eq!(ctx.dag_version(), "1.0.0");
        assert_eq!(ctx.task_name(), "run_migrations");
        assert_eq!(ctx.attempt(), 1);
        assert_eq!(ctx.max_attempts(), 3);
        assert!(!ctx.is_retry());
        assert_eq!(ctx.dag().tenant_id, "tenant-123");
        assert_eq!(ctx.input_raw(), &input);
    }

    #[test]
    fn test_task_context_is_retry() {
        let dag = Arc::new(TestDag {
            tenant_id: "t".to_string(),
        });
        let events = create_test_events();

        // First attempt - not a retry
        let ctx = TaskContext::new(
            Uuid::now_v7(),
            "dag",
            "1.0",
            "task",
            1,
            3,
            Arc::clone(&dag),
            events.clone(),
            json!({}),
        );
        assert!(!ctx.is_retry());

        // Second attempt - is a retry
        let ctx = TaskContext::new(
            Uuid::now_v7(),
            "dag",
            "1.0",
            "task",
            2,
            3,
            dag,
            events,
            json!({}),
        );
        assert!(ctx.is_retry());
    }

    #[test]
    fn test_task_context_dag_arc() {
        let dag = Arc::new(TestDag {
            tenant_id: "tenant-123".to_string(),
        });
        let events = create_test_events();

        let ctx = TaskContext::new(
            Uuid::now_v7(),
            "dag",
            "1.0",
            "task",
            1,
            3,
            Arc::clone(&dag),
            events,
            json!({}),
        );

        let dag_arc = ctx.dag_arc();
        assert!(Arc::ptr_eq(&dag_arc, &dag));
    }

    #[test]
    fn test_task_context_clone() {
        let dag = Arc::new(TestDag {
            tenant_id: "tenant-123".to_string(),
        });
        let events = create_test_events();

        let ctx = TaskContext::new(
            Uuid::now_v7(),
            "dag",
            "1.0",
            "task",
            1,
            3,
            dag,
            events,
            json!({"key": "value"}),
        );

        let cloned = ctx.clone();
        assert_eq!(cloned.dag_name(), ctx.dag_name());
        assert_eq!(cloned.dag().tenant_id, ctx.dag().tenant_id);
    }
}
