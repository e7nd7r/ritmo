//! Task registration for auto-discovery of DAG tasks.
//!
//! This module provides the infrastructure for tasks to self-register at link time
//! using the `inventory` crate. The `#[task]` proc macro uses this to automatically
//! register tasks with their DAG.

use std::any::{Any, TypeId};
use std::sync::Arc;

use futures::future::BoxFuture;

use crate::schema::OutputSchema;
use crate::{EventSender, RetryConfig, TaskResult};

/// Type alias for output schema factory functions.
///
/// This is a function pointer to allow OutputSchema creation in static contexts.
/// Returns `None` if the task has no declared output schema.
pub type OutputSchemaFactory = fn() -> Option<OutputSchema>;

/// Type alias for task factory functions.
///
/// A factory takes the DAG context and an EventSender, and returns a
/// boxed future that produces a TaskResult.
pub type TaskFactory = fn(
    Arc<dyn Any + Send + Sync>,
    EventSender,
) -> BoxFuture<'static, TaskResult<serde_json::Value>>;

/// Type alias for payload factory functions.
///
/// A payload factory takes the DAG context and returns a JSON value
/// to use as the initial task payload.
pub type PayloadFactory = fn(&dyn Any) -> serde_json::Value;

/// Type alias for retry config factory functions.
///
/// This is a function pointer to allow RetryConfig creation in static contexts,
/// since Duration::from_secs() is not const in stable Rust.
pub type RetryConfigFactory = fn() -> RetryConfig;

/// Registration entry for a task.
///
/// Each `#[task]` macro invocation creates a `TaskRegistration` that is
/// collected at link time via `inventory`. The `#[dag]` macro's `into_dag()`
/// method queries these registrations to build the DAG.
pub struct TaskRegistration {
    /// TypeId of the DAG struct this task belongs to.
    pub dag_type_id: TypeId,

    /// Name of the task (defaults to function name).
    pub task_name: &'static str,

    /// Names of tasks this task depends on.
    pub depends_on: &'static [&'static str],

    /// The rollback task for this forward task (required for non-idempotent tasks).
    ///
    /// When a DAG needs to roll back, this task will be executed to undo
    /// the effects of the forward task. For idempotent tasks, this can be `None`.
    pub rollback_task: Option<&'static str>,

    /// Version in which this task was deprecated (e.g., "1.5").
    ///
    /// Deprecated tasks generate compile-time warnings and should be removed
    /// in the next major version. The deprecation version helps track when
    /// a task was marked for removal.
    pub deprecated_in: Option<&'static str>,

    /// Whether this task is idempotent (can be safely re-run).
    ///
    /// Idempotent tasks can be re-executed without side effects if they've
    /// already completed. Non-idempotent tasks require a rollback task
    /// to enable safe re-runs during DAG recovery.
    ///
    /// Default is `false` - tasks are assumed non-idempotent unless explicitly
    /// marked with `idempotent = true`.
    pub is_idempotent: bool,

    /// Whether this task is a rollback task.
    ///
    /// Rollback tasks:
    /// - Are only executed during the rollback phase (not during forward execution)
    /// - Are implicitly idempotent (safe to re-run)
    /// - Cannot have dependencies or their own rollback tasks
    /// - Are created using the `#[rollback_task]` macro
    ///
    /// Default is `false` - tasks are assumed to be forward tasks unless created
    /// with the `#[rollback_task]` macro.
    pub is_rollback: bool,

    /// Whether this task should always be re-run on resume.
    ///
    /// When `true`, this task will be reset to `Pending` during resume even if
    /// it completed successfully. Use this for tasks that must always fetch
    /// fresh data (e.g., configuration, tokens, external state).
    ///
    /// Default is `false` - completed tasks are preserved on resume.
    pub always_rerun: bool,

    /// Factory function that creates the retry configuration for this task.
    ///
    /// This is a function pointer rather than a value because `RetryConfig`
    /// contains `Duration` which cannot be constructed in const/static contexts.
    pub retry_config: RetryConfigFactory,

    /// Factory function that creates the task's future.
    ///
    /// The factory receives:
    /// - The DAG context (as `Arc<dyn Any + Send + Sync>`)
    /// - An `EventSender` for emitting messages
    ///
    /// Returns a boxed future that produces a `TaskResult`.
    pub factory: TaskFactory,

    /// Factory function that creates the initial payload for this task.
    ///
    /// The payload is sent with `TaskStarted` and merged with the task's
    /// return value on `TaskCompleted`.
    pub payload_factory: PayloadFactory,

    /// Factory function that creates the output schema for this task.
    ///
    /// Returns `Some(OutputSchema)` if the task declares an output schema,
    /// or `None` if no schema is declared. Used during resume validation
    /// to ensure completed task results match the expected schema.
    pub output_schema: OutputSchemaFactory,
}

// SAFETY: TaskRegistration contains only 'static references and function pointers,
// which are inherently Send + Sync.
unsafe impl Send for TaskRegistration {}
unsafe impl Sync for TaskRegistration {}

// Collect all TaskRegistrations at link time
inventory::collect!(TaskRegistration);

/// Get all registered tasks for a specific DAG type.
///
/// # Example
///
/// ```ignore
/// let registrations = get_registrations_for::<MyDag>();
/// for reg in registrations {
///     println!("Task: {}", reg.task_name);
/// }
/// ```
pub fn get_registrations_for<T: 'static>() -> impl Iterator<Item = &'static TaskRegistration> {
    let type_id = TypeId::of::<T>();
    inventory::iter::<TaskRegistration>
        .into_iter()
        .filter(move |reg| reg.dag_type_id == type_id)
}

/// Get all registered tasks (for debugging/introspection).
pub fn get_all_registrations() -> impl Iterator<Item = &'static TaskRegistration> {
    inventory::iter::<TaskRegistration>.into_iter()
}

/// Get a specific task registration by DAG type and task name.
pub fn get_registration_by_name<T: 'static>(task_name: &str) -> Option<&'static TaskRegistration> {
    get_registrations_for::<T>().find(|reg| reg.task_name == task_name)
}

/// Get the rollback task name for a given forward task.
///
/// Returns `Some(rollback_task_name)` if the forward task has a rollback task defined.
pub fn get_rollback_task_for<T: 'static>(forward_task_name: &str) -> Option<&'static str> {
    get_registrations_for::<T>()
        .find(|reg| reg.task_name == forward_task_name)
        .and_then(|reg| reg.rollback_task)
}

/// Count registered tasks for a DAG type.
pub fn count_registrations_for<T: 'static>() -> usize {
    get_registrations_for::<T>().count()
}

/// Builder for creating TaskRegistration instances.
///
/// This is used by the proc macro to construct registrations with
/// a fluent API.
/// Default output schema factory that returns None.
fn no_output_schema() -> Option<OutputSchema> {
    None
}

pub struct TaskRegistrationBuilder {
    dag_type_id: TypeId,
    task_name: &'static str,
    depends_on: &'static [&'static str],
    rollback_task: Option<&'static str>,
    deprecated_in: Option<&'static str>,
    is_idempotent: bool,
    is_rollback: bool,
    always_rerun: bool,
    retry_config: RetryConfigFactory,
    factory: Option<TaskFactory>,
    payload_factory: Option<PayloadFactory>,
    output_schema: OutputSchemaFactory,
}

impl TaskRegistrationBuilder {
    /// Create a new builder for a task in the specified DAG type.
    pub fn new<T: 'static>(task_name: &'static str) -> Self {
        Self {
            dag_type_id: TypeId::of::<T>(),
            task_name,
            depends_on: &[],
            rollback_task: None,
            deprecated_in: None,
            is_idempotent: false,
            is_rollback: false,
            always_rerun: false,
            retry_config: RetryConfig::default,
            factory: None,
            payload_factory: None,
            output_schema: no_output_schema,
        }
    }

    /// Set the task dependencies.
    pub fn depends_on(mut self, deps: &'static [&'static str]) -> Self {
        self.depends_on = deps;
        self
    }

    /// Set the rollback task for this forward task.
    pub fn rollback_task(mut self, rollback_task_name: &'static str) -> Self {
        self.rollback_task = Some(rollback_task_name);
        self
    }

    /// Mark this task as deprecated in a specific version.
    pub fn deprecated_in(mut self, version: &'static str) -> Self {
        self.deprecated_in = Some(version);
        self
    }

    /// Mark this task as idempotent (can be safely re-run).
    pub fn idempotent(mut self, is_idempotent: bool) -> Self {
        self.is_idempotent = is_idempotent;
        self
    }

    /// Mark this task as a rollback task.
    pub fn rollback(mut self, is_rollback: bool) -> Self {
        self.is_rollback = is_rollback;
        self
    }

    /// Mark this task to always re-run on resume.
    pub fn always_rerun(mut self, always_rerun: bool) -> Self {
        self.always_rerun = always_rerun;
        self
    }

    /// Set the retry configuration factory.
    pub fn retry_config(mut self, config: RetryConfigFactory) -> Self {
        self.retry_config = config;
        self
    }

    /// Set the task factory function.
    pub fn factory(mut self, f: TaskFactory) -> Self {
        self.factory = Some(f);
        self
    }

    /// Set the payload factory function.
    pub fn payload_factory(mut self, f: PayloadFactory) -> Self {
        self.payload_factory = Some(f);
        self
    }

    /// Set the output schema factory function.
    pub fn output_schema(mut self, f: OutputSchemaFactory) -> Self {
        self.output_schema = f;
        self
    }

    /// Build the TaskRegistration.
    ///
    /// # Panics
    ///
    /// Panics if `factory` or `payload_factory` were not set.
    pub fn build(self) -> TaskRegistration {
        TaskRegistration {
            dag_type_id: self.dag_type_id,
            task_name: self.task_name,
            depends_on: self.depends_on,
            rollback_task: self.rollback_task,
            deprecated_in: self.deprecated_in,
            is_idempotent: self.is_idempotent,
            is_rollback: self.is_rollback,
            always_rerun: self.always_rerun,
            retry_config: self.retry_config,
            factory: self.factory.expect("factory must be set"),
            payload_factory: self.payload_factory.expect("payload_factory must be set"),
            output_schema: self.output_schema,
        }
    }
}

/// Helper macro for creating a task factory function.
///
/// This wraps an async function to match the `factory` signature.
#[macro_export]
macro_rules! task_factory {
    ($dag_type:ty, $task_fn:path) => {
        |ctx: std::sync::Arc<dyn std::any::Any + Send + Sync>,
         events: $crate::EventSender|
         -> futures::future::BoxFuture<'static, $crate::TaskResult<serde_json::Value>> {
            Box::pin(async move {
                let ctx = ctx
                    .downcast_ref::<$dag_type>()
                    .expect("Invalid DAG context type");
                $task_fn(ctx, events).await
            })
        }
    };
}

/// Helper macro for creating a payload factory function.
///
/// This wraps a closure that takes the DAG context and returns JSON.
#[macro_export]
macro_rules! payload_factory {
    ($dag_type:ty, $expr:expr) => {
        |ctx: &dyn std::any::Any| -> serde_json::Value {
            let ctx = ctx
                .downcast_ref::<$dag_type>()
                .expect("Invalid DAG context type");
            $expr(ctx)
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Test DAG struct
    struct TestDag {
        tenant_id: String,
    }

    // Test task function
    async fn test_task(_ctx: &TestDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({"status": "done"}))
    }

    fn make_test_factory() -> fn(
        Arc<dyn Any + Send + Sync>,
        EventSender,
    ) -> BoxFuture<'static, TaskResult<serde_json::Value>> {
        |ctx, events| {
            Box::pin(async move {
                let ctx = ctx.downcast_ref::<TestDag>().expect("Invalid context");
                test_task(ctx, events).await
            })
        }
    }

    fn make_test_payload_factory() -> fn(&dyn Any) -> serde_json::Value {
        |ctx| {
            let ctx = ctx.downcast_ref::<TestDag>().expect("Invalid context");
            json!({"tenant_id": ctx.tenant_id})
        }
    }

    fn retry_config_5_attempts() -> RetryConfig {
        RetryConfig::with_max_attempts(5)
    }

    #[test]
    fn test_task_registration_builder() {
        let reg = TaskRegistrationBuilder::new::<TestDag>("my_task")
            .depends_on(&["task_a", "task_b"])
            .rollback_task("my_rollback_task")
            .retry_config(retry_config_5_attempts)
            .factory(make_test_factory())
            .payload_factory(make_test_payload_factory())
            .build();

        assert_eq!(reg.task_name, "my_task");
        assert_eq!(reg.depends_on, &["task_a", "task_b"]);
        assert_eq!(reg.rollback_task, Some("my_rollback_task"));
        assert_eq!((reg.retry_config)().max_attempts, 5);
        assert_eq!(reg.dag_type_id, TypeId::of::<TestDag>());
    }

    #[test]
    fn test_task_registration_builder_defaults() {
        let reg = TaskRegistrationBuilder::new::<TestDag>("simple_task")
            .factory(make_test_factory())
            .payload_factory(make_test_payload_factory())
            .build();

        assert_eq!(reg.task_name, "simple_task");
        assert!(reg.depends_on.is_empty());
        assert!(reg.rollback_task.is_none());
        assert_eq!((reg.retry_config)().max_attempts, 3); // default
    }

    #[test]
    #[should_panic(expected = "factory must be set")]
    fn test_task_registration_builder_missing_factory() {
        let _ = TaskRegistrationBuilder::new::<TestDag>("my_task")
            .payload_factory(make_test_payload_factory())
            .build();
    }

    #[test]
    #[should_panic(expected = "payload_factory must be set")]
    fn test_task_registration_builder_missing_payload_factory() {
        let _ = TaskRegistrationBuilder::new::<TestDag>("my_task")
            .factory(make_test_factory())
            .build();
    }

    #[tokio::test]
    async fn test_task_registration_factory_execution() {
        let reg = TaskRegistrationBuilder::new::<TestDag>("my_task")
            .factory(make_test_factory())
            .payload_factory(make_test_payload_factory())
            .build();

        let ctx = Arc::new(TestDag {
            tenant_id: "test-123".to_string(),
        }) as Arc<dyn Any + Send + Sync>;

        // Create a dummy EventSender
        let (tx, _rx) = tokio::sync::mpsc::channel(10);
        let events = EventSender::new(
            uuid::Uuid::now_v7(),
            "test_dag",
            uuid::Uuid::now_v7(),
            "my_task",
            json!({}),
            tx,
        );

        let result = (reg.factory)(ctx, events).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), json!({"status": "done"}));
    }

    #[test]
    fn test_task_registration_payload_factory_execution() {
        let reg = TaskRegistrationBuilder::new::<TestDag>("my_task")
            .factory(make_test_factory())
            .payload_factory(make_test_payload_factory())
            .build();

        let ctx = TestDag {
            tenant_id: "test-456".to_string(),
        };

        let payload = (reg.payload_factory)(&ctx);
        assert_eq!(payload, json!({"tenant_id": "test-456"}));
    }

    // Note: Testing inventory::collect! requires actual link-time registration,
    // which is typically done via proc macros. The helper functions like
    // get_registrations_for() will work correctly when tasks are registered
    // via the #[task] macro.
}
