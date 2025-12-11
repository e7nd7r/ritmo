//! Proc macros for pergamini-orchestrator DAG definitions.
//!
//! This crate provides the `#[dag]` and `#[task]` attribute macros for defining
//! DAGs and their tasks.

use proc_macro::TokenStream;
use proc_macro_error2::proc_macro_error;
use syn::{parse_macro_input, DeriveInput, ItemFn};

mod dag;
mod payload;
mod rollback_task;
mod schema;
mod task;
mod task_output;

/// Define a DAG struct with metadata, auto-generated `into_dag()` method, and registry integration.
///
/// # Attributes
///
/// - `name` - Required. The name of the DAG (e.g., "provision").
/// - `version` - Required. Semantic version in MAJOR.MINOR format (e.g., "1.0", "2.5").
/// - `retry` - Optional. Maximum retry attempts for the DAG (default: 1).
/// - `idempotent` - Optional. Whether the DAG is idempotent (default: false).
/// - `auto_register` - Optional. Whether to auto-register with `DagRegistry` (default: true).
///   When enabled, the struct must implement `serde::Deserialize`.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::dag;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// #[dag(name = "provision", version = "1.0", retry = 2)]
/// pub struct ProvisionDag {
///     pub tenant_id: String,
///     pub region: String,
/// }
/// ```
///
/// # Auto-Registration
///
/// By default, the macro generates a `DagBuilder` implementation and registers it with
/// the global `DagRegistry` at link time. This enables:
/// - Version resolution for new runs, retries, and resumes
/// - Automatic DAG discovery via `get_global_registry()`
/// - Building DAGs from JSON payloads
///
/// To disable auto-registration (e.g., for test DAGs):
///
/// ```ignore
/// #[dag(name = "test_dag", version = "1.0", auto_register = false)]
/// pub struct TestDag { ... }
/// ```
///
/// # Generated Code
///
/// The macro generates:
///
/// ```ignore
/// impl ProvisionDag {
///     pub const DAG_NAME: &'static str = "provision";
///     pub const DAG_VERSION: &'static str = "1.0";
///     pub const MAX_RETRY: u32 = 2;
///     pub const IS_IDEMPOTENT: bool = false;
///
///     pub fn into_dag(self) -> pergamini_orchestrator::Dag { ... }
/// }
///
/// // When auto_register = true (default):
/// pub struct ProvisionDagBuilder;
/// impl DagBuilder for ProvisionDagBuilder { ... }
/// inventory::submit!(DagRegistration { ... });
/// ```
#[proc_macro_attribute]
#[proc_macro_error]
pub fn dag(attr: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as dag::DagArgs);
    let input = parse_macro_input!(item as DeriveInput);

    dag::expand_dag(args, input)
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}

/// Define a task function that is registered with a DAG.
///
/// # Attributes
///
/// - `dag` - Required. The DAG struct type this task belongs to.
/// - `name` - Optional. Custom task name (defaults to function name).
/// - `depends_on` - Optional. List of task names this task depends on.
/// - `rollback_for` - Optional. If this is a rollback task, the forward task name.
/// - `retry` - Optional. Override the retry count for this task.
/// - `retry_strategy` - Optional. Retry strategy: "none", "quick", "patient", "default".
/// - `deprecated_in` - Optional. Version in which this task was deprecated.
/// - `output_schema` - Optional. Schema for validating task output on resume.
///
/// # Output Schema
///
/// Use `output_schema` to define the expected structure of the task's return value.
/// This schema is used during resume to validate that completed task results are
/// compatible with the current DAG version.
///
/// ```ignore
/// #[task(
///     dag = ProvisionDag,
///     output_schema = {
///         db_url: string,
///         port: number,
///         enabled: boolean,
///         tags: [string],
///         metadata: {
///             created_by: string,
///             version: number,
///         },
///         config?: object,  // optional field
///     }
/// )]
/// ```
///
/// Supported types:
/// - `string`, `number`, `boolean`, `null` - primitive types
/// - `[T]` - typed array (e.g., `[string]`, `[{id: string}]`)
/// - `{ field: type, ... }` - nested object
/// - `object`, `array` - any object/array (untyped)
/// - `field?` - optional field (can be missing or null)
///
/// # Payload Attribute
///
/// Use the `#[payload]` helper attribute to define the initial JSON payload:
///
/// ```ignore
/// #[task(dag = ProvisionDag)]
/// #[payload(tenant_id = ctx.tenant_id, resource_type = "neon_database")]
/// pub async fn create_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
///     // ... task implementation
/// }
/// ```
///
/// Supported payload values:
/// - Context field access: `ctx.field_name`, `ctx.nested.field`
/// - String literals: `"value"`
/// - Number literals: `42`, `3.14`
/// - Boolean literals: `true`, `false`
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{task, EventSender, TaskResult};
///
/// #[task(dag = ProvisionDag, depends_on = [create_database])]
/// pub async fn run_migrations(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
///     // ... task implementation
///     Ok(serde_json::json!({"status": "done"}))
/// }
///
/// #[task(dag = ProvisionDag, rollback_for = create_database)]
/// pub async fn delete_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
///     // ... rollback implementation
///     Ok(serde_json::json!({}))
/// }
/// ```
///
/// # Generated Code
///
/// The macro generates an `inventory::submit!` call that registers the task:
///
/// ```ignore
/// inventory::submit! {
///     TaskRegistration {
///         dag_type_id: std::any::TypeId::of::<ProvisionDag>(),
///         task_name: "run_migrations",
///         depends_on: &["create_database"],
///         rollback_for: None,
///         retry_config: RetryConfig::default(),
///         factory: |ctx, events| { ... },
///         payload_factory: |ctx| { json!({...}) },
///     }
/// }
/// ```
#[proc_macro_attribute]
#[proc_macro_error]
pub fn task(attr: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as task::TaskArgs);
    let input = parse_macro_input!(item as ItemFn);

    task::expand_task(args, input)
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}

/// Define a rollback task function that is registered with a DAG.
///
/// Rollback tasks are special tasks that:
/// - Are only executed during the rollback phase (not during forward execution)
/// - Are implicitly idempotent (safe to re-run multiple times)
/// - Cannot have dependencies or their own rollback tasks
/// - Are referenced by forward tasks via the `rollback` attribute
///
/// # Attributes
///
/// - `dag` - Required. The DAG struct type this task belongs to.
/// - `name` - Optional. Custom task name (defaults to function name).
/// - `retry` - Optional. Override the retry count for this task.
/// - `retry_strategy` - Optional. Retry strategy: "none", "quick", "patient", "default".
/// - `output_schema` - Optional. Schema for validating task output on resume.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{rollback_task, EventSender, TaskResult};
///
/// #[rollback_task(dag = ProvisionDag)]
/// pub async fn delete_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
///     // Undo create_database - safe to call multiple times
///     Ok(serde_json::json!({}))
/// }
///
/// // Forward task references the rollback task
/// #[task(dag = ProvisionDag, rollback = delete_database)]
/// pub async fn create_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
///     Ok(serde_json::json!({"db_id": "..."}))
/// }
/// ```
#[proc_macro_attribute]
#[proc_macro_error]
pub fn rollback_task(attr: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as rollback_task::RollbackTaskArgs);
    let input = parse_macro_input!(item as ItemFn);

    rollback_task::expand_rollback_task(args, input)
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}

/// Derive macro for generating `TaskOutput` implementation from a struct.
///
/// This macro generates an `output_schema()` method that builds an `OutputSchema`
/// from the struct's fields with automatic type mapping.
///
/// # Type Mappings
///
/// | Rust Type | Schema Type |
/// |-----------|-------------|
/// | `String`, `&str` | `String` |
/// | `i8`..`i64`, `u8`..`u64`, `f32`, `f64` | `Number` |
/// | `bool` | `Boolean` |
/// | `Vec<T>` | `Array(T)` |
/// | `Option<T>` | optional field with inner type |
/// | `serde_json::Value` | `AnyObject` |
/// | Other types | calls `T::output_schema().root` (nested structs) |
///
/// # Example
///
/// ```ignore
/// use serde::Serialize;
/// use pergamini_orchestrator::TaskOutput;
///
/// #[derive(Serialize, TaskOutput)]
/// struct DbOutput {
///     db_url: String,
///     port: u32,
///     enabled: bool,
///     tags: Vec<String>,
///     config: Option<serde_json::Value>,
/// }
///
/// // Generated implementation:
/// // impl TaskOutput for DbOutput {
/// //     fn output_schema() -> OutputSchema {
/// //         OutputSchema::object([
/// //             ("db_url", SchemaField::required(SchemaType::String)),
/// //             ("port", SchemaField::required(SchemaType::Number)),
/// //             ("enabled", SchemaField::required(SchemaType::Boolean)),
/// //             ("tags", SchemaField::required(SchemaType::Array(Box::new(SchemaType::String)))),
/// //             ("config", SchemaField::optional(SchemaType::AnyObject)),
/// //         ])
/// //     }
/// // }
/// ```
///
/// # Nested Structs
///
/// Types that also derive `TaskOutput` can be nested:
///
/// ```ignore
/// #[derive(Serialize, TaskOutput)]
/// struct Metadata {
///     created_by: String,
///     version: u32,
/// }
///
/// #[derive(Serialize, TaskOutput)]
/// struct DbOutput {
///     db_url: String,
///     metadata: Metadata,  // Nested struct
/// }
/// ```
#[proc_macro_derive(TaskOutput, attributes(task_output))]
#[proc_macro_error]
pub fn derive_task_output(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);

    task_output::expand_task_output(input)
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}

/// Derive macro for generating `TriggerOutput` implementation from a struct.
///
/// This macro is identical to [`TaskOutput`](macro@TaskOutput) but implements
/// the `TriggerOutput` trait instead. Use it for trigger output types that are
/// fed to root tasks.
///
/// # Example
///
/// ```ignore
/// use serde::Serialize;
/// use pergamini_orchestrator::TriggerOutput;
///
/// #[derive(Serialize, TriggerOutput)]
/// struct CreateAccountOutput {
///     account_id: Uuid,
///     name: String,
///     region: String,
/// }
/// ```
///
/// See [`TaskOutput`](macro@TaskOutput) for details on type mappings and nested structs.
#[proc_macro_derive(TriggerOutput, attributes(trigger_output))]
#[proc_macro_error]
pub fn derive_trigger_output(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);

    task_output::expand_trigger_output(input)
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}
