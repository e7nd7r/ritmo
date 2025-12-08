//! Proc macros for pergamini-orchestrator DAG definitions.
//!
//! This crate provides the `#[dag]` and `#[task]` attribute macros for defining
//! DAGs and their tasks.

use proc_macro::TokenStream;
use proc_macro_error2::proc_macro_error;
use syn::{parse_macro_input, DeriveInput, ItemFn};

mod dag;
mod payload;
mod task;

/// Define a DAG struct with metadata and auto-generated `into_dag()` method.
///
/// # Attributes
///
/// - `name` - Required. The name of the DAG (e.g., "provision").
/// - `version` - Required. Semantic version for recovery compatibility (e.g., "1.0").
/// - `retry` - Optional. Maximum retry attempts for the DAG (default: 1).
/// - `idempotent` - Optional. Whether the DAG is idempotent (default: false).
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::dag;
///
/// #[dag(name = "provision", version = "1.0", retry = 2)]
/// pub struct ProvisionDag {
///     pub tenant_id: Uuid,
///     pub neon: NeonClient,
/// }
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
