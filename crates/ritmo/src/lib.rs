//! Pergamini Orchestrator - Generic DAG executor
//!
//! This crate provides a generic DAG (Directed Acyclic Graph) executor for
//! running tasks with dependencies, retries, and event-based communication.
//!
//! The orchestrator is completely abstract - it knows nothing about tenants,
//! resources, or provisioning. It only knows about tasks, dependencies, and
//! events with opaque JSON payloads.
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
//!
//! #[dag(name = "provision", version = "1.0")]
//! pub struct ProvisionDag {
//!     pub tenant_id: Uuid,
//! }
//!
//! #[task(dag = ProvisionDag)]
//! async fn create_database(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
//!     Ok(serde_json::json!({"database": "created"}))
//! }
//!
//! #[task(dag = ProvisionDag, depends_on = [create_database])]
//! async fn run_migrations(ctx: &ProvisionDag, events: EventSender) -> TaskResult {
//!     Ok(serde_json::json!({"migrations": "complete"}))
//! }
//! ```

pub mod dag;
pub mod dispatcher;
pub mod error;
pub mod events;
pub mod executor;
pub mod extractors;
mod orchestration;
pub mod registry;
pub mod scheduler;
pub mod schema;
pub mod state;
pub mod storage;
pub mod task_context;
pub mod task_registry;
#[cfg(any(test, feature = "integration"))]
pub mod test_utils;
pub mod transport;
pub mod trigger;
pub mod types;
pub mod worker;

pub use dag::*;
pub use dispatcher::{
    ChannelDispatch, ChannelTriggerReceiver, DispatchError, DispatchTransport, Dispatcher,
    ExecutionId, NoTriggerReceiver, TriggerEvent, TriggerReceiver,
};
pub use error::*;
pub use events::*;
pub use extractors::{Dep, FromDeps, FromTaskContext, Input, InputError};
pub use schema::{OutputSchema, SchemaError, SchemaField, SchemaType, TaskOutput, TriggerOutput};
pub use task_context::TaskContext;
pub use task_registry::*;
pub use trigger::{Trigger, TriggerContext, TriggerError};
pub use types::*;

// Re-export orchestration items for integration tests
pub use orchestration::{
    get_input_schema_mismatch_tasks, get_schema_mismatch_tasks, validate_compatibility,
    DAG_EXECUTIONS_COLLECTION, TASK_STATES_COLLECTION,
};

// Re-export registry types at crate root for convenience
pub use registry::{
    find_trigger_registration_for_dag, get_global_registry, DagBuildError, DagBuilder,
    DagDefinition, DagRegistration, DagRegistry, TriggerRegistration, Version, VersionParseError,
};

// Re-export inventory for use by proc macros
pub use inventory;

// Re-export the proc macros
pub use pergamini_orchestrator_macros::dag;
pub use pergamini_orchestrator_macros::rollback_task;
pub use pergamini_orchestrator_macros::task;
pub use pergamini_orchestrator_macros::FromDeps;
pub use pergamini_orchestrator_macros::TaskOutput;
pub use pergamini_orchestrator_macros::TriggerOutput;

/// Marker trait for rollback tasks.
///
/// This trait is automatically implemented by the `#[rollback_task]` macro.
/// It enables compile-time validation that forward tasks only reference
/// actual rollback tasks via their `rollback` attribute.
pub trait RollbackTask {
    /// Marker constant to identify rollback tasks.
    const IS_ROLLBACK: bool = true;
}

/// Trait to associate a DAG with its worker state type.
///
/// This trait is automatically implemented by the `#[dag]` macro when the
/// `state` attribute is provided. It enables `#[task]` macros to know what
/// type to downcast worker state to for `Dep<T>` extraction.
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::{dag, Dep};
///
/// #[derive(Clone)]
/// struct MyWorkerState {
///     db: DbPool,
///     cloud: CloudProvider,
/// }
///
/// // The `state` attribute generates HasWorkerState impl
/// #[dag(name = "provision", version = "1.0", state = MyWorkerState)]
/// struct ProvisionDag {
///     tenant_id: String,
/// }
///
/// // Tasks can now use Dep<T> to extract dependencies from worker state
/// #[task(dag = ProvisionDag)]
/// async fn create_database(
///     ctx: TaskContext<ProvisionDag>,
///     Dep(db): Dep<DbPool>,
/// ) -> TaskResult<Output> {
///     // db is extracted from MyWorkerState via AsRef<DbPool>
/// }
/// ```
///
/// # Note
///
/// Only DAGs that declare a `state` type implement this trait. Tasks using
/// `Dep<T>` parameters require this trait bound, which results in a clear
/// compile-time error if the DAG doesn't have a state type.
pub trait HasWorkerState {
    /// The worker state type for this DAG.
    ///
    /// The state type must implement `AsRef<T>` for each dependency type `T`
    /// that tasks want to extract via `Dep<T>`.
    type State: Send + Sync + 'static;
}
