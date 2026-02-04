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

mod dag;
mod dispatcher;
mod error;
mod events;
#[allow(dead_code)]
mod executor;
mod extractors;
#[allow(dead_code)]
mod orchestration;
mod registry;
mod runtime;
#[allow(dead_code)]
mod scheduler;
mod schema;
#[allow(dead_code)]
mod state;
#[allow(dead_code)]
mod storage;
mod task_context;
mod task_registry;
#[cfg(any(test, feature = "integration"))]
pub mod test_utils;
#[allow(dead_code)]
mod transport;
mod trigger;
mod types;
#[allow(dead_code)]
mod worker;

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

// Re-export registry types needed by proc macros and external consumers
pub use registry::{
    DagBuildError, DagBuilder, DagDefinition, DagRegistration, TriggerRegistration, Version,
    VersionParseError,
};

// Re-export runtime types at crate root for convenience
#[cfg(feature = "postgres-backend")]
pub use runtime::PostgresConfig;
pub use runtime::{
    InMemoryConfig, LocalExecutorConfig, Orchestrator, OrchestratorBuilder, OrchestratorError,
};

// Re-export backend, executor, and transport types needed to parameterize Orchestrator<B, E>
pub use executor::LocalExecutor;
pub use storage::InMemoryBackend;
#[cfg(feature = "postgres-backend")]
pub use storage::PostgresBackend;
pub use transport::{ChannelClientFactory, ChannelServerTransport};

// Re-export types that are part of the public API (returned by Orchestrator methods)
pub use scheduler::{DagExecution, DagStatus};
pub use state::{TaskState, TaskStatus};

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
