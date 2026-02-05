//! Error types for the Orchestrator runtime.

use thiserror::Error;
use uuid::Uuid;

use crate::scheduler::SchedulerError;
use crate::storage::StorageError;

/// Errors that can occur in the Orchestrator runtime.
#[derive(Debug, Error)]
pub enum OrchestratorError {
    /// Failed to connect to the storage backend.
    #[error("failed to connect to storage: {0}")]
    StorageConnection(String),

    /// Failed to create the executor.
    #[error("failed to create executor: {0}")]
    ExecutorCreation(String),

    /// DAG not found in the registry.
    #[error("DAG not found: {0}")]
    DagNotFound(String),

    /// Failed to serialize the payload to JSON.
    #[error("failed to serialize payload: {0}")]
    PayloadSerializationError(String),

    /// Failed to build the DAG from registry.
    #[error("failed to build DAG: {0}")]
    DagBuildError(String),

    /// Execution not found.
    #[error("execution not found: {0}")]
    ExecutionNotFound(Uuid),

    /// Execution cannot be resumed.
    #[error("cannot resume execution {execution_id}: {reason}")]
    NotResumable {
        /// The execution ID that cannot be resumed.
        execution_id: Uuid,
        /// The reason why it cannot be resumed.
        reason: String,
    },

    /// Scheduler error.
    #[error("scheduler error: {0}")]
    Scheduler(#[from] SchedulerError),

    /// Storage error.
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),

    /// The orchestrator is not running.
    #[error("orchestrator is not running")]
    NotRunning,

    /// The orchestrator is already running.
    #[error("orchestrator is already running")]
    AlreadyRunning,
}
