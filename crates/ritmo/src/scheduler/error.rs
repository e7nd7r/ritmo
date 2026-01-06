//! Error types for the Scheduler.
//!
//! This module defines errors that can occur during DAG scheduling
//! and execution orchestration.

use thiserror::Error;
use uuid::Uuid;

use crate::storage::StorageError;

/// Result type alias for scheduler operations.
pub type DagResult<T> = Result<T, SchedulerError>;

/// Error type for scheduler operations.
///
/// Scheduler errors cover the orchestration layer - DAG resolution,
/// version compatibility, and execution coordination. Task-level
/// errors are handled separately by the executor.
#[derive(Debug, Error)]
pub enum SchedulerError {
    /// Storage backend error.
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),

    /// DAG execution is blocked with no ready tasks.
    ///
    /// This indicates either a dependency cycle or all remaining tasks
    /// are blocked by failed dependencies.
    #[error("DAG is blocked - no ready tasks but not complete")]
    DagBlocked,

    /// Requested DAG was not found in the registry.
    #[error("DAG not found: {0}")]
    DagNotFound(String),

    /// Version string could not be parsed.
    #[error("invalid version format: {0}")]
    InvalidVersion(String),

    /// Cannot resume execution due to incompatible version.
    ///
    /// This occurs when completed tasks in the original execution
    /// no longer exist in the current version.
    #[error("incompatible version: cannot resume {original} with {current}, missing tasks: {missing_tasks:?}")]
    IncompatibleVersion {
        /// Original version that was running.
        original: String,
        /// Current version being used for resume.
        current: String,
        /// Task names that existed in original but not in current.
        missing_tasks: Vec<String>,
    },

    /// Major version not found for resume/retry.
    #[error("major version {major} not found for DAG {name}")]
    MajorVersionNotFound {
        /// DAG name.
        name: String,
        /// Major version number that was not found.
        major: u32,
    },

    /// Result schema validation failed during resume.
    ///
    /// This occurs when a completed task's result doesn't match the current
    /// schema definition, indicating the DAG version has changed in a way
    /// that makes previous results incompatible.
    #[error("result schema validation failed for task '{task}': {error}")]
    IncompatibleResultSchema {
        /// Task whose output failed schema validation.
        task: String,
        /// Schema validation error message.
        error: String,
    },

    /// Input schema validation failed.
    ///
    /// This occurs when the assembled input for a task (from trigger output
    /// or dependency results) doesn't match the task's expected input schema.
    #[error("input schema validation failed for task '{task}': {error}")]
    IncompatibleInputSchema {
        /// Task whose input failed schema validation.
        task: String,
        /// Schema validation error message.
        error: String,
    },

    /// Failed to assemble task input from dependencies.
    ///
    /// This occurs when building the input JSON for a task fails, typically
    /// because a dependency hasn't completed or is missing its result.
    #[error("failed to assemble input for task '{task}': {error}")]
    InputAssemblyFailed {
        /// Task whose input assembly failed.
        task: String,
        /// Error message describing the failure.
        error: String,
    },

    /// Event channel was closed unexpectedly.
    #[error("event channel closed")]
    EventChannelClosed,

    /// Timed out waiting for event acknowledgment.
    #[error("event acknowledgment timeout")]
    AckTimeout,

    /// Event handler reported an error.
    #[error("event handler failed: {0}")]
    HandlerFailed(String),

    /// Execution not found by ID.
    #[error("execution not found: {0}")]
    ExecutionNotFound(Uuid),

    /// Execution is stuck - no progress possible but not terminal.
    ///
    /// This indicates a bug in the scheduler or a malformed DAG.
    #[error("execution stuck: {0}")]
    ExecutionStuck(Uuid),

    /// Execution cannot be cancelled.
    ///
    /// This occurs when attempting to cancel an execution that is already
    /// in a terminal state (Completed, Failed, RolledBack, or Cancelled).
    #[error("execution not cancellable: {0}")]
    NotCancellable(Uuid),
}

impl SchedulerError {
    /// Create a DAG not found error.
    pub fn dag_not_found(name: impl Into<String>) -> Self {
        Self::DagNotFound(name.into())
    }

    /// Create an invalid version error.
    pub fn invalid_version(version: impl Into<String>) -> Self {
        Self::InvalidVersion(version.into())
    }

    /// Create an incompatible version error.
    pub fn incompatible_version(
        original: impl Into<String>,
        current: impl Into<String>,
        missing_tasks: Vec<String>,
    ) -> Self {
        Self::IncompatibleVersion {
            original: original.into(),
            current: current.into(),
            missing_tasks,
        }
    }

    /// Create a major version not found error.
    pub fn major_version_not_found(name: impl Into<String>, major: u32) -> Self {
        Self::MajorVersionNotFound {
            name: name.into(),
            major,
        }
    }

    /// Create a result schema incompatibility error.
    pub fn incompatible_schema(task: impl Into<String>, error: impl Into<String>) -> Self {
        Self::IncompatibleResultSchema {
            task: task.into(),
            error: error.into(),
        }
    }

    /// Create an input schema incompatibility error.
    pub fn incompatible_input_schema(task: impl Into<String>, error: impl Into<String>) -> Self {
        Self::IncompatibleInputSchema {
            task: task.into(),
            error: error.into(),
        }
    }

    /// Create an input assembly failed error.
    pub fn input_assembly_failed(task: impl Into<String>, error: impl Into<String>) -> Self {
        Self::InputAssemblyFailed {
            task: task.into(),
            error: error.into(),
        }
    }

    /// Create a handler failed error.
    pub fn handler_failed(message: impl Into<String>) -> Self {
        Self::HandlerFailed(message.into())
    }

    /// Create a not cancellable error.
    pub fn not_cancellable(execution_id: Uuid) -> Self {
        Self::NotCancellable(execution_id)
    }

    /// Check if this is a storage error.
    pub fn is_storage(&self) -> bool {
        matches!(self, Self::Storage(_))
    }

    /// Check if this is a version-related error.
    pub fn is_version_error(&self) -> bool {
        matches!(
            self,
            Self::InvalidVersion(_)
                | Self::IncompatibleVersion { .. }
                | Self::MajorVersionNotFound { .. }
        )
    }

    /// Check if this error is potentially retryable.
    ///
    /// Storage and event-related errors may be transient.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Storage(e) => e.is_retryable(),
            Self::AckTimeout => true,
            Self::EventChannelClosed => false,
            _ => false,
        }
    }
}

/// Outcome of a DAG execution (success or failure).
///
/// This enum represents the final outcome, distinct from the `DagResult<T>`
/// type alias which is used for fallible operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagOutcome {
    /// DAG completed successfully - all tasks finished.
    Completed,
    /// DAG failed - one or more tasks failed after exhausting retries.
    Failed,
}

impl DagOutcome {
    /// Check if the outcome is successful.
    pub fn is_completed(&self) -> bool {
        matches!(self, Self::Completed)
    }

    /// Check if the outcome is a failure.
    pub fn is_failed(&self) -> bool {
        matches!(self, Self::Failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dag_not_found_error() {
        let err = SchedulerError::dag_not_found("provision");
        assert!(matches!(err, SchedulerError::DagNotFound(ref name) if name == "provision"));
        assert!(!err.is_retryable());
    }

    #[test]
    fn test_invalid_version_error() {
        let err = SchedulerError::invalid_version("not-a-version");
        assert!(err.is_version_error());
        assert!(!err.is_retryable());
    }

    #[test]
    fn test_incompatible_version_error() {
        let err =
            SchedulerError::incompatible_version("1.3", "1.5", vec!["legacy_task".to_string()]);
        assert!(err.is_version_error());
        assert!(!err.is_retryable());

        let msg = format!("{}", err);
        assert!(msg.contains("1.3"));
        assert!(msg.contains("1.5"));
        assert!(msg.contains("legacy_task"));
    }

    #[test]
    fn test_storage_error_conversion() {
        let storage_err = StorageError::connection("failed");
        let err: SchedulerError = storage_err.into();
        assert!(err.is_storage());
        assert!(err.is_retryable()); // Connection errors are retryable
    }

    #[test]
    fn test_dag_outcome() {
        assert!(DagOutcome::Completed.is_completed());
        assert!(!DagOutcome::Completed.is_failed());
        assert!(DagOutcome::Failed.is_failed());
        assert!(!DagOutcome::Failed.is_completed());
    }

    #[test]
    fn test_not_cancellable_error() {
        let execution_id = Uuid::nil();
        let err = SchedulerError::not_cancellable(execution_id);
        assert!(matches!(err, SchedulerError::NotCancellable(id) if id == execution_id));
        assert!(!err.is_retryable());

        let msg = format!("{}", err);
        assert!(msg.contains("not cancellable"));
    }
}
