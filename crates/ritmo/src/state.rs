//! Persistent state types for DAG execution.
//!
//! These types represent the persistent state of DAG executions and tasks,
//! stored in the `StorageBackend` for crash recovery and observability.
//!
//! # State Model
//!
//! ```text
//! DagExecution (1) ──────────── (*) TaskState
//!     │                              │
//!     ├── id: Uuid                   ├── id: Uuid
//!     ├── dag_name: String           ├── dag_execution_id: Uuid
//!     ├── dag_version: String        ├── task_id: TaskId
//!     ├── status: DagStatus          ├── task_name: String
//!     └── ...                        ├── status: TaskStatus
//!                                    └── ...
//! ```
//!
//! # Lifecycle
//!
//! DAG execution flows through these states:
//!
//! ```text
//! Pending ──► Running ──► Completed
//!                │
//!                ├──► Failed ──► (end or retry)
//!                │
//!                └──► RollingBack ──► RolledBack
//! ```

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::types::TaskId;

/// Persistent DAG execution record.
///
/// Represents a single execution of a DAG, tracking progress through
/// the task graph and supporting crash recovery.
///
/// # Example
///
/// ```
/// use pergamini_orchestrator::state::{DagExecution, DagStatus};
/// use chrono::Utc;
/// use uuid::Uuid;
///
/// let execution = DagExecution {
///     id: Uuid::now_v7(),
///     dag_name: "provision".to_string(),
///     dag_version: "1.0".to_string(),
///     status: DagStatus::Pending,
///     task_count: 5,
///     tasks_completed: 0,
///     tasks_failed: 0,
///     attempt: 1,
///     max_attempts: 3,
///     payload: serde_json::json!({"tenant_id": "abc123"}),
///     created_at: Utc::now(),
///     started_at: None,
///     completed_at: None,
/// };
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DagExecution {
    /// Unique identifier for this execution.
    pub id: Uuid,

    /// Name of the DAG being executed.
    pub dag_name: String,

    /// Version of the DAG definition.
    pub dag_version: String,

    /// Current execution status.
    pub status: DagStatus,

    /// Total number of tasks in the DAG.
    pub task_count: usize,

    /// Number of tasks that have completed successfully.
    pub tasks_completed: usize,

    /// Number of tasks that have failed.
    pub tasks_failed: usize,

    /// Current attempt number (1-indexed).
    pub attempt: u32,

    /// Maximum number of DAG-level retry attempts.
    pub max_attempts: u32,

    /// Input payload for the DAG execution.
    pub payload: serde_json::Value,

    /// When this execution was created.
    pub created_at: DateTime<Utc>,

    /// When execution started (transitioned to Running).
    pub started_at: Option<DateTime<Utc>>,

    /// When execution completed (reached terminal state).
    pub completed_at: Option<DateTime<Utc>>,
}

impl DagExecution {
    /// Check if the execution is in a terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.status,
            DagStatus::Completed
                | DagStatus::Failed
                | DagStatus::TimedOut
                | DagStatus::RolledBack
                | DagStatus::Cancelled
        )
    }

    /// Check if the execution can be retried.
    pub fn can_retry(&self) -> bool {
        self.attempt < self.max_attempts && matches!(self.status, DagStatus::Failed)
    }

    /// Calculate execution duration if started.
    pub fn duration(&self) -> Option<chrono::Duration> {
        let started = self.started_at?;
        let ended = self.completed_at.unwrap_or_else(Utc::now);
        Some(ended - started)
    }

    /// Calculate progress as a percentage (0-100).
    pub fn progress_percent(&self) -> u8 {
        if self.task_count == 0 {
            return 100;
        }
        ((self.tasks_completed as f64 / self.task_count as f64) * 100.0) as u8
    }
}

/// Status of a DAG execution.
///
/// Represents the lifecycle states a DAG execution can be in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum DagStatus {
    /// Execution created but not yet started.
    #[default]
    Pending,

    /// Execution in progress, tasks being processed.
    Running,

    /// All tasks completed successfully.
    Completed,

    /// Execution failed after exhausting retries.
    Failed,

    /// Execution timed out (at least one task timed out, but none failed).
    ///
    /// This status indicates that the DAG did not complete successfully because
    /// one or more tasks exceeded their timeout. TimedOut is distinct from Failed
    /// to allow for different handling (e.g., automatic retry with longer timeout).
    TimedOut,

    /// Rollback tasks are being executed.
    RollingBack,

    /// Rollback completed, execution ended.
    RolledBack,

    /// Cancellation in progress.
    ///
    /// This is an intermediate state during cancellation. While in this state:
    /// - No new tasks will be dispatched
    /// - Running tasks are being cancelled (cooperative then forceful)
    /// - Pending tasks will be marked as Cancelled
    Cancelling,

    /// Execution was cancelled by user request.
    ///
    /// This is a terminal state. Cancelled executions cannot be resumed or retried.
    /// Any running tasks are stopped, and no rollback is performed unless
    /// explicitly requested.
    Cancelled,
}

impl DagStatus {
    /// Get the status as a string slice.
    pub fn as_str(&self) -> &'static str {
        match self {
            DagStatus::Pending => "pending",
            DagStatus::Running => "running",
            DagStatus::Completed => "completed",
            DagStatus::Failed => "failed",
            DagStatus::TimedOut => "timed_out",
            DagStatus::RollingBack => "rolling_back",
            DagStatus::RolledBack => "rolled_back",
            DagStatus::Cancelling => "cancelling",
            DagStatus::Cancelled => "cancelled",
        }
    }

    /// Check if this is a terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            DagStatus::Completed
                | DagStatus::Failed
                | DagStatus::TimedOut
                | DagStatus::RolledBack
                | DagStatus::Cancelled
        )
    }

    /// Check if execution is active (can make progress).
    pub fn is_active(&self) -> bool {
        matches!(
            self,
            DagStatus::Running | DagStatus::RollingBack | DagStatus::Cancelling
        )
    }
}

impl std::fmt::Display for DagStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl std::str::FromStr for DagStatus {
    type Err = ParseStatusError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pending" => Ok(DagStatus::Pending),
            "running" => Ok(DagStatus::Running),
            "completed" => Ok(DagStatus::Completed),
            "failed" => Ok(DagStatus::Failed),
            "timed_out" => Ok(DagStatus::TimedOut),
            "rolling_back" => Ok(DagStatus::RollingBack),
            "rolled_back" => Ok(DagStatus::RolledBack),
            "cancelling" => Ok(DagStatus::Cancelling),
            "cancelled" => Ok(DagStatus::Cancelled),
            _ => Err(ParseStatusError(s.to_string())),
        }
    }
}

/// A single execution attempt of a task.
///
/// Each time a task is dispatched for execution, a new `TaskAttempt` is created.
/// This enables idempotent event handling (events reference attempt ID) and
/// provides a full history of all execution attempts.
///
/// # Example
///
/// ```
/// use pergamini_orchestrator::state::{TaskAttempt, AttemptStatus};
/// use chrono::Utc;
/// use uuid::Uuid;
///
/// let attempt = TaskAttempt {
///     id: Uuid::now_v7(),
///     task_state_id: Uuid::now_v7(),
///     attempt: 1,
///     status: AttemptStatus::Running,
///     result: None,
///     error: None,
///     created_at: Utc::now(),
///     started_at: Some(Utc::now()),
///     completed_at: None,
/// };
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskAttempt {
    /// Unique identifier for this attempt.
    pub id: Uuid,

    /// Reference to the parent TaskState.
    pub task_state_id: Uuid,

    /// Attempt number (1-based).
    pub attempt: u32,

    /// Current status of this attempt.
    pub status: AttemptStatus,

    /// Result on success.
    pub result: Option<serde_json::Value>,

    /// Error message on failure.
    pub error: Option<String>,

    /// When this attempt was created/dispatched.
    pub created_at: DateTime<Utc>,

    /// When execution started (worker picked it up).
    pub started_at: Option<DateTime<Utc>>,

    /// When this attempt completed (success or failure).
    pub completed_at: Option<DateTime<Utc>>,
}

impl TaskAttempt {
    /// Check if the attempt is in a terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.status,
            AttemptStatus::Completed | AttemptStatus::Failed | AttemptStatus::Cancelled
        )
    }

    /// Generate storage key for this attempt.
    ///
    /// Format: `{task_state_id}:{attempt}`
    pub fn storage_key(&self) -> String {
        format!("{}:{}", self.task_state_id, self.attempt)
    }
}

/// Status of a task attempt.
///
/// Represents the lifecycle states an individual attempt can be in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
    /// Dispatched to executor, waiting for worker.
    #[default]
    Dispatched,

    /// Worker started execution.
    Running,

    /// Completed successfully.
    Completed,

    /// Failed (may retry with new attempt).
    Failed,

    /// Cancelled (e.g., due to DAG cancellation).
    Cancelled,
}

impl AttemptStatus {
    /// Get the status as a string slice.
    pub fn as_str(&self) -> &'static str {
        match self {
            AttemptStatus::Dispatched => "dispatched",
            AttemptStatus::Running => "running",
            AttemptStatus::Completed => "completed",
            AttemptStatus::Failed => "failed",
            AttemptStatus::Cancelled => "cancelled",
        }
    }

    /// Check if this is a terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            AttemptStatus::Completed | AttemptStatus::Failed | AttemptStatus::Cancelled
        )
    }
}

impl std::fmt::Display for AttemptStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl std::str::FromStr for AttemptStatus {
    type Err = ParseStatusError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "dispatched" => Ok(AttemptStatus::Dispatched),
            "running" => Ok(AttemptStatus::Running),
            "completed" => Ok(AttemptStatus::Completed),
            "failed" => Ok(AttemptStatus::Failed),
            "cancelled" => Ok(AttemptStatus::Cancelled),
            _ => Err(ParseStatusError(s.to_string())),
        }
    }
}

/// Persistent task state record.
///
/// Represents the state of a single task within a DAG execution,
/// tracking progress, results, and retry attempts.
///
/// # Example
///
/// ```
/// use pergamini_orchestrator::state::{TaskState, TaskStatus};
/// use pergamini_orchestrator::types::TaskId;
/// use chrono::Utc;
/// use uuid::Uuid;
///
/// let task_state = TaskState {
///     id: Uuid::now_v7(),
///     dag_execution_id: Uuid::now_v7(),
///     task_id: TaskId(1),
///     task_name: "create_database".to_string(),
///     status: TaskStatus::Pending,
///     rollback_task: Some("delete_database".to_string()),
///     is_idempotent: false,
///     is_rollback: false,
///     always_rerun: false,
///     payload: serde_json::json!({}),
///     result: None,
///     error: None,
///     current_attempt: 0,
///     current_attempt_id: None,
///     max_attempts: 3,
///     created_at: Utc::now(),
///     started_at: None,
///     completed_at: None,
/// };
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskState {
    /// Unique identifier for this task state record.
    pub id: Uuid,

    /// Reference to the parent DAG execution.
    pub dag_execution_id: Uuid,

    /// Task identifier within the DAG definition.
    pub task_id: TaskId,

    /// Human-readable task name.
    pub task_name: String,

    /// Current task status.
    pub status: TaskStatus,

    /// The name of the rollback task for this forward task (if any).
    ///
    /// For non-idempotent tasks, this points to the task that will undo
    /// the effects of this task during DAG rollback.
    pub rollback_task: Option<String>,

    /// Whether this task is idempotent (can be safely re-run).
    pub is_idempotent: bool,

    /// Whether this task is a rollback task.
    ///
    /// Rollback tasks are only executed during the rollback phase,
    /// not during forward execution.
    pub is_rollback: bool,

    /// Whether this task should always re-run on resume.
    ///
    /// When `true`, this task will be reset to `Pending` during resume even if
    /// it completed successfully. Use this for tasks that must always fetch
    /// fresh data (e.g., configuration, tokens, external state).
    pub always_rerun: bool,

    /// Task-specific payload (merged with DAG payload).
    pub payload: serde_json::Value,

    /// Task result on success.
    pub result: Option<serde_json::Value>,

    /// Error message on failure.
    pub error: Option<String>,

    /// Current attempt number (0 = not yet attempted).
    pub current_attempt: u32,

    /// ID of the current TaskAttempt (if any).
    ///
    /// This is set when a task is dispatched and cleared when it completes or fails.
    /// Used to correlate events with the specific attempt.
    pub current_attempt_id: Option<Uuid>,

    /// Maximum retry attempts for this task.
    pub max_attempts: u32,

    /// When this task state was created.
    pub created_at: DateTime<Utc>,

    /// When task execution started.
    pub started_at: Option<DateTime<Utc>>,

    /// When task reached terminal state.
    pub completed_at: Option<DateTime<Utc>>,
}

impl TaskState {
    /// Check if the task is in a terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.status,
            TaskStatus::Completed
                | TaskStatus::Failed
                | TaskStatus::TimedOut
                | TaskStatus::Skipped
                | TaskStatus::Cancelled
        )
    }

    /// Check if the task can be retried.
    ///
    /// With the new retry model:
    /// - `RetryPending` = task failed but has retries available (Scheduler will redispatch)
    /// - `Failed` = task failed with no retries left (terminal)
    ///
    /// So this returns true only for `RetryPending` tasks.
    pub fn can_retry(&self) -> bool {
        matches!(self.status, TaskStatus::RetryPending)
    }

    /// Calculate task duration if started.
    pub fn duration(&self) -> Option<chrono::Duration> {
        let started = self.started_at?;
        let ended = self.completed_at.unwrap_or_else(Utc::now);
        Some(ended - started)
    }

    /// Generate storage key for this task state.
    ///
    /// Uses the TaskState's unique ID for direct lookups.
    pub fn storage_key(&self) -> String {
        self.id.to_string()
    }
}

/// Status of a task within a DAG execution.
///
/// Represents the lifecycle states a task can be in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    /// Task waiting to be executed (dependencies not met or not yet dispatched).
    #[default]
    Pending,

    /// Task failed but has retries available.
    ///
    /// Distinguished from `Pending` to indicate this task has been attempted
    /// before and failed. The Scheduler will redispatch on the next tick.
    /// The `current_attempt` and `error` fields contain failure information.
    RetryPending,

    /// Task dispatched to Worker, waiting for confirmation.
    ///
    /// The Scheduler has sent a TaskAssignment but hasn't received
    /// TaskStarted from the Worker yet. If a task stays in this state
    /// too long, the Worker may have crashed or never received it.
    Scheduled,

    /// Task confirmed running by Worker (TaskStarted received).
    Running,

    /// Task completed successfully.
    Completed,

    /// Task failed after exhausting retries.
    Failed,

    /// Task timed out before completion.
    ///
    /// The task exceeded its configured timeout duration. Timed out tasks
    /// are not retried automatically - the timeout is considered a terminal failure.
    TimedOut,

    /// Task skipped (dependency failed, not needed).
    Skipped,

    /// Task was cancelled before completion.
    ///
    /// This occurs when a DAG execution is cancelled. Tasks that were pending
    /// or running are marked as Cancelled.
    Cancelled,
}

impl TaskStatus {
    /// Get the status as a string slice.
    pub fn as_str(&self) -> &'static str {
        match self {
            TaskStatus::Pending => "pending",
            TaskStatus::RetryPending => "retry_pending",
            TaskStatus::Scheduled => "scheduled",
            TaskStatus::Running => "running",
            TaskStatus::Completed => "completed",
            TaskStatus::Failed => "failed",
            TaskStatus::TimedOut => "timed_out",
            TaskStatus::Skipped => "skipped",
            TaskStatus::Cancelled => "cancelled",
        }
    }

    /// Check if this is a terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            TaskStatus::Completed
                | TaskStatus::Failed
                | TaskStatus::TimedOut
                | TaskStatus::Skipped
                | TaskStatus::Cancelled
        )
    }

    /// Check if task successfully completed.
    pub fn is_success(&self) -> bool {
        matches!(self, TaskStatus::Completed)
    }
}

impl std::fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl std::str::FromStr for TaskStatus {
    type Err = ParseStatusError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pending" => Ok(TaskStatus::Pending),
            "retry_pending" => Ok(TaskStatus::RetryPending),
            "scheduled" => Ok(TaskStatus::Scheduled),
            "running" => Ok(TaskStatus::Running),
            "completed" => Ok(TaskStatus::Completed),
            "failed" => Ok(TaskStatus::Failed),
            "timed_out" => Ok(TaskStatus::TimedOut),
            "skipped" => Ok(TaskStatus::Skipped),
            "cancelled" => Ok(TaskStatus::Cancelled),
            _ => Err(ParseStatusError(s.to_string())),
        }
    }
}

/// Error returned when parsing a status string fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseStatusError(pub String);

impl std::fmt::Display for ParseStatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid status: '{}'", self.0)
    }
}

impl std::error::Error for ParseStatusError {}

/// Summary of an active DAG execution for listing purposes.
///
/// This is a lightweight view of a `DagExecution` with derived fields
/// for easy display in CLI commands or dashboards.
///
/// # Example
///
/// ```
/// use pergamini_orchestrator::state::{ActiveExecution, DagStatus};
/// use uuid::Uuid;
/// use chrono::Utc;
///
/// let active = ActiveExecution {
///     id: Uuid::now_v7(),
///     dag_name: "provision".to_string(),
///     dag_version: "1.5".to_string(),
///     status: DagStatus::Running,
///     progress_percent: 60,
///     tasks_completed: 3,
///     task_count: 5,
///     started_at: Some(Utc::now()),
/// };
///
/// println!("{} - {}% complete", active.dag_name, active.progress_percent);
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ActiveExecution {
    /// Unique identifier for this execution.
    pub id: Uuid,

    /// Name of the DAG being executed.
    pub dag_name: String,

    /// Version of the DAG definition (e.g., "1.5").
    pub dag_version: String,

    /// Current execution status.
    pub status: DagStatus,

    /// Progress as percentage (0-100).
    pub progress_percent: u8,

    /// Number of tasks completed.
    pub tasks_completed: usize,

    /// Total number of tasks.
    pub task_count: usize,

    /// When execution started.
    pub started_at: Option<DateTime<Utc>>,
}

impl ActiveExecution {
    /// Extract the major version from the dag_version string.
    ///
    /// Returns `None` if the version cannot be parsed.
    pub fn major_version(&self) -> Option<u64> {
        self.dag_version
            .split('.')
            .next()
            .and_then(|s| s.parse().ok())
    }
}

impl From<DagExecution> for ActiveExecution {
    fn from(exec: DagExecution) -> Self {
        let progress_percent = exec.progress_percent();
        Self {
            id: exec.id,
            dag_name: exec.dag_name,
            dag_version: exec.dag_version,
            status: exec.status,
            progress_percent,
            tasks_completed: exec.tasks_completed,
            task_count: exec.task_count,
            started_at: exec.started_at,
        }
    }
}

// ============================================================================
// Verification Types (DES-009)
// ============================================================================

/// Report of inconsistencies found and repairs made during verification.
///
/// This report is returned by [`Scheduler::verify_and_repair()`] and contains
/// details about any state inconsistencies detected and corrected during
/// startup verification.
///
/// # Example
///
/// ```ignore
/// let report = scheduler.verify_and_repair().await?;
///
/// if !report.is_clean() {
///     tracing::warn!(
///         "Repaired {} inconsistencies",
///         report.total_repairs()
///     );
/// }
/// ```
#[derive(Debug, Clone, Default)]
pub struct VerificationReport {
    /// Number of executions checked.
    pub executions_checked: usize,

    /// Progress counter mismatches found and repaired.
    pub progress_mismatches: Vec<ProgressMismatch>,

    /// Tasks that were interrupted (Running/Scheduled → reset to Pending).
    pub interrupted_tasks: Vec<InterruptedTask>,

    /// Execution status corrections made.
    pub status_corrections: Vec<StatusCorrection>,
}

impl VerificationReport {
    /// Check if no inconsistencies were found.
    pub fn is_clean(&self) -> bool {
        self.progress_mismatches.is_empty()
            && self.interrupted_tasks.is_empty()
            && self.status_corrections.is_empty()
    }

    /// Get total number of repairs made.
    pub fn total_repairs(&self) -> usize {
        self.progress_mismatches.len()
            + self.interrupted_tasks.len()
            + self.status_corrections.len()
    }
}

/// Progress counter mismatch between stored execution and actual task states.
///
/// This occurs when `tasks_completed` or `tasks_failed` in the execution
/// record doesn't match the count derived from task states.
#[derive(Debug, Clone)]
pub struct ProgressMismatch {
    /// Execution ID where mismatch was found.
    pub execution_id: Uuid,

    /// DAG name for context.
    pub dag_name: String,

    /// Stored `tasks_completed` value.
    pub stored_completed: usize,

    /// Actual completed count from task states.
    pub actual_completed: usize,

    /// Stored `tasks_failed` value.
    pub stored_failed: usize,

    /// Actual failed count from task states.
    pub actual_failed: usize,
}

/// Task that was interrupted mid-execution.
///
/// Tasks in `Running` or `Scheduled` state at startup are considered
/// interrupted (scheduler crashed or restarted). These are reset to
/// `Pending` for re-execution.
#[derive(Debug, Clone)]
pub struct InterruptedTask {
    /// Execution ID containing the interrupted task.
    pub execution_id: Uuid,

    /// Name of the interrupted task.
    pub task_name: String,

    /// Status the task was in when interrupted.
    pub original_status: TaskStatus,
}

/// Correction made to an execution's status.
///
/// This occurs when all tasks are in terminal states but the execution
/// itself is not, indicating a crash between task completion and
/// execution status update.
#[derive(Debug, Clone)]
pub struct StatusCorrection {
    /// Execution ID that was corrected.
    pub execution_id: Uuid,

    /// Original (incorrect) status.
    pub old_status: DagStatus,

    /// Corrected status.
    pub new_status: DagStatus,

    /// Reason for the correction.
    pub reason: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    // ========================================================================
    // DagStatus Tests
    // ========================================================================

    #[test]
    fn test_dag_status_default() {
        assert_eq!(DagStatus::default(), DagStatus::Pending);
    }

    #[test]
    fn test_dag_status_as_str() {
        assert_eq!(DagStatus::Pending.as_str(), "pending");
        assert_eq!(DagStatus::Running.as_str(), "running");
        assert_eq!(DagStatus::Completed.as_str(), "completed");
        assert_eq!(DagStatus::Failed.as_str(), "failed");
        assert_eq!(DagStatus::TimedOut.as_str(), "timed_out");
        assert_eq!(DagStatus::RollingBack.as_str(), "rolling_back");
        assert_eq!(DagStatus::RolledBack.as_str(), "rolled_back");
        assert_eq!(DagStatus::Cancelling.as_str(), "cancelling");
        assert_eq!(DagStatus::Cancelled.as_str(), "cancelled");
    }

    #[test]
    fn test_dag_status_display() {
        assert_eq!(format!("{}", DagStatus::Running), "running");
    }

    #[test]
    fn test_dag_status_from_str() {
        assert_eq!("pending".parse::<DagStatus>().unwrap(), DagStatus::Pending);
        assert_eq!("running".parse::<DagStatus>().unwrap(), DagStatus::Running);
        assert_eq!(
            "completed".parse::<DagStatus>().unwrap(),
            DagStatus::Completed
        );
        assert_eq!("failed".parse::<DagStatus>().unwrap(), DagStatus::Failed);
        assert_eq!(
            "timed_out".parse::<DagStatus>().unwrap(),
            DagStatus::TimedOut
        );
        assert_eq!(
            "rolling_back".parse::<DagStatus>().unwrap(),
            DagStatus::RollingBack
        );
        assert_eq!(
            "rolled_back".parse::<DagStatus>().unwrap(),
            DagStatus::RolledBack
        );
        assert_eq!(
            "cancelling".parse::<DagStatus>().unwrap(),
            DagStatus::Cancelling
        );
        assert_eq!(
            "cancelled".parse::<DagStatus>().unwrap(),
            DagStatus::Cancelled
        );
        assert!("invalid".parse::<DagStatus>().is_err());
    }

    #[test]
    fn test_dag_status_is_terminal() {
        assert!(!DagStatus::Pending.is_terminal());
        assert!(!DagStatus::Running.is_terminal());
        assert!(DagStatus::Completed.is_terminal());
        assert!(DagStatus::Failed.is_terminal());
        assert!(DagStatus::TimedOut.is_terminal());
        assert!(!DagStatus::RollingBack.is_terminal());
        assert!(DagStatus::RolledBack.is_terminal());
        assert!(!DagStatus::Cancelling.is_terminal());
        assert!(DagStatus::Cancelled.is_terminal());
    }

    #[test]
    fn test_dag_status_is_active() {
        assert!(!DagStatus::Pending.is_active());
        assert!(DagStatus::Running.is_active());
        assert!(!DagStatus::Completed.is_active());
        assert!(!DagStatus::Failed.is_active());
        assert!(!DagStatus::TimedOut.is_active());
        assert!(DagStatus::RollingBack.is_active());
        assert!(!DagStatus::RolledBack.is_active());
        assert!(DagStatus::Cancelling.is_active());
        assert!(!DagStatus::Cancelled.is_active());
    }

    #[test]
    fn test_dag_status_serialization() {
        let status = DagStatus::RollingBack;
        let json = serde_json::to_string(&status).unwrap();
        assert_eq!(json, "\"rolling_back\"");

        let parsed: DagStatus = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, status);
    }

    // ========================================================================
    // TaskStatus Tests
    // ========================================================================

    #[test]
    fn test_task_status_default() {
        assert_eq!(TaskStatus::default(), TaskStatus::Pending);
    }

    #[test]
    fn test_task_status_as_str() {
        assert_eq!(TaskStatus::Pending.as_str(), "pending");
        assert_eq!(TaskStatus::RetryPending.as_str(), "retry_pending");
        assert_eq!(TaskStatus::Scheduled.as_str(), "scheduled");
        assert_eq!(TaskStatus::Running.as_str(), "running");
        assert_eq!(TaskStatus::Completed.as_str(), "completed");
        assert_eq!(TaskStatus::Failed.as_str(), "failed");
        assert_eq!(TaskStatus::TimedOut.as_str(), "timed_out");
        assert_eq!(TaskStatus::Skipped.as_str(), "skipped");
        assert_eq!(TaskStatus::Cancelled.as_str(), "cancelled");
    }

    #[test]
    fn test_task_status_display() {
        assert_eq!(format!("{}", TaskStatus::Completed), "completed");
    }

    #[test]
    fn test_task_status_from_str() {
        assert_eq!(
            "pending".parse::<TaskStatus>().unwrap(),
            TaskStatus::Pending
        );
        assert_eq!(
            "retry_pending".parse::<TaskStatus>().unwrap(),
            TaskStatus::RetryPending
        );
        assert_eq!(
            "scheduled".parse::<TaskStatus>().unwrap(),
            TaskStatus::Scheduled
        );
        assert_eq!(
            "running".parse::<TaskStatus>().unwrap(),
            TaskStatus::Running
        );
        assert_eq!(
            "completed".parse::<TaskStatus>().unwrap(),
            TaskStatus::Completed
        );
        assert_eq!("failed".parse::<TaskStatus>().unwrap(), TaskStatus::Failed);
        assert_eq!(
            "timed_out".parse::<TaskStatus>().unwrap(),
            TaskStatus::TimedOut
        );
        assert_eq!(
            "skipped".parse::<TaskStatus>().unwrap(),
            TaskStatus::Skipped
        );
        assert_eq!(
            "cancelled".parse::<TaskStatus>().unwrap(),
            TaskStatus::Cancelled
        );
        assert!("invalid".parse::<TaskStatus>().is_err());
    }

    #[test]
    fn test_task_status_is_terminal() {
        assert!(!TaskStatus::Pending.is_terminal());
        assert!(!TaskStatus::RetryPending.is_terminal()); // Has retries available
        assert!(!TaskStatus::Scheduled.is_terminal());
        assert!(!TaskStatus::Running.is_terminal());
        assert!(TaskStatus::Completed.is_terminal());
        assert!(TaskStatus::Failed.is_terminal());
        assert!(TaskStatus::TimedOut.is_terminal());
        assert!(TaskStatus::Skipped.is_terminal());
        assert!(TaskStatus::Cancelled.is_terminal());
    }

    #[test]
    fn test_task_status_is_success() {
        assert!(!TaskStatus::Pending.is_success());
        assert!(!TaskStatus::RetryPending.is_success());
        assert!(!TaskStatus::Scheduled.is_success());
        assert!(!TaskStatus::Running.is_success());
        assert!(TaskStatus::Completed.is_success());
        assert!(!TaskStatus::Failed.is_success());
        assert!(!TaskStatus::TimedOut.is_success());
        assert!(!TaskStatus::Skipped.is_success());
        assert!(!TaskStatus::Cancelled.is_success());
    }

    #[test]
    fn test_task_status_serialization() {
        let status = TaskStatus::Skipped;
        let json = serde_json::to_string(&status).unwrap();
        assert_eq!(json, "\"skipped\"");

        let parsed: TaskStatus = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, status);
    }

    // ========================================================================
    // DagExecution Tests
    // ========================================================================

    fn create_test_execution() -> DagExecution {
        DagExecution {
            id: Uuid::nil(),
            dag_name: "test_dag".to_string(),
            dag_version: "1.0".to_string(),
            status: DagStatus::Running,
            task_count: 5,
            tasks_completed: 2,
            tasks_failed: 0,
            attempt: 1,
            max_attempts: 3,
            payload: serde_json::json!({"key": "value"}),
            created_at: Utc::now(),
            started_at: Some(Utc::now()),
            completed_at: None,
        }
    }

    #[test]
    fn test_dag_execution_is_terminal() {
        let mut exec = create_test_execution();

        exec.status = DagStatus::Running;
        assert!(!exec.is_terminal());

        exec.status = DagStatus::Completed;
        assert!(exec.is_terminal());

        exec.status = DagStatus::Failed;
        assert!(exec.is_terminal());

        exec.status = DagStatus::RolledBack;
        assert!(exec.is_terminal());

        exec.status = DagStatus::Cancelled;
        assert!(exec.is_terminal());
    }

    #[test]
    fn test_dag_execution_can_retry() {
        let mut exec = create_test_execution();

        // Can't retry while running
        exec.status = DagStatus::Running;
        exec.attempt = 1;
        assert!(!exec.can_retry());

        // Can retry when failed and attempts remain
        exec.status = DagStatus::Failed;
        exec.attempt = 1;
        exec.max_attempts = 3;
        assert!(exec.can_retry());

        // Can't retry when max attempts reached
        exec.attempt = 3;
        assert!(!exec.can_retry());
    }

    #[test]
    fn test_dag_execution_progress_percent() {
        let mut exec = create_test_execution();

        exec.task_count = 10;
        exec.tasks_completed = 5;
        assert_eq!(exec.progress_percent(), 50);

        exec.tasks_completed = 10;
        assert_eq!(exec.progress_percent(), 100);

        exec.task_count = 0;
        assert_eq!(exec.progress_percent(), 100);
    }

    #[test]
    fn test_dag_execution_serialization() {
        let exec = create_test_execution();
        let json = serde_json::to_string(&exec).unwrap();
        let parsed: DagExecution = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.dag_name, exec.dag_name);
        assert_eq!(parsed.status, exec.status);
    }

    // ========================================================================
    // TaskState Tests
    // ========================================================================

    fn create_test_task_state() -> TaskState {
        TaskState {
            id: Uuid::nil(),
            dag_execution_id: Uuid::nil(),
            task_id: TaskId(42),
            task_name: "test_task".to_string(),
            status: TaskStatus::Pending,
            rollback_task: None,
            is_idempotent: true,
            is_rollback: false,
            always_rerun: false,
            payload: serde_json::json!({}),
            result: None,
            error: None,
            current_attempt: 0,
            current_attempt_id: None,
            max_attempts: 3,
            created_at: Utc::now(),
            started_at: None,
            completed_at: None,
        }
    }

    #[test]
    fn test_task_state_is_terminal() {
        let mut task = create_test_task_state();

        task.status = TaskStatus::Pending;
        assert!(!task.is_terminal());

        task.status = TaskStatus::Running;
        assert!(!task.is_terminal());

        task.status = TaskStatus::Completed;
        assert!(task.is_terminal());

        task.status = TaskStatus::Failed;
        assert!(task.is_terminal());

        task.status = TaskStatus::Skipped;
        assert!(task.is_terminal());
    }

    #[test]
    fn test_task_state_can_retry() {
        let mut task = create_test_task_state();

        // Can't retry while pending
        task.status = TaskStatus::Pending;
        assert!(!task.can_retry());

        // Can't retry when in Failed status (terminal)
        task.status = TaskStatus::Failed;
        assert!(!task.can_retry());

        // Can retry when in RetryPending status
        task.status = TaskStatus::RetryPending;
        assert!(task.can_retry());

        // Can't retry when completed
        task.status = TaskStatus::Completed;
        assert!(!task.can_retry());
    }

    #[test]
    fn test_task_state_storage_key() {
        let task = create_test_task_state();
        // Storage key is now the TaskState's unique ID
        assert_eq!(task.storage_key(), task.id.to_string());
    }

    #[test]
    fn test_task_state_serialization() {
        let task = create_test_task_state();
        let json = serde_json::to_string(&task).unwrap();
        let parsed: TaskState = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.task_name, task.task_name);
        assert_eq!(parsed.status, task.status);
    }

    #[test]
    fn test_task_state_with_rollback_task() {
        let mut task = create_test_task_state();
        task.rollback_task = Some("rollback_create_database".to_string());
        task.is_idempotent = false;

        assert!(!task.is_idempotent);
        assert_eq!(
            task.rollback_task,
            Some("rollback_create_database".to_string())
        );
    }

    #[test]
    fn test_task_state_with_result() {
        let mut task = create_test_task_state();
        task.status = TaskStatus::Completed;
        task.result = Some(serde_json::json!({"db_url": "postgres://..."}));

        let json = serde_json::to_string(&task).unwrap();
        let parsed: TaskState = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.result, task.result);
    }

    #[test]
    fn test_task_state_with_error() {
        let mut task = create_test_task_state();
        task.status = TaskStatus::Failed;
        task.error = Some("Connection refused".to_string());

        let json = serde_json::to_string(&task).unwrap();
        let parsed: TaskState = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.error, task.error);
    }

    // ========================================================================
    // TaskAttempt Tests
    // ========================================================================

    fn create_test_attempt() -> TaskAttempt {
        TaskAttempt {
            id: Uuid::nil(),
            task_state_id: Uuid::nil(),
            attempt: 1,
            status: AttemptStatus::Dispatched,
            result: None,
            error: None,
            created_at: Utc::now(),
            started_at: None,
            completed_at: None,
        }
    }

    #[test]
    fn test_task_attempt_is_terminal() {
        let mut attempt = create_test_attempt();

        attempt.status = AttemptStatus::Dispatched;
        assert!(!attempt.is_terminal());

        attempt.status = AttemptStatus::Running;
        assert!(!attempt.is_terminal());

        attempt.status = AttemptStatus::Completed;
        assert!(attempt.is_terminal());

        attempt.status = AttemptStatus::Failed;
        assert!(attempt.is_terminal());

        attempt.status = AttemptStatus::Cancelled;
        assert!(attempt.is_terminal());
    }

    #[test]
    fn test_task_attempt_storage_key() {
        let mut attempt = create_test_attempt();
        attempt.task_state_id = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        attempt.attempt = 3;

        assert_eq!(
            attempt.storage_key(),
            "550e8400-e29b-41d4-a716-446655440000:3"
        );
    }

    #[test]
    fn test_task_attempt_serialization() {
        let attempt = create_test_attempt();
        let json = serde_json::to_string(&attempt).unwrap();
        let parsed: TaskAttempt = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.attempt, attempt.attempt);
        assert_eq!(parsed.status, attempt.status);
    }

    // ========================================================================
    // AttemptStatus Tests
    // ========================================================================

    #[test]
    fn test_attempt_status_default() {
        assert_eq!(AttemptStatus::default(), AttemptStatus::Dispatched);
    }

    #[test]
    fn test_attempt_status_as_str() {
        assert_eq!(AttemptStatus::Dispatched.as_str(), "dispatched");
        assert_eq!(AttemptStatus::Running.as_str(), "running");
        assert_eq!(AttemptStatus::Completed.as_str(), "completed");
        assert_eq!(AttemptStatus::Failed.as_str(), "failed");
        assert_eq!(AttemptStatus::Cancelled.as_str(), "cancelled");
    }

    #[test]
    fn test_attempt_status_display() {
        assert_eq!(format!("{}", AttemptStatus::Running), "running");
    }

    #[test]
    fn test_attempt_status_from_str() {
        assert_eq!(
            "dispatched".parse::<AttemptStatus>().unwrap(),
            AttemptStatus::Dispatched
        );
        assert_eq!(
            "running".parse::<AttemptStatus>().unwrap(),
            AttemptStatus::Running
        );
        assert_eq!(
            "completed".parse::<AttemptStatus>().unwrap(),
            AttemptStatus::Completed
        );
        assert_eq!(
            "failed".parse::<AttemptStatus>().unwrap(),
            AttemptStatus::Failed
        );
        assert_eq!(
            "cancelled".parse::<AttemptStatus>().unwrap(),
            AttemptStatus::Cancelled
        );
        assert!("invalid".parse::<AttemptStatus>().is_err());
    }

    #[test]
    fn test_attempt_status_is_terminal() {
        assert!(!AttemptStatus::Dispatched.is_terminal());
        assert!(!AttemptStatus::Running.is_terminal());
        assert!(AttemptStatus::Completed.is_terminal());
        assert!(AttemptStatus::Failed.is_terminal());
        assert!(AttemptStatus::Cancelled.is_terminal());
    }

    #[test]
    fn test_attempt_status_serialization() {
        let status = AttemptStatus::Running;
        let json = serde_json::to_string(&status).unwrap();
        assert_eq!(json, "\"running\"");

        let parsed: AttemptStatus = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, status);
    }

    // ========================================================================
    // ParseStatusError Tests
    // ========================================================================

    #[test]
    fn test_parse_status_error_display() {
        let err = ParseStatusError("invalid_status".to_string());
        assert_eq!(format!("{}", err), "invalid status: 'invalid_status'");
    }

    // ========================================================================
    // ActiveExecution Tests
    // ========================================================================

    fn create_test_active_execution() -> ActiveExecution {
        ActiveExecution {
            id: Uuid::nil(),
            dag_name: "provision".to_string(),
            dag_version: "1.5".to_string(),
            status: DagStatus::Running,
            progress_percent: 60,
            tasks_completed: 3,
            task_count: 5,
            started_at: Some(Utc::now()),
        }
    }

    #[test]
    fn test_active_execution_major_version() {
        let mut active = create_test_active_execution();

        active.dag_version = "1.5".to_string();
        assert_eq!(active.major_version(), Some(1));

        active.dag_version = "2.0".to_string();
        assert_eq!(active.major_version(), Some(2));

        active.dag_version = "10.3.1".to_string();
        assert_eq!(active.major_version(), Some(10));

        // Invalid versions
        active.dag_version = "".to_string();
        assert_eq!(active.major_version(), None);

        active.dag_version = "abc".to_string();
        assert_eq!(active.major_version(), None);
    }

    #[test]
    fn test_active_execution_from_dag_execution() {
        let exec = create_test_execution();
        let active = ActiveExecution::from(exec.clone());

        assert_eq!(active.id, exec.id);
        assert_eq!(active.dag_name, exec.dag_name);
        assert_eq!(active.dag_version, exec.dag_version);
        assert_eq!(active.status, exec.status);
        assert_eq!(active.progress_percent, exec.progress_percent());
        assert_eq!(active.tasks_completed, exec.tasks_completed);
        assert_eq!(active.task_count, exec.task_count);
        assert_eq!(active.started_at, exec.started_at);
    }

    #[test]
    fn test_active_execution_serialization() {
        let active = create_test_active_execution();
        let json = serde_json::to_string(&active).unwrap();
        let parsed: ActiveExecution = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.id, active.id);
        assert_eq!(parsed.dag_name, active.dag_name);
        assert_eq!(parsed.dag_version, active.dag_version);
        assert_eq!(parsed.status, active.status);
        assert_eq!(parsed.progress_percent, active.progress_percent);
    }
}
