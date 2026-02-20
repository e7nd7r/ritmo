//! Executor abstractions for task execution backends.
//!
//! The executor layer provides the `Executor` trait that abstracts different
//! execution backends:
//!
//! - **LocalExecutor**: Spawns tokio tasks in-process (this crate)
//! - **K8sExecutor**: Launches Kubernetes Jobs (see DES-006)
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │                      Scheduler<B, E>                        │
//! │         (DAG orchestration, dependency resolution)          │
//! │                            │                                │
//! │              "What task should run next?"                   │
//! │                            │                                │
//! │                            ▼                                │
//! │              ┌───────────────────────┐                      │
//! │              │   Executor trait      │  ← abstraction       │
//! │              │   (task execution)    │                      │
//! │              └───────────────────────┘                      │
//! │                            │                                │
//! │              "How do I run this task?"                      │
//! │                            │                                │
//! │        ┌───────────────────┼───────────────────┐            │
//! │        ▼                   ▼                   ▼            │
//! │  ┌───────────┐       ┌───────────┐       ┌───────────┐      │
//! │  │   Local   │       │    K8s    │       │  Future   │      │
//! │  │ Executor  │       │ Executor  │       │ Backends  │      │
//! │  │ (tokio)   │       │  (Jobs)   │       │           │      │
//! │  └───────────┘       └───────────┘       └───────────┘      │
//! └─────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Responsibility Separation
//!
//! | Component | Responsibility |
//! |-----------|----------------|
//! | **Scheduler** | DAG orchestration, dependency resolution, state persistence |
//! | **Executor** | Task execution, retries, timeouts, lifecycle events |
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::executor::{Executor, LocalExecutor, ExecutorConfig};
//!
//! let executor = LocalExecutor::new(ExecutorConfig::default());
//! let outcome = executor.execute(&task, ctx).await?;
//! ```

mod local;

pub use local::LocalExecutor;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{mpsc, Notify};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::dag::TaskDefinition;
use crate::events::{AckError, Event};

// ============================================================================
// EventReceiver - Wrapper for event channel with notification
// ============================================================================

/// Wrapper for event receiver that allows interior mutability and async waiting.
///
/// This is needed because `mpsc::Receiver` requires `&mut self` for `try_recv()`,
/// but we want `process_events()` to take `&self` for ergonomics.
///
/// The `EventReceiver` is created internally by the Executor and exposed via
/// the `events()` method. The Scheduler uses this to receive task lifecycle
/// events (TaskCompleted, TaskFailed, etc.) and update task states.
///
/// Includes a `Notify` for efficient async waiting without busy-polling.
#[derive(Debug)]
pub struct EventReceiver {
    rx: tokio::sync::Mutex<mpsc::Receiver<Event>>,
    notify: Arc<Notify>,
}

impl EventReceiver {
    /// Create a new EventReceiver wrapping an mpsc receiver.
    pub fn new(rx: mpsc::Receiver<Event>) -> Self {
        Self {
            rx: tokio::sync::Mutex::new(rx),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Get a clone of the notify handle for signaling when events arrive.
    ///
    /// The sender side should call `notify.notify_one()` after sending events.
    pub fn notifier(&self) -> Arc<Notify> {
        self.notify.clone()
    }

    /// Try to receive an event without blocking.
    ///
    /// Returns `Some(event)` if an event is available, `None` otherwise.
    /// This is non-blocking and safe to call from `&self`.
    pub fn try_recv(&self) -> Option<Event> {
        let mut guard = self.rx.try_lock().ok()?;
        guard.try_recv().ok()
    }

    /// Wait until an event might be available.
    ///
    /// This efficiently waits using tokio's notification system instead of
    /// busy-polling. After this returns, call `try_recv()` to get events.
    ///
    /// Note: Due to race conditions, `try_recv()` might still return `None`
    /// after `wait()` returns. Always use this in a loop.
    pub async fn wait(&self) {
        self.notify.notified().await;
    }
}

// ============================================================================
// Executor Trait
// ============================================================================

/// Trait for task execution backends.
///
/// The Executor handles the complete task lifecycle:
/// 1. Emits TaskStarted event
/// 2. Runs the task with timeout
/// 3. On failure: check retries, emit TaskRetrying, apply backoff, retry
/// 4. Emit TaskCompleted or TaskFailed
///
/// Different implementations support different execution environments:
/// - LocalExecutor: tokio tasks in-process
/// - K8sExecutor: Kubernetes Jobs (see DES-006)
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::executor::{Executor, ExecutionContext};
///
/// async fn start_task(executor: &impl Executor, task: &Task, ctx: ExecutionContext) {
///     match executor.execute(task, ctx).await {
///         Ok(()) => println!("Task started"),
///         Err(e) => println!("Failed to start: {}", e),
///     }
///     // Results arrive via Scheduler's event_rx as TaskCompleted/TaskFailed events
/// }
/// ```
#[async_trait]
pub trait Executor: Send + Sync + 'static {
    /// Start a task for execution (non-blocking).
    ///
    /// Spawns the task in the background and returns immediately.
    /// The task runs with full retry handling, timeouts, and lifecycle events.
    /// Results are delivered asynchronously via the Executor's event channel
    /// (passed during Executor construction), which flows to Scheduler's `event_rx`:
    /// - `TaskStarted` - Before each attempt
    /// - `TaskRetrying` - Before retry delay
    /// - `TaskCompleted` - On success
    /// - `TaskFailed` - On final failure (after all retries)
    ///
    /// The task should check `ctx.cancellation_token.is_cancelled()` for
    /// cooperative cancellation.
    ///
    /// # Arguments
    /// * `task` - The task to execute
    /// * `ctx` - Execution context with metadata and cancellation token
    ///
    /// # Returns
    /// * `Ok(())` - Task was successfully started
    /// * `Err(ExecutorError)` - Failed to start task
    async fn execute(
        &self,
        task: &TaskDefinition,
        ctx: ExecutionContext,
    ) -> Result<(), ExecutorError>;

    /// Signal cooperative cancellation to a running task.
    ///
    /// Sends a `TaskCancel` event via transport. The Worker receives this
    /// and signals its internal CancellationToken. The task can check
    /// `is_cancelled()` and exit gracefully.
    ///
    /// This is called first, before `cancel_task()`. The Scheduler waits
    /// for the grace period, then calls `cancel_task()` if the task is
    /// still running.
    ///
    /// Implementation varies by backend:
    /// - LocalExecutor: Sends TaskCancel via transport to the Worker
    /// - K8sExecutor: Sends SIGTERM to the Pod (future)
    ///
    /// # Arguments
    /// * `task_id` - The task to signal for cancellation
    /// * `reason` - Human-readable reason for cancellation (for logging)
    ///
    /// # Returns
    /// * `Ok(true)` - Signal sent successfully
    /// * `Ok(false)` - Task not found (already completed)
    /// * `Err(ExecutorError)` - Transport failure
    async fn signal_cancellation(&self, task_id: Uuid, reason: &str)
        -> Result<bool, ExecutorError>;

    /// Forcefully cancel a running task.
    ///
    /// This is called by the Scheduler when:
    /// 1. The DAG is cancelled
    /// 2. A dependent task failed and rollback is triggered
    /// 3. The task doesn't respond to cooperative cancellation within grace period
    ///
    /// Implementation varies by backend:
    /// - LocalExecutor: Aborts the JoinHandle
    /// - K8sExecutor: Deletes the Kubernetes Job
    ///
    /// # Returns
    /// * `Ok(true)` - Task was found and cancellation initiated
    /// * `Ok(false)` - Task not found (already completed or never started)
    /// * `Err(ExecutorError)` - Failed to cancel
    async fn cancel_task(&self, task_id: Uuid) -> Result<bool, ExecutorError>;

    /// Maximum concurrent tasks this executor supports.
    fn max_concurrency(&self) -> usize;

    /// Current number of running tasks.
    fn running_count(&self) -> usize;

    /// Check if executor has capacity for more tasks.
    fn has_capacity(&self) -> bool {
        self.running_count() < self.max_concurrency()
    }

    /// Get the event receiver for task lifecycle events.
    ///
    /// The Scheduler calls this to receive events from executing tasks:
    /// - `TaskStarted` - Before each attempt
    /// - `TaskRetrying` - Before retry delay
    /// - `TaskCompleted` - On success
    /// - `TaskFailed` - On final failure (after all retries)
    ///
    /// The Executor owns the event channel internally and exposes only
    /// the receiver through this method. Events flow:
    /// Worker → Transport → Executor (internal forwarding) → EventReceiver → Scheduler
    fn events(&self) -> &EventReceiver;

    /// Send an acknowledgment to a worker for a specific request.
    ///
    /// Called by the Scheduler after persisting state to acknowledge
    /// that an event was processed. The Executor looks up which worker
    /// sent the original request and relays the ack via transport.
    ///
    /// # Arguments
    /// * `request_id` - The request_id of the event being acknowledged
    /// * `result` - Ok(()) for success, or an AckError
    ///
    /// # Returns
    /// * `Ok(())` - Ack was sent (or worker not found, which is fine)
    /// * `Err(ExecutorError)` - Transport failure
    async fn send_ack(
        &self,
        request_id: Uuid,
        result: Result<(), AckError>,
    ) -> Result<(), ExecutorError>;
}

// ============================================================================
// ExecutorConfig
// ============================================================================

/// Configuration for executor behavior.
#[derive(Debug, Clone)]
pub struct ExecutorConfig {
    /// Maximum concurrent tasks.
    pub max_concurrency: usize,

    /// Default task timeout.
    pub default_timeout: Duration,
}

impl Default for ExecutorConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 4,
            default_timeout: Duration::from_secs(300), // 5 minutes
        }
    }
}

impl ExecutorConfig {
    /// Create a new config with specified values.
    pub fn new(max_concurrency: usize, default_timeout: Duration) -> Self {
        Self {
            max_concurrency,
            default_timeout,
        }
    }

    /// Create config with specific max concurrency.
    pub fn with_max_concurrency(mut self, n: usize) -> Self {
        self.max_concurrency = n;
        self
    }

    /// Create config with specific default timeout.
    pub fn with_default_timeout(mut self, timeout: Duration) -> Self {
        self.default_timeout = timeout;
        self
    }
}

// ============================================================================
// ExecutionContext
// ============================================================================

/// Context provided to executor for task execution.
///
/// Contains metadata about the execution, event channels, and cancellation support.
///
/// # Cancellation
///
/// The `cancellation_token` enables cooperative cancellation. Tasks should check
/// `ctx.is_cancelled()` periodically and exit gracefully when cancelled.
///
/// ```ignore
/// async fn my_task(ctx: &ExecutionContext) -> TaskResult {
///     for item in items {
///         if ctx.is_cancelled() {
///             cleanup().await;
///             return Err(TaskError::cancelled("task cancelled"));
///         }
///         process(item).await?;
///     }
///     Ok(result)
/// }
/// ```
#[derive(Debug)]
pub struct ExecutionContext {
    /// Unique identifier for this DAG execution.
    pub execution_id: Uuid,

    /// Name of the DAG being executed.
    pub dag_name: String,

    /// Unique identifier for this task execution.
    /// Used by cancel_task() to identify running tasks.
    pub task_id: Uuid,

    /// Task name (for logging and events).
    pub task_name: String,

    /// Unique identifier for this specific attempt.
    /// Used for idempotent event handling and attempt tracking.
    pub attempt_id: Uuid,

    /// Current attempt number (1-indexed).
    pub attempt: u32,

    /// Maximum attempts allowed (from RetryConfig).
    pub max_attempts: u32,

    /// Task timeout override (None = use executor default).
    pub timeout: Option<Duration>,

    /// Token for cooperative cancellation.
    ///
    /// The Scheduler owns this token and calls `token.cancel()` to request
    /// graceful shutdown. Tasks should check `is_cancelled()` periodically.
    /// If the task doesn't respond within the grace period, the Scheduler
    /// calls `executor.cancel_task()` for forceful termination.
    pub cancellation_token: CancellationToken,

    /// The execution's payload for DAG building.
    ///
    /// Workers need this payload to rebuild the DAG from the registry.
    /// The DagBuilder uses this payload to construct the task graph.
    pub execution_payload: serde_json::Value,

    /// Assembled task input for the task function (DES-007 Task I/O Model).
    ///
    /// This is the output of `assemble_task_input()`:
    /// - Root tasks: `{"_ctx": {...}}`
    /// - Dependent tasks: `{"dep_name": <output>, ..., "_ctx": {...}}`
    ///
    /// Distinct from `execution_payload` which is the raw DAG struct data
    /// used by `DagBuilder::build()` to reconstruct the task graph.
    pub task_input: serde_json::Value,
}

impl ExecutionContext {
    /// Create a new execution context.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        execution_id: Uuid,
        dag_name: impl Into<String>,
        task_id: Uuid,
        task_name: impl Into<String>,
        attempt_id: Uuid,
        attempt: u32,
        max_attempts: u32,
        timeout: Option<Duration>,
        cancellation_token: CancellationToken,
        execution_payload: serde_json::Value,
        task_input: serde_json::Value,
    ) -> Self {
        Self {
            execution_id,
            dag_name: dag_name.into(),
            task_id,
            task_name: task_name.into(),
            attempt_id,
            attempt,
            max_attempts,
            timeout,
            cancellation_token,
            execution_payload,
            task_input,
        }
    }

    /// Check if cancellation was requested.
    pub fn is_cancelled(&self) -> bool {
        self.cancellation_token.is_cancelled()
    }
}

// ============================================================================
// TaskOutcome
// ============================================================================

/// Result of task execution (after all retries exhausted).
#[derive(Debug, Clone, PartialEq)]
pub enum TaskOutcome {
    /// Task completed successfully.
    Completed(serde_json::Value),

    /// Task failed after exhausting retries.
    Failed {
        /// Error message from the last attempt.
        error: String,
        /// The final attempt number.
        final_attempt: u32,
    },

    /// Task timed out.
    TimedOut {
        /// Duration in milliseconds before timeout.
        duration_ms: u64,
    },

    /// Task was cancelled.
    Cancelled,
}

impl TaskOutcome {
    /// Check if the outcome is successful.
    pub fn is_success(&self) -> bool {
        matches!(self, TaskOutcome::Completed(_))
    }

    /// Check if the outcome is a failure.
    pub fn is_failed(&self) -> bool {
        matches!(self, TaskOutcome::Failed { .. })
    }

    /// Check if the outcome is a timeout.
    pub fn is_timeout(&self) -> bool {
        matches!(self, TaskOutcome::TimedOut { .. })
    }

    /// Check if the outcome is a cancellation.
    pub fn is_cancelled(&self) -> bool {
        matches!(self, TaskOutcome::Cancelled)
    }

    /// Get the error message if failed.
    pub fn error_message(&self) -> Option<&str> {
        match self {
            TaskOutcome::Failed { error, .. } => Some(error),
            _ => None,
        }
    }

    /// Get the result value if completed.
    pub fn into_result(self) -> Option<serde_json::Value> {
        match self {
            TaskOutcome::Completed(v) => Some(v),
            _ => None,
        }
    }

    /// Get the result value by reference if completed.
    pub fn as_result(&self) -> Option<&serde_json::Value> {
        match self {
            TaskOutcome::Completed(v) => Some(v),
            _ => None,
        }
    }
}

// ============================================================================
// ExecutorError
// ============================================================================

/// Executor-level errors (not task failures).
///
/// These represent failures in the executor itself, not in task logic.
/// Task failures are returned as `TaskOutcome::Failed`.
#[derive(Debug, thiserror::Error)]
pub enum ExecutorError {
    /// Failed to spawn task (resource exhaustion, etc.).
    #[error("failed to spawn task: {0}")]
    SpawnFailed(String),

    /// Task panicked during execution.
    #[error("task panicked: {0}")]
    Panic(String),

    /// Internal executor error.
    #[error("executor error: {0}")]
    Internal(String),
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_task_outcome_is_success() {
        assert!(TaskOutcome::Completed(serde_json::json!({})).is_success());
        assert!(!TaskOutcome::Failed {
            error: "err".into(),
            final_attempt: 1
        }
        .is_success());
        assert!(!TaskOutcome::TimedOut { duration_ms: 100 }.is_success());
        assert!(!TaskOutcome::Cancelled.is_success());
    }

    #[test]
    fn test_task_outcome_is_failed() {
        assert!(!TaskOutcome::Completed(serde_json::json!({})).is_failed());
        assert!(TaskOutcome::Failed {
            error: "err".into(),
            final_attempt: 1
        }
        .is_failed());
        assert!(!TaskOutcome::TimedOut { duration_ms: 100 }.is_failed());
        assert!(!TaskOutcome::Cancelled.is_failed());
    }

    #[test]
    fn test_task_outcome_is_timeout() {
        assert!(!TaskOutcome::Completed(serde_json::json!({})).is_timeout());
        assert!(!TaskOutcome::Failed {
            error: "err".into(),
            final_attempt: 1
        }
        .is_timeout());
        assert!(TaskOutcome::TimedOut { duration_ms: 100 }.is_timeout());
        assert!(!TaskOutcome::Cancelled.is_timeout());
    }

    #[test]
    fn test_task_outcome_is_cancelled() {
        assert!(!TaskOutcome::Completed(serde_json::json!({})).is_cancelled());
        assert!(!TaskOutcome::Failed {
            error: "err".into(),
            final_attempt: 1
        }
        .is_cancelled());
        assert!(!TaskOutcome::TimedOut { duration_ms: 100 }.is_cancelled());
        assert!(TaskOutcome::Cancelled.is_cancelled());
    }

    #[test]
    fn test_task_outcome_error_message() {
        assert_eq!(
            TaskOutcome::Completed(serde_json::json!({})).error_message(),
            None
        );
        assert_eq!(
            TaskOutcome::Failed {
                error: "test error".into(),
                final_attempt: 1
            }
            .error_message(),
            Some("test error")
        );
        assert_eq!(
            TaskOutcome::TimedOut { duration_ms: 100 }.error_message(),
            None
        );
        assert_eq!(TaskOutcome::Cancelled.error_message(), None);
    }

    #[test]
    fn test_task_outcome_into_result() {
        let value = serde_json::json!({"key": "value"});
        let outcome = TaskOutcome::Completed(value.clone());
        assert_eq!(outcome.into_result(), Some(value));

        let failed = TaskOutcome::Failed {
            error: "err".into(),
            final_attempt: 1,
        };
        assert_eq!(failed.into_result(), None);
    }

    #[test]
    fn test_task_outcome_as_result() {
        let value = serde_json::json!({"key": "value"});
        let outcome = TaskOutcome::Completed(value.clone());
        assert_eq!(outcome.as_result(), Some(&value));

        let failed = TaskOutcome::Failed {
            error: "err".into(),
            final_attempt: 1,
        };
        assert_eq!(failed.as_result(), None);
    }

    #[test]
    fn test_task_outcome_equality() {
        let outcome1 = TaskOutcome::Completed(serde_json::json!({"a": 1}));
        let outcome2 = TaskOutcome::Completed(serde_json::json!({"a": 1}));
        let outcome3 = TaskOutcome::Completed(serde_json::json!({"a": 2}));

        assert_eq!(outcome1, outcome2);
        assert_ne!(outcome1, outcome3);

        assert_eq!(TaskOutcome::Cancelled, TaskOutcome::Cancelled);
        assert_ne!(
            TaskOutcome::Cancelled,
            TaskOutcome::TimedOut { duration_ms: 100 }
        );
    }

    #[test]
    fn test_executor_error_display() {
        let err = ExecutorError::SpawnFailed("no resources".into());
        assert_eq!(format!("{}", err), "failed to spawn task: no resources");

        let err = ExecutorError::Panic("task panicked".into());
        assert_eq!(format!("{}", err), "task panicked: task panicked");

        let err = ExecutorError::Internal("unknown".into());
        assert_eq!(format!("{}", err), "executor error: unknown");
    }

    #[test]
    fn test_executor_config_default() {
        let config = ExecutorConfig::default();
        assert_eq!(config.max_concurrency, 4);
        assert_eq!(config.default_timeout, Duration::from_secs(300));
    }

    #[test]
    fn test_executor_config_builder() {
        let config = ExecutorConfig::default()
            .with_max_concurrency(8)
            .with_default_timeout(Duration::from_secs(60));
        assert_eq!(config.max_concurrency, 8);
        assert_eq!(config.default_timeout, Duration::from_secs(60));
    }

    #[test]
    fn test_executor_config_new() {
        let config = ExecutorConfig::new(16, Duration::from_secs(120));
        assert_eq!(config.max_concurrency, 16);
        assert_eq!(config.default_timeout, Duration::from_secs(120));
    }

    #[test]
    fn test_execution_context_new() {
        let token = CancellationToken::new();
        let attempt_id = Uuid::now_v7();
        let ctx = ExecutionContext::new(
            Uuid::nil(),
            "test_dag",
            Uuid::nil(),
            "test_task",
            attempt_id,
            1,
            3,
            Some(Duration::from_secs(60)),
            token,
            serde_json::json!({"test": "payload"}),
            serde_json::json!({"_ctx": {}}),
        );
        assert_eq!(ctx.dag_name, "test_dag");
        assert_eq!(ctx.task_name, "test_task");
        assert_eq!(ctx.attempt_id, attempt_id);
        assert_eq!(ctx.attempt, 1);
        assert_eq!(ctx.max_attempts, 3);
        assert_eq!(ctx.timeout, Some(Duration::from_secs(60)));
        assert_eq!(
            ctx.execution_payload,
            serde_json::json!({"test": "payload"})
        );
        assert_eq!(ctx.task_input, serde_json::json!({"_ctx": {}}));
    }

    #[test]
    fn test_execution_context_is_cancelled() {
        let token = CancellationToken::new();
        let ctx = ExecutionContext::new(
            Uuid::nil(),
            "test_dag",
            Uuid::nil(),
            "test_task",
            Uuid::now_v7(),
            1,
            3,
            None,
            token.clone(),
            serde_json::json!({}),
            serde_json::json!({}),
        );

        assert!(!ctx.is_cancelled());
        token.cancel();
        assert!(ctx.is_cancelled());
    }
}
