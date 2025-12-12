//! LocalExecutor implementation.
//!
//! The LocalExecutor runs tasks as tokio tasks in the current process.
//! This is suitable for CLI tools and small-scale deployments.
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────┐
//! │                       LocalExecutor                              │
//! │  ┌─────────────────────────────────────────────────────────────┐│
//! │  │  config: ExecutorConfig                                     ││
//! │  │  running_tasks: Arc<RwLock<HashMap<Uuid, RunningTask>>>     ││
//! │  └─────────────────────────────────────────────────────────────┘│
//! │                            │                                     │
//! │                      execute(task)                               │
//! │                            │                                     │
//! │                            ▼                                     │
//! │                   ┌─────────────────┐                            │
//! │                   │  tokio::spawn   │                            │
//! │                   │  + Worker       │                            │
//! │                   └─────────────────┘                            │
//! └─────────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Implementation Tasks
//!
//! - E05: LocalExecutor struct with config and running_tasks (this file)
//! - E06: Implement retry loop with backoff and cancellation
//! - E07: Implement timeout handling with tokio::select!
//! - E08: Implement cancel_task() for LocalExecutor
//! - E09: Unit tests for LocalExecutor
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::executor::{LocalExecutor, ExecutorConfig};
//!
//! // Create with default config
//! let executor = LocalExecutor::new(ExecutorConfig::default());
//!
//! // Or with custom concurrency
//! let executor = LocalExecutor::with_max_concurrency(8);
//!
//! // Check capacity
//! if executor.has_capacity() {
//!     // Submit task...
//! }
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::RwLock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use chrono::Utc;
use tokio::sync::mpsc;

use super::{ExecutionContext, Executor, ExecutorConfig, ExecutorError, TaskOutcome};
use crate::dag::Task;
use crate::events::{AcknowledgedEvent, Event, EventSender};
use crate::types::RetryConfig;

/// A running task tracked by the LocalExecutor.
///
/// Contains the tokio JoinHandle and cancellation token for lifecycle management.
pub(crate) struct RunningTask {
    /// Handle to the spawned tokio task.
    pub handle: JoinHandle<()>,

    /// Token for cooperative cancellation.
    pub cancellation_token: CancellationToken,
}

/// Executor that runs tasks as tokio tasks in the current process.
///
/// This is the Phase 0 executor - simple, single-process execution.
/// Suitable for CLI tools and small-scale deployments.
///
/// # Thread Safety
///
/// LocalExecutor is `Clone` and can be shared across tasks. All internal
/// state is wrapped in `Arc` for safe concurrent access.
///
/// # Capacity Management
///
/// The executor tracks running tasks and enforces `max_concurrency`.
/// Use `has_capacity()` to check before submitting new tasks.
#[derive(Clone)]
pub struct LocalExecutor {
    /// Configuration for executor behavior.
    config: ExecutorConfig,

    /// Currently running tasks, keyed by task_id.
    running_tasks: Arc<RwLock<HashMap<Uuid, RunningTask>>>,
}

impl LocalExecutor {
    /// Create a new LocalExecutor with the given configuration.
    ///
    /// # Arguments
    ///
    /// * `config` - Configuration controlling concurrency and timeouts
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::executor::{LocalExecutor, ExecutorConfig};
    /// use std::time::Duration;
    ///
    /// let config = ExecutorConfig::default()
    ///     .with_max_concurrency(8)
    ///     .with_default_timeout(Duration::from_secs(60));
    ///
    /// let executor = LocalExecutor::new(config);
    /// ```
    pub fn new(config: ExecutorConfig) -> Self {
        Self {
            config,
            running_tasks: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Create a LocalExecutor with specified max concurrency.
    ///
    /// Uses default timeout from `ExecutorConfig::default()`.
    ///
    /// # Arguments
    ///
    /// * `n` - Maximum concurrent tasks
    ///
    /// # Example
    ///
    /// ```
    /// use pergamini_orchestrator::executor::LocalExecutor;
    ///
    /// let executor = LocalExecutor::with_max_concurrency(16);
    /// assert_eq!(executor.max_concurrency(), 16);
    /// ```
    pub fn with_max_concurrency(n: usize) -> Self {
        Self::new(ExecutorConfig::default().with_max_concurrency(n))
    }

    /// Get the executor configuration.
    pub fn config(&self) -> &ExecutorConfig {
        &self.config
    }

    /// Maximum concurrent tasks this executor supports.
    pub fn max_concurrency(&self) -> usize {
        self.config.max_concurrency
    }

    /// Current number of running tasks.
    pub fn running_count(&self) -> usize {
        self.running_tasks.read().len()
    }

    /// Check if executor has capacity for more tasks.
    pub fn has_capacity(&self) -> bool {
        self.running_count() < self.max_concurrency()
    }

    /// Register a running task.
    ///
    /// Called internally when a task is spawned.
    #[allow(dead_code)] // Will be used in E06
    pub(crate) fn register_task(&self, task_id: Uuid, running_task: RunningTask) {
        self.running_tasks.write().insert(task_id, running_task);
    }

    /// Unregister a completed task.
    ///
    /// Called internally when a task completes or is cancelled.
    #[allow(dead_code)] // Will be used in E06
    pub(crate) fn unregister_task(&self, task_id: &Uuid) -> Option<RunningTask> {
        self.running_tasks.write().remove(task_id)
    }

    /// Get the cancellation token for a running task.
    ///
    /// Returns None if the task is not found.
    #[allow(dead_code)] // Will be used in E08
    pub(crate) fn get_cancellation_token(&self, task_id: &Uuid) -> Option<CancellationToken> {
        self.running_tasks
            .read()
            .get(task_id)
            .map(|t| t.cancellation_token.clone())
    }

    /// Execute a task with retry loop and exponential backoff.
    ///
    /// This method handles the retry loop logic:
    /// - Checks cancellation before each attempt
    /// - Executes the provided task function
    /// - On failure, calculates exponential backoff delay
    /// - Waits for the delay with cancellation check using `tokio::select!`
    /// - Emits TaskRetrying events when retrying
    ///
    /// # Arguments
    ///
    /// * `task` - The task being executed (for retry config)
    /// * `ctx` - Execution context with metadata and cancellation token
    /// * `execute_fn` - Async function that performs a single execution attempt
    ///
    /// # Type Parameters
    ///
    /// * `F` - Function type that takes attempt number and returns a future
    /// * `Fut` - Future type that resolves to Result<Value, String>
    ///
    /// # Returns
    ///
    /// * `Ok(TaskOutcome::Completed(value))` - Task succeeded
    /// * `Ok(TaskOutcome::Failed { error, final_attempt })` - Task failed after all retries
    /// * `Ok(TaskOutcome::Cancelled)` - Task was cancelled
    /// * `Err(ExecutorError)` - Executor-level failure
    #[allow(dead_code)] // Will be used in E07
    pub(crate) async fn execute_with_retries<F, Fut>(
        &self,
        task: &Task,
        ctx: &ExecutionContext,
        execute_fn: F,
    ) -> Result<TaskOutcome, ExecutorError>
    where
        F: Fn(u32) -> Fut,
        Fut: std::future::Future<Output = Result<serde_json::Value, String>>,
    {
        let retry_config = &task.retry_config;
        let mut attempt = 1u32;

        loop {
            // Check cancellation before each attempt
            if ctx.is_cancelled() {
                return Ok(TaskOutcome::Cancelled);
            }

            // Execute the task
            match execute_fn(attempt).await {
                Ok(result) => return Ok(TaskOutcome::Completed(result)),
                Err(error) => {
                    // Check if we've exhausted retries
                    if attempt >= retry_config.max_attempts {
                        return Ok(TaskOutcome::Failed {
                            error,
                            final_attempt: attempt,
                        });
                    }

                    // Calculate backoff delay
                    let delay = Self::calculate_backoff(retry_config, attempt);

                    // Emit TaskRetrying event
                    let event = Event::TaskRetrying {
                        execution_id: ctx.execution_id,
                        dag_name: ctx.dag_name.clone(),
                        task_id: ctx.task_id,
                        task_name: ctx.task_name.clone(),
                        attempt,
                        max_attempts: retry_config.max_attempts,
                        delay_ms: delay.as_millis() as u64,
                        payload: task.payload.clone(),
                        timestamp: chrono::Utc::now(),
                    };

                    // Best-effort event send (don't fail retry on event send failure)
                    let _ = ctx.event_tx.try_send(event);

                    // Wait for delay with cancellation check
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {
                            // Continue to next attempt
                        }
                        _ = ctx.cancellation_token.cancelled() => {
                            return Ok(TaskOutcome::Cancelled);
                        }
                    }

                    attempt += 1;
                }
            }
        }
    }

    /// Execute a future with timeout and cancellation support.
    ///
    /// Uses `tokio::select!` to race the task execution against:
    /// - Timeout (from ctx.timeout or executor default)
    /// - Cancellation (from ctx.cancellation_token)
    ///
    /// # Arguments
    ///
    /// * `ctx` - Execution context with timeout and cancellation token
    /// * `task_future` - The future to execute
    ///
    /// # Returns
    ///
    /// * `Ok(Ok(value))` - Task completed successfully
    /// * `Ok(Err(error))` - Task returned an error (retryable)
    /// * `Err(TaskOutcome::TimedOut { .. })` - Task timed out (retryable)
    /// * `Err(TaskOutcome::Cancelled)` - Task was cancelled
    pub(crate) async fn execute_with_timeout<F>(
        &self,
        ctx: &ExecutionContext,
        task_future: F,
    ) -> Result<Result<serde_json::Value, String>, TaskOutcome>
    where
        F: std::future::Future<Output = Result<serde_json::Value, String>>,
    {
        let timeout_duration = ctx.timeout.unwrap_or(self.config.default_timeout);

        tokio::select! {
            // Task completed (success or failure)
            result = task_future => Ok(result),

            // Timeout elapsed
            _ = tokio::time::sleep(timeout_duration) => {
                Err(TaskOutcome::TimedOut {
                    duration_ms: timeout_duration.as_millis() as u64,
                })
            }

            // Cancellation requested
            _ = ctx.cancellation_token.cancelled() => {
                Err(TaskOutcome::Cancelled)
            }
        }
    }

    /// Calculate backoff delay for the given attempt using exponential backoff.
    ///
    /// Formula: `initial_delay * backoff_multiplier^(attempt - 1)`
    /// Result is capped at `max_delay`.
    ///
    /// # Arguments
    ///
    /// * `retry_config` - Configuration with delay and multiplier settings
    /// * `attempt` - Current attempt number (1-indexed)
    ///
    /// # Returns
    ///
    /// Duration to wait before the next attempt.
    #[cfg_attr(not(test), allow(dead_code))]
    fn calculate_backoff(retry_config: &RetryConfig, attempt: u32) -> Duration {
        // Exponential backoff: initial_delay * multiplier^(attempt-1)
        let exponent = (attempt.saturating_sub(1)) as i32;
        let multiplier = retry_config.backoff_multiplier.powi(exponent);
        let delay_ms = (retry_config.initial_delay.as_millis() as f64 * multiplier) as u64;
        let delay = Duration::from_millis(delay_ms);

        // Cap at max_delay
        delay.min(retry_config.max_delay)
    }
}

impl Default for LocalExecutor {
    fn default() -> Self {
        Self::new(ExecutorConfig::default())
    }
}

#[async_trait]
impl Executor for LocalExecutor {
    /// Execute a single task with full retry handling.
    ///
    /// This method:
    /// 1. Emits TaskStarted event
    /// 2. Executes task with retries and timeout handling
    /// 3. Emits TaskCompleted or TaskFailed based on outcome
    ///
    /// The task receives an EventSender for emitting TaskMessage events during execution.
    async fn execute(
        &self,
        task: &Task,
        ctx: ExecutionContext,
    ) -> Result<TaskOutcome, ExecutorError> {
        let retry_config = &task.retry_config;
        let mut attempt = 1u32;

        loop {
            // Check cancellation before each attempt
            if ctx.is_cancelled() {
                return Ok(TaskOutcome::Cancelled);
            }

            // Emit TaskStarted event
            let _ = ctx.event_tx.try_send(Event::TaskStarted {
                execution_id: ctx.execution_id,
                dag_name: ctx.dag_name.clone(),
                task_id: ctx.task_id,
                task_name: task.name.clone(),
                attempt,
                max_attempts: retry_config.max_attempts,
                payload: task.payload.clone(),
                timestamp: Utc::now(),
            });

            // Create EventSender for task to emit TaskMessage events
            let (ack_tx, mut ack_rx) = mpsc::channel::<AcknowledgedEvent>(100);
            let event_sender = EventSender::new(
                ctx.execution_id,
                ctx.dag_name.clone(),
                ctx.task_id,
                task.name.clone(),
                task.payload.clone(),
                ack_tx,
            );

            // Spawn a task to forward TaskMessage events and auto-acknowledge
            let event_tx = ctx.event_tx.clone();
            let forwarder_handle = tokio::spawn(async move {
                while let Some(ack_event) = ack_rx.recv().await {
                    // Forward the event to the main event channel
                    let _ = event_tx.try_send(ack_event.event);
                    // Acknowledge receipt
                    let _ = ack_event.ack_tx.send(Ok(()));
                }
            });

            // Execute with timeout
            let timeout_result = self
                .execute_with_timeout(&ctx, async {
                    match task.execute(event_sender).await {
                        Ok(value) => Ok(value),
                        Err(e) => Err(e.to_string()),
                    }
                })
                .await;

            // Stop the forwarder (drop the sender side by letting event_sender go out of scope)
            forwarder_handle.abort();

            match timeout_result {
                // Task completed successfully
                Ok(Ok(value)) => {
                    let _ = ctx.event_tx.try_send(Event::TaskCompleted {
                        execution_id: ctx.execution_id,
                        dag_name: ctx.dag_name.clone(),
                        task_id: ctx.task_id,
                        task_name: task.name.clone(),
                        attempt,
                        result: value.clone(),
                        payload: task.payload.clone(),
                        timestamp: Utc::now(),
                    });
                    return Ok(TaskOutcome::Completed(value));
                }

                // Task returned an error
                Ok(Err(error)) => {
                    let will_retry = attempt < retry_config.max_attempts;

                    let _ = ctx.event_tx.try_send(Event::TaskFailed {
                        execution_id: ctx.execution_id,
                        dag_name: ctx.dag_name.clone(),
                        task_id: ctx.task_id,
                        task_name: task.name.clone(),
                        error: error.clone(),
                        attempt,
                        max_attempts: retry_config.max_attempts,
                        will_retry,
                        payload: task.payload.clone(),
                        timestamp: Utc::now(),
                    });

                    if !will_retry {
                        return Ok(TaskOutcome::Failed {
                            error,
                            final_attempt: attempt,
                        });
                    }

                    // Emit TaskRetrying and wait for backoff
                    let delay = Self::calculate_backoff(retry_config, attempt);
                    let _ = ctx.event_tx.try_send(Event::TaskRetrying {
                        execution_id: ctx.execution_id,
                        dag_name: ctx.dag_name.clone(),
                        task_id: ctx.task_id,
                        task_name: task.name.clone(),
                        attempt,
                        max_attempts: retry_config.max_attempts,
                        delay_ms: delay.as_millis() as u64,
                        payload: task.payload.clone(),
                        timestamp: Utc::now(),
                    });

                    // Wait for delay with cancellation check
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = ctx.cancellation_token.cancelled() => {
                            return Ok(TaskOutcome::Cancelled);
                        }
                    }

                    attempt += 1;
                }

                // Task timed out
                Err(TaskOutcome::TimedOut { duration_ms }) => {
                    let error = format!("task timed out after {}ms", duration_ms);
                    let will_retry = attempt < retry_config.max_attempts;

                    let _ = ctx.event_tx.try_send(Event::TaskFailed {
                        execution_id: ctx.execution_id,
                        dag_name: ctx.dag_name.clone(),
                        task_id: ctx.task_id,
                        task_name: task.name.clone(),
                        error: error.clone(),
                        attempt,
                        max_attempts: retry_config.max_attempts,
                        will_retry,
                        payload: task.payload.clone(),
                        timestamp: Utc::now(),
                    });

                    if !will_retry {
                        return Ok(TaskOutcome::TimedOut { duration_ms });
                    }

                    // Emit TaskRetrying and wait for backoff
                    let delay = Self::calculate_backoff(retry_config, attempt);
                    let _ = ctx.event_tx.try_send(Event::TaskRetrying {
                        execution_id: ctx.execution_id,
                        dag_name: ctx.dag_name.clone(),
                        task_id: ctx.task_id,
                        task_name: task.name.clone(),
                        attempt,
                        max_attempts: retry_config.max_attempts,
                        delay_ms: delay.as_millis() as u64,
                        payload: task.payload.clone(),
                        timestamp: Utc::now(),
                    });

                    // Wait for delay with cancellation check
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = ctx.cancellation_token.cancelled() => {
                            return Ok(TaskOutcome::Cancelled);
                        }
                    }

                    attempt += 1;
                }

                // Task was cancelled
                Err(TaskOutcome::Cancelled) => {
                    return Ok(TaskOutcome::Cancelled);
                }

                // Unexpected outcome (shouldn't happen)
                Err(outcome) => {
                    return Ok(outcome);
                }
            }
        }
    }

    /// Forcefully cancel a running task.
    ///
    /// This method:
    /// 1. Removes the task from running_tasks
    /// 2. Signals cooperative cancellation via the token
    /// 3. Aborts the JoinHandle for forceful termination
    ///
    /// # Returns
    ///
    /// * `Ok(true)` - Task was found and cancellation initiated
    /// * `Ok(false)` - Task not found (already completed or never started)
    async fn cancel_task(&self, task_id: Uuid) -> Result<bool, ExecutorError> {
        let task = self.running_tasks.write().remove(&task_id);

        match task {
            Some(running) => {
                // 1. Signal cooperative cancellation
                running.cancellation_token.cancel();
                // 2. Abort the task handle (forceful)
                running.handle.abort();
                Ok(true)
            }
            None => Ok(false), // Task not found
        }
    }

    fn max_concurrency(&self) -> usize {
        self.config.max_concurrency
    }

    fn running_count(&self) -> usize {
        self.running_tasks.read().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::BoxFuture;
    use serde_json::json;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;
    use tokio::sync::mpsc;

    use crate::events::EventSender;
    use crate::TaskResult;

    /// Helper to create a test Task with given retry config.
    fn test_task(retry_config: RetryConfig) -> Task {
        Task::new(
            "test_task",
            json!({}),
            retry_config,
            None,
            |_events: EventSender| -> BoxFuture<'static, TaskResult<serde_json::Value>> {
                Box::pin(async { Ok(json!({})) })
            },
        )
        .with_idempotent(true)
    }

    /// Helper to create a test ExecutionContext.
    fn test_context(
        cancellation_token: CancellationToken,
    ) -> (ExecutionContext, mpsc::Receiver<Event>) {
        test_context_with_timeout(cancellation_token, None)
    }

    /// Helper to create a test ExecutionContext with optional timeout.
    fn test_context_with_timeout(
        cancellation_token: CancellationToken,
        timeout: Option<Duration>,
    ) -> (ExecutionContext, mpsc::Receiver<Event>) {
        let (tx, rx) = mpsc::channel(10);
        let ctx = ExecutionContext::new(
            Uuid::now_v7(),
            "test_dag",
            Uuid::now_v7(),
            "test_task",
            1,
            3,
            timeout,
            tx,
            cancellation_token,
        );
        (ctx, rx)
    }

    #[test]
    fn test_local_executor_new() {
        let config = ExecutorConfig::new(8, Duration::from_secs(120));
        let executor = LocalExecutor::new(config);

        assert_eq!(executor.max_concurrency(), 8);
        assert_eq!(executor.config().default_timeout, Duration::from_secs(120));
    }

    #[test]
    fn test_local_executor_with_max_concurrency() {
        let executor = LocalExecutor::with_max_concurrency(16);
        assert_eq!(executor.max_concurrency(), 16);
    }

    #[test]
    fn test_local_executor_default() {
        let executor = LocalExecutor::default();
        assert_eq!(executor.max_concurrency(), 4);
        assert_eq!(executor.config().default_timeout, Duration::from_secs(300));
    }

    #[tokio::test]
    async fn test_local_executor_clone() {
        let executor1 = LocalExecutor::with_max_concurrency(8);
        let executor2 = executor1.clone();

        // Both should see the same running_tasks
        assert_eq!(executor1.running_count(), 0);
        assert_eq!(executor2.running_count(), 0);

        // Register a task via executor1
        let task_id = Uuid::now_v7();
        let token = CancellationToken::new();
        let handle = tokio::spawn(async {});
        executor1.register_task(
            task_id,
            RunningTask {
                handle,
                cancellation_token: token,
            },
        );

        // executor2 should see it too
        assert_eq!(executor1.running_count(), 1);
        assert_eq!(executor2.running_count(), 1);
    }

    #[tokio::test]
    async fn test_local_executor_capacity() {
        let executor = LocalExecutor::with_max_concurrency(2);

        assert!(executor.has_capacity());
        assert_eq!(executor.running_count(), 0);

        // Register first task
        let task1 = Uuid::now_v7();
        executor.register_task(
            task1,
            RunningTask {
                handle: tokio::spawn(async {}),
                cancellation_token: CancellationToken::new(),
            },
        );
        assert!(executor.has_capacity());
        assert_eq!(executor.running_count(), 1);

        // Register second task - now at capacity
        let task2 = Uuid::now_v7();
        executor.register_task(
            task2,
            RunningTask {
                handle: tokio::spawn(async {}),
                cancellation_token: CancellationToken::new(),
            },
        );
        assert!(!executor.has_capacity());
        assert_eq!(executor.running_count(), 2);

        // Unregister one - capacity restored
        executor.unregister_task(&task1);
        assert!(executor.has_capacity());
        assert_eq!(executor.running_count(), 1);
    }

    #[tokio::test]
    async fn test_local_executor_get_cancellation_token() {
        let executor = LocalExecutor::default();
        let task_id = Uuid::now_v7();
        let token = CancellationToken::new();

        // Not registered yet
        assert!(executor.get_cancellation_token(&task_id).is_none());

        // Register
        executor.register_task(
            task_id,
            RunningTask {
                handle: tokio::spawn(async {}),
                cancellation_token: token.clone(),
            },
        );

        // Now we can get it
        let retrieved = executor.get_cancellation_token(&task_id);
        assert!(retrieved.is_some());

        // Cancel via retrieved token
        retrieved.unwrap().cancel();
        assert!(token.is_cancelled());
    }

    #[tokio::test]
    async fn test_local_executor_unregister_returns_task() {
        let executor = LocalExecutor::default();
        let task_id = Uuid::now_v7();

        executor.register_task(
            task_id,
            RunningTask {
                handle: tokio::spawn(async {}),
                cancellation_token: CancellationToken::new(),
            },
        );

        // Unregister returns the task
        let task = executor.unregister_task(&task_id);
        assert!(task.is_some());

        // Second unregister returns None
        let task2 = executor.unregister_task(&task_id);
        assert!(task2.is_none());
    }

    // ==========================================================================
    // Retry Loop Tests (E06)
    // ==========================================================================

    #[test]
    fn test_calculate_backoff_first_attempt() {
        let config = RetryConfig {
            max_attempts: 3,
            initial_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(10),
            backoff_multiplier: 2.0,
        };

        // First attempt: initial_delay * 2^0 = 100ms
        let delay = LocalExecutor::calculate_backoff(&config, 1);
        assert_eq!(delay, Duration::from_millis(100));
    }

    #[test]
    fn test_calculate_backoff_exponential() {
        let config = RetryConfig {
            max_attempts: 5,
            initial_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(10),
            backoff_multiplier: 2.0,
        };

        // Second attempt: 100ms * 2^1 = 200ms
        assert_eq!(
            LocalExecutor::calculate_backoff(&config, 2),
            Duration::from_millis(200)
        );

        // Third attempt: 100ms * 2^2 = 400ms
        assert_eq!(
            LocalExecutor::calculate_backoff(&config, 3),
            Duration::from_millis(400)
        );

        // Fourth attempt: 100ms * 2^3 = 800ms
        assert_eq!(
            LocalExecutor::calculate_backoff(&config, 4),
            Duration::from_millis(800)
        );
    }

    #[test]
    fn test_calculate_backoff_capped_at_max() {
        let config = RetryConfig {
            max_attempts: 10,
            initial_delay: Duration::from_millis(100),
            max_delay: Duration::from_millis(500), // Low max to test capping
            backoff_multiplier: 2.0,
        };

        // Fifth attempt would be: 100ms * 2^4 = 1600ms, but capped at 500ms
        let delay = LocalExecutor::calculate_backoff(&config, 5);
        assert_eq!(delay, Duration::from_millis(500));
    }

    #[tokio::test]
    async fn test_execute_with_retries_success_first_attempt() {
        let executor = LocalExecutor::default();
        let task = test_task(RetryConfig::default());
        let (ctx, _rx) = test_context(CancellationToken::new());

        let result = executor
            .execute_with_retries(&task, &ctx, |_attempt| async {
                Ok(json!({"result": "success"}))
            })
            .await;

        assert!(result.is_ok());
        let outcome = result.unwrap();
        assert!(outcome.is_success());
        assert_eq!(outcome.as_result(), Some(&json!({"result": "success"})));
    }

    #[tokio::test]
    async fn test_execute_with_retries_success_after_retry() {
        let executor = LocalExecutor::default();
        let task = test_task(RetryConfig {
            max_attempts: 3,
            initial_delay: Duration::from_millis(1), // Very short for testing
            max_delay: Duration::from_millis(10),
            backoff_multiplier: 2.0,
        });
        let (ctx, _rx) = test_context(CancellationToken::new());

        let attempt_counter = Arc::new(AtomicU32::new(0));
        let counter = attempt_counter.clone();

        let result = executor
            .execute_with_retries(&task, &ctx, |attempt| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    if attempt < 2 {
                        Err("transient error".to_string())
                    } else {
                        Ok(json!({"attempt": attempt}))
                    }
                }
            })
            .await;

        assert!(result.is_ok());
        let outcome = result.unwrap();
        assert!(outcome.is_success());
        assert_eq!(outcome.as_result(), Some(&json!({"attempt": 2})));
        assert_eq!(attempt_counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_execute_with_retries_exhausts_max_attempts() {
        let executor = LocalExecutor::default();
        let task = test_task(RetryConfig {
            max_attempts: 3,
            initial_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(10),
            backoff_multiplier: 2.0,
        });
        let (ctx, _rx) = test_context(CancellationToken::new());

        let attempt_counter = Arc::new(AtomicU32::new(0));
        let counter = attempt_counter.clone();

        let result = executor
            .execute_with_retries(&task, &ctx, |_attempt| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Err("permanent error".to_string())
                }
            })
            .await;

        assert!(result.is_ok());
        let outcome = result.unwrap();
        assert!(outcome.is_failed());
        assert_eq!(outcome.error_message(), Some("permanent error"));
        // Should have attempted exactly max_attempts times
        assert_eq!(attempt_counter.load(Ordering::SeqCst), 3);

        // Check final_attempt in the outcome
        match outcome {
            TaskOutcome::Failed { final_attempt, .. } => {
                assert_eq!(final_attempt, 3);
            }
            _ => panic!("Expected Failed outcome"),
        }
    }

    #[tokio::test]
    async fn test_execute_with_retries_cancelled_before_first_attempt() {
        let executor = LocalExecutor::default();
        let task = test_task(RetryConfig::default());
        let token = CancellationToken::new();
        let (ctx, _rx) = test_context(token.clone());

        // Cancel before execution
        token.cancel();

        let attempt_counter = Arc::new(AtomicU32::new(0));
        let counter = attempt_counter.clone();

        let result = executor
            .execute_with_retries(&task, &ctx, |_attempt| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(json!({}))
                }
            })
            .await;

        assert!(result.is_ok());
        let outcome = result.unwrap();
        assert!(outcome.is_cancelled());
        // Should not have attempted at all
        assert_eq!(attempt_counter.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_execute_with_retries_cancelled_during_backoff() {
        let executor = LocalExecutor::default();
        let task = test_task(RetryConfig {
            max_attempts: 3,
            initial_delay: Duration::from_secs(10), // Long delay to ensure we can cancel
            max_delay: Duration::from_secs(30),
            backoff_multiplier: 2.0,
        });
        let token = CancellationToken::new();
        let (ctx, _rx) = test_context(token.clone());

        let attempt_counter = Arc::new(AtomicU32::new(0));
        let counter = attempt_counter.clone();

        // Spawn the retry loop
        let token_clone = token.clone();
        let handle = tokio::spawn(async move {
            executor
                .execute_with_retries(&task, &ctx, |_attempt| {
                    let counter = counter.clone();
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        Err("always fail".to_string())
                    }
                })
                .await
        });

        // Wait a bit for the first attempt to complete and backoff to start
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Cancel during backoff
        token_clone.cancel();

        let result = handle.await.unwrap();
        assert!(result.is_ok());
        let outcome = result.unwrap();
        assert!(outcome.is_cancelled());
        // Should have attempted exactly once before cancellation
        assert_eq!(attempt_counter.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_execute_with_retries_emits_task_retrying_event() {
        let executor = LocalExecutor::default();
        let task = test_task(RetryConfig {
            max_attempts: 3,
            initial_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(10),
            backoff_multiplier: 2.0,
        });
        let (ctx, mut rx) = test_context(CancellationToken::new());

        let result = executor
            .execute_with_retries(&task, &ctx, |attempt| async move {
                if attempt < 3 {
                    Err("transient error".to_string())
                } else {
                    Ok(json!({}))
                }
            })
            .await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_success());

        // Should have received 2 TaskRetrying events (after attempt 1 and 2)
        let event1 = rx.try_recv();
        assert!(event1.is_ok());
        match event1.unwrap() {
            Event::TaskRetrying { attempt, .. } => assert_eq!(attempt, 1),
            _ => panic!("Expected TaskRetrying event"),
        }

        let event2 = rx.try_recv();
        assert!(event2.is_ok());
        match event2.unwrap() {
            Event::TaskRetrying { attempt, .. } => assert_eq!(attempt, 2),
            _ => panic!("Expected TaskRetrying event"),
        }

        // No more events
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_execute_with_retries_no_retry_on_first_success() {
        let executor = LocalExecutor::default();
        let task = test_task(RetryConfig::default());
        let (ctx, mut rx) = test_context(CancellationToken::new());

        let result = executor
            .execute_with_retries(&task, &ctx, |_attempt| async { Ok(json!({})) })
            .await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_success());

        // Should not have emitted any TaskRetrying events
        assert!(rx.try_recv().is_err());
    }

    // ==========================================================================
    // Timeout Handling Tests (E07)
    // ==========================================================================

    #[tokio::test]
    async fn test_execute_with_timeout_success() {
        let executor = LocalExecutor::default();
        let (ctx, _rx) =
            test_context_with_timeout(CancellationToken::new(), Some(Duration::from_secs(10)));

        let result = executor
            .execute_with_timeout(&ctx, async { Ok(json!({"result": "success"})) })
            .await;

        // Should complete successfully
        assert!(result.is_ok());
        let inner = result.unwrap();
        assert!(inner.is_ok());
        assert_eq!(inner.unwrap(), json!({"result": "success"}));
    }

    #[tokio::test]
    async fn test_execute_with_timeout_task_error() {
        let executor = LocalExecutor::default();
        let (ctx, _rx) =
            test_context_with_timeout(CancellationToken::new(), Some(Duration::from_secs(10)));

        let result = executor
            .execute_with_timeout(&ctx, async { Err("task failed".to_string()) })
            .await;

        // Should return the task error (not a timeout)
        assert!(result.is_ok());
        let inner = result.unwrap();
        assert!(inner.is_err());
        assert_eq!(inner.unwrap_err(), "task failed");
    }

    #[tokio::test]
    async fn test_execute_with_timeout_times_out() {
        let executor = LocalExecutor::new(
            ExecutorConfig::default().with_default_timeout(Duration::from_millis(50)),
        );
        let (ctx, _rx) = test_context_with_timeout(
            CancellationToken::new(),
            Some(Duration::from_millis(50)), // Short timeout
        );

        let result = executor
            .execute_with_timeout(&ctx, async {
                // Sleep longer than timeout
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(json!({}))
            })
            .await;

        // Should return timeout
        assert!(result.is_err());
        let outcome = result.unwrap_err();
        assert!(outcome.is_timeout());
        match outcome {
            TaskOutcome::TimedOut { duration_ms } => {
                assert_eq!(duration_ms, 50);
            }
            _ => panic!("Expected TimedOut outcome"),
        }
    }

    #[tokio::test]
    async fn test_execute_with_timeout_uses_executor_default() {
        let executor = LocalExecutor::new(
            ExecutorConfig::default().with_default_timeout(Duration::from_millis(50)),
        );
        // No timeout in context - should use executor default
        let (ctx, _rx) = test_context_with_timeout(CancellationToken::new(), None);

        let result = executor
            .execute_with_timeout(&ctx, async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(json!({}))
            })
            .await;

        // Should timeout using executor's default
        assert!(result.is_err());
        assert!(result.unwrap_err().is_timeout());
    }

    #[tokio::test]
    async fn test_execute_with_timeout_cancelled() {
        let executor = LocalExecutor::default();
        let token = CancellationToken::new();
        let (ctx, _rx) = test_context_with_timeout(token.clone(), Some(Duration::from_secs(10)));

        // Spawn the execution
        let handle = tokio::spawn(async move {
            executor
                .execute_with_timeout(&ctx, async {
                    // Long-running task
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Ok(json!({}))
                })
                .await
        });

        // Wait a bit then cancel
        tokio::time::sleep(Duration::from_millis(10)).await;
        token.cancel();

        let result = handle.await.unwrap();
        assert!(result.is_err());
        assert!(result.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn test_execute_with_timeout_cancellation_wins_over_timeout() {
        let executor = LocalExecutor::default();
        let token = CancellationToken::new();
        // Cancel immediately
        token.cancel();

        let (ctx, _rx) = test_context_with_timeout(token, Some(Duration::from_millis(100)));

        let result = executor
            .execute_with_timeout(&ctx, async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(json!({}))
            })
            .await;

        // Cancellation should win since it's already cancelled
        assert!(result.is_err());
        assert!(result.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn test_execute_with_timeout_fast_task_completes_before_timeout() {
        let executor = LocalExecutor::default();
        let (ctx, _rx) = test_context_with_timeout(
            CancellationToken::new(),
            Some(Duration::from_secs(10)), // Long timeout
        );

        let start = std::time::Instant::now();
        let result = executor
            .execute_with_timeout(&ctx, async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                Ok(json!({"fast": true}))
            })
            .await;
        let elapsed = start.elapsed();

        // Should complete quickly, not wait for timeout
        assert!(elapsed < Duration::from_secs(1));
        assert!(result.is_ok());
        assert_eq!(result.unwrap().unwrap(), json!({"fast": true}));
    }

    // ==========================================================================
    // Cancel Task Tests (E08)
    // ==========================================================================

    #[tokio::test]
    async fn test_cancel_task_returns_true_and_removes_task() {
        let executor = LocalExecutor::default();
        let task_id = Uuid::now_v7();
        let token = CancellationToken::new();

        // Register a long-running task
        executor.register_task(
            task_id,
            RunningTask {
                handle: tokio::spawn(async {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }),
                cancellation_token: token.clone(),
            },
        );

        assert_eq!(executor.running_count(), 1);

        // Cancel the task
        let result = executor.cancel_task(task_id).await;
        assert!(result.is_ok());
        assert!(result.unwrap()); // Should return true

        // Task should be removed from running_tasks
        assert_eq!(executor.running_count(), 0);
    }

    #[tokio::test]
    async fn test_cancel_task_signals_cooperative_cancellation() {
        let executor = LocalExecutor::default();
        let task_id = Uuid::now_v7();
        let token = CancellationToken::new();

        // Token should not be cancelled initially
        assert!(!token.is_cancelled());

        // Register a task
        executor.register_task(
            task_id,
            RunningTask {
                handle: tokio::spawn(async {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }),
                cancellation_token: token.clone(),
            },
        );

        // Cancel the task
        let _ = executor.cancel_task(task_id).await;

        // Token should now be cancelled
        assert!(token.is_cancelled());
    }

    #[tokio::test]
    async fn test_cancel_task_aborts_join_handle() {
        let executor = LocalExecutor::default();
        let task_id = Uuid::now_v7();
        let token = CancellationToken::new();

        // Spawn a task that we can check was aborted
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            // Long-running task that will never complete normally
            tokio::time::sleep(Duration::from_secs(60)).await;
            // This would send if the task completed normally
            let _ = tx.send(());
        });

        executor.register_task(
            task_id,
            RunningTask {
                handle,
                cancellation_token: token.clone(),
            },
        );

        // Cancel the task
        let _ = executor.cancel_task(task_id).await;

        // Give the abort a moment to process
        tokio::time::sleep(Duration::from_millis(10)).await;

        // The oneshot should NOT have received a value (task was aborted)
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_cancel_task_returns_false_if_not_found() {
        let executor = LocalExecutor::default();
        let task_id = Uuid::now_v7();

        // Try to cancel a task that doesn't exist
        let result = executor.cancel_task(task_id).await;
        assert!(result.is_ok());
        assert!(!result.unwrap()); // Should return false
    }

    #[tokio::test]
    async fn test_cancel_task_idempotent() {
        let executor = LocalExecutor::default();
        let task_id = Uuid::now_v7();
        let token = CancellationToken::new();

        // Register a task
        executor.register_task(
            task_id,
            RunningTask {
                handle: tokio::spawn(async {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }),
                cancellation_token: token.clone(),
            },
        );

        // First cancel should succeed
        let result1 = executor.cancel_task(task_id).await;
        assert!(result1.is_ok());
        assert!(result1.unwrap()); // true - task was found and cancelled

        // Second cancel should return false (already removed)
        let result2 = executor.cancel_task(task_id).await;
        assert!(result2.is_ok());
        assert!(!result2.unwrap()); // false - task not found
    }

    // ==========================================================================
    // Comprehensive LocalExecutor Tests (E09)
    // ==========================================================================

    #[tokio::test]
    async fn test_lifecycle_events_contain_correct_data() {
        let executor = LocalExecutor::default();
        let retry_config = RetryConfig {
            max_attempts: 3,
            initial_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(100),
            backoff_multiplier: 2.0,
        };
        let task = test_task(retry_config.clone());
        let (ctx, mut rx) = test_context(CancellationToken::new());

        let execution_id = ctx.execution_id;
        let dag_name = ctx.dag_name.clone();
        let task_id = ctx.task_id;
        let task_name = ctx.task_name.clone();

        // Task fails twice, then succeeds on third attempt
        let _ = executor
            .execute_with_retries(&task, &ctx, |attempt| async move {
                if attempt < 3 {
                    Err("transient error".to_string())
                } else {
                    Ok(json!({"success": true}))
                }
            })
            .await;

        // Verify first TaskRetrying event has correct fields
        let event1 = rx.try_recv().unwrap();
        match event1 {
            Event::TaskRetrying {
                execution_id: eid,
                dag_name: dn,
                task_id: tid,
                task_name: tn,
                attempt,
                max_attempts,
                delay_ms,
                ..
            } => {
                assert_eq!(eid, execution_id);
                assert_eq!(dn, dag_name);
                assert_eq!(tid, task_id);
                assert_eq!(tn, task_name);
                assert_eq!(attempt, 1);
                assert_eq!(max_attempts, 3);
                // First attempt: initial_delay * 2^0 = 10ms
                assert_eq!(delay_ms, 10);
            }
            _ => panic!("Expected TaskRetrying event"),
        }

        // Verify second TaskRetrying event has correct exponential backoff
        let event2 = rx.try_recv().unwrap();
        match event2 {
            Event::TaskRetrying {
                attempt, delay_ms, ..
            } => {
                assert_eq!(attempt, 2);
                // Second attempt: initial_delay * 2^1 = 20ms
                assert_eq!(delay_ms, 20);
            }
            _ => panic!("Expected TaskRetrying event"),
        }
    }

    #[tokio::test]
    async fn test_executor_trait_methods() {
        // Test Executor trait methods via the trait interface
        let executor: Box<dyn Executor> = Box::new(LocalExecutor::with_max_concurrency(8));

        assert_eq!(executor.max_concurrency(), 8);
        assert_eq!(executor.running_count(), 0);
        assert!(executor.has_capacity());
    }

    // ==========================================================================
    // Execute Method Tests (E10)
    // ==========================================================================

    /// Helper to create a task that succeeds immediately
    fn success_task() -> Task {
        Task::new(
            "success_task",
            json!({"test": "payload"}),
            RetryConfig::default(),
            None,
            |_events: EventSender| -> BoxFuture<'static, TaskResult<serde_json::Value>> {
                Box::pin(async { Ok(json!({"result": "success"})) })
            },
        )
        .with_idempotent(true)
    }

    /// Helper to create a task that fails N times then succeeds
    fn flaky_task(fail_count: u32) -> Task {
        use std::sync::atomic::{AtomicU32, Ordering};
        let attempt_counter = Arc::new(AtomicU32::new(0));

        Task::new(
            "flaky_task",
            json!({}),
            RetryConfig {
                max_attempts: fail_count + 1,
                initial_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(10),
                backoff_multiplier: 1.0,
            },
            None,
            move |_events: EventSender| -> BoxFuture<'static, TaskResult<serde_json::Value>> {
                let counter = attempt_counter.clone();
                Box::pin(async move {
                    let current = counter.fetch_add(1, Ordering::SeqCst);
                    if current < fail_count {
                        Err(crate::error::TaskError::retryable("transient error"))
                    } else {
                        Ok(json!({"attempt": current + 1}))
                    }
                })
            },
        )
        .with_idempotent(true)
    }

    /// Helper to create a task that always fails
    fn failing_task() -> Task {
        Task::new(
            "failing_task",
            json!({}),
            RetryConfig {
                max_attempts: 2,
                initial_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(10),
                backoff_multiplier: 1.0,
            },
            None,
            |_events: EventSender| -> BoxFuture<'static, TaskResult<serde_json::Value>> {
                Box::pin(async { Err(crate::error::TaskError::fatal("permanent error")) })
            },
        )
        .with_idempotent(true)
    }

    /// Helper to create a slow task that will timeout
    fn slow_task() -> Task {
        Task::new(
            "slow_task",
            json!({}),
            RetryConfig {
                max_attempts: 1,
                ..Default::default()
            },
            None,
            |_events: EventSender| -> BoxFuture<'static, TaskResult<serde_json::Value>> {
                Box::pin(async {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Ok(json!({}))
                })
            },
        )
        .with_idempotent(true)
    }

    #[tokio::test]
    async fn test_execute_success() {
        let executor = LocalExecutor::default();
        let task = success_task();
        let (ctx, mut rx) = test_context(CancellationToken::new());

        let result = executor.execute(&task, ctx).await;

        assert!(result.is_ok());
        let outcome = result.unwrap();
        assert!(outcome.is_success());
        assert_eq!(outcome.into_result().unwrap(), json!({"result": "success"}));

        // Verify TaskStarted was emitted
        let event1 = rx.try_recv().unwrap();
        assert!(matches!(event1, Event::TaskStarted { .. }));

        // Verify TaskCompleted was emitted
        let event2 = rx.try_recv().unwrap();
        assert!(matches!(event2, Event::TaskCompleted { .. }));
    }

    #[tokio::test]
    async fn test_execute_with_retry_succeeds() {
        let executor = LocalExecutor::default();
        let task = flaky_task(2); // Fail twice, succeed on third
        let (ctx, mut rx) = test_context(CancellationToken::new());

        let result = executor.execute(&task, ctx).await;

        assert!(result.is_ok());
        let outcome = result.unwrap();
        assert!(outcome.is_success());
        assert_eq!(outcome.into_result().unwrap(), json!({"attempt": 3}));

        // Should have events: Started, Failed, Retrying, Started, Failed, Retrying, Started, Completed
        let mut started_count = 0;
        let mut failed_count = 0;
        let mut retrying_count = 0;
        let mut completed_count = 0;

        while let Ok(event) = rx.try_recv() {
            match event {
                Event::TaskStarted { .. } => started_count += 1,
                Event::TaskFailed { .. } => failed_count += 1,
                Event::TaskRetrying { .. } => retrying_count += 1,
                Event::TaskCompleted { .. } => completed_count += 1,
                _ => {}
            }
        }

        assert_eq!(started_count, 3); // Three attempts
        assert_eq!(failed_count, 2); // Two failures
        assert_eq!(retrying_count, 2); // Two retries
        assert_eq!(completed_count, 1); // One success
    }

    #[tokio::test]
    async fn test_execute_exhausts_retries() {
        let executor = LocalExecutor::default();
        let task = failing_task(); // Always fails, max 2 attempts
        let (ctx, mut rx) = test_context(CancellationToken::new());

        let result = executor.execute(&task, ctx).await;

        assert!(result.is_ok());
        let outcome = result.unwrap();
        assert!(!outcome.is_success());
        assert!(matches!(
            outcome,
            TaskOutcome::Failed {
                final_attempt: 2,
                ..
            }
        ));

        // Should have events: Started, Failed (will_retry), Retrying, Started, Failed (no retry)
        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        // Check first failure has will_retry=true
        let first_failed = events
            .iter()
            .find(|e| matches!(e, Event::TaskFailed { attempt: 1, .. }));
        assert!(matches!(
            first_failed,
            Some(Event::TaskFailed {
                will_retry: true,
                ..
            })
        ));

        // Check second failure has will_retry=false
        let second_failed = events
            .iter()
            .find(|e| matches!(e, Event::TaskFailed { attempt: 2, .. }));
        assert!(matches!(
            second_failed,
            Some(Event::TaskFailed {
                will_retry: false,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn test_execute_timeout() {
        let executor = LocalExecutor::new(
            ExecutorConfig::default().with_default_timeout(Duration::from_millis(50)),
        );
        let task = slow_task();
        let (ctx, _rx) =
            test_context_with_timeout(CancellationToken::new(), Some(Duration::from_millis(50)));

        let result = executor.execute(&task, ctx).await;

        assert!(result.is_ok());
        let outcome = result.unwrap();
        assert!(matches!(outcome, TaskOutcome::TimedOut { .. }));
    }

    #[tokio::test]
    async fn test_execute_cancellation_before_start() {
        let executor = LocalExecutor::default();
        let task = success_task();
        let token = CancellationToken::new();
        token.cancel(); // Cancel before execution
        let (ctx, _rx) = test_context(token);

        let result = executor.execute(&task, ctx).await;

        assert!(result.is_ok());
        assert!(matches!(result.unwrap(), TaskOutcome::Cancelled));
    }

    #[tokio::test]
    async fn test_execute_cancellation_during_execution() {
        let executor = LocalExecutor::default();

        // Task that waits long enough to be cancelled
        let task = Task::new(
            "cancelable_task",
            json!({}),
            RetryConfig::default(),
            None,
            |_events: EventSender| -> BoxFuture<'static, TaskResult<serde_json::Value>> {
                Box::pin(async {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Ok(json!({}))
                })
            },
        )
        .with_idempotent(true);

        let token = CancellationToken::new();
        let token_clone = token.clone();
        let (ctx, _rx) = test_context(token);

        // Cancel after a short delay
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            token_clone.cancel();
        });

        let result = executor.execute(&task, ctx).await;

        assert!(result.is_ok());
        assert!(matches!(result.unwrap(), TaskOutcome::Cancelled));
    }

    #[tokio::test]
    async fn test_execute_emits_task_message_events() {
        let executor = LocalExecutor::default();

        // Task that emits a message
        let task = Task::new(
            "messaging_task",
            json!({}),
            RetryConfig::default(),
            None,
            |events: EventSender| -> BoxFuture<'static, TaskResult<serde_json::Value>> {
                Box::pin(async move {
                    // Emit a progress message
                    let _ = events.message("progress", json!({"percent": 50})).await;
                    Ok(json!({"done": true}))
                })
            },
        )
        .with_idempotent(true);

        let (ctx, mut rx) = test_context(CancellationToken::new());

        let result = executor.execute(&task, ctx).await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_success());

        // Collect all events
        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }

        // Should have TaskStarted, TaskMessage (progress), TaskCompleted
        assert!(events
            .iter()
            .any(|e| matches!(e, Event::TaskStarted { .. })));
        assert!(events.iter().any(
            |e| matches!(e, Event::TaskMessage { message_type, .. } if message_type == "progress")
        ));
        assert!(events
            .iter()
            .any(|e| matches!(e, Event::TaskCompleted { .. })));
    }

    #[tokio::test]
    async fn test_retry_with_timeout_integration() {
        // Test that timeout works within the retry loop context
        let executor = LocalExecutor::new(
            ExecutorConfig::default().with_default_timeout(Duration::from_millis(50)),
        );
        let (ctx, _rx) =
            test_context_with_timeout(CancellationToken::new(), Some(Duration::from_millis(50)));

        // Simulate what would happen if execute_with_timeout is used inside retry loop
        // Task that takes too long
        let result = executor
            .execute_with_timeout(&ctx, async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(json!({}))
            })
            .await;

        // Should timeout
        assert!(result.is_err());
        let outcome = result.unwrap_err();
        assert!(outcome.is_timeout());

        // Verify the timeout is retryable (TimedOut variant)
        match outcome {
            TaskOutcome::TimedOut { duration_ms } => {
                assert_eq!(duration_ms, 50);
            }
            _ => panic!("Expected TimedOut outcome"),
        }
    }

    #[tokio::test]
    async fn test_concurrent_task_registration() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let executor = LocalExecutor::with_max_concurrency(100);
        let counter = Arc::new(AtomicUsize::new(0));

        // Spawn multiple concurrent registrations
        let mut handles = Vec::new();
        for _ in 0..50 {
            let exec = executor.clone();
            let cnt = counter.clone();
            handles.push(tokio::spawn(async move {
                let task_id = Uuid::now_v7();
                exec.register_task(
                    task_id,
                    RunningTask {
                        handle: tokio::spawn(async {}),
                        cancellation_token: CancellationToken::new(),
                    },
                );
                cnt.fetch_add(1, Ordering::SeqCst);
                task_id
            }));
        }

        let task_ids: Vec<Uuid> = futures::future::join_all(handles)
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();

        // All registrations should succeed
        assert_eq!(counter.load(Ordering::SeqCst), 50);
        assert_eq!(executor.running_count(), 50);

        // Unregister all
        for task_id in task_ids {
            executor.unregister_task(&task_id);
        }
        assert_eq!(executor.running_count(), 0);
    }

    #[tokio::test]
    async fn test_has_capacity_boundary() {
        let executor = LocalExecutor::with_max_concurrency(2);

        // Start at capacity
        assert!(executor.has_capacity());

        // Add first task
        let task1 = Uuid::now_v7();
        executor.register_task(
            task1,
            RunningTask {
                handle: tokio::spawn(async {}),
                cancellation_token: CancellationToken::new(),
            },
        );
        assert!(executor.has_capacity()); // 1/2, still has capacity

        // Add second task - now at capacity
        let task2 = Uuid::now_v7();
        executor.register_task(
            task2,
            RunningTask {
                handle: tokio::spawn(async {}),
                cancellation_token: CancellationToken::new(),
            },
        );
        assert!(!executor.has_capacity()); // 2/2, no capacity

        // Remove one - capacity restored
        executor.unregister_task(&task1);
        assert!(executor.has_capacity()); // 1/2, has capacity again
    }
}
