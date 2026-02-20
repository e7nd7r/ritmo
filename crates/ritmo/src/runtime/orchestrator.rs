//! The Orchestrator - main entry point for DAG execution.
//!
//! The Orchestrator provides a clean, consumer-focused API that hides the
//! internal complexity of the Scheduler, Executor, and StorageBackend.

use std::sync::{Arc, Mutex};

use serde::Serialize;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn, Instrument};
use uuid::Uuid;

use chrono::Utc;

use crate::events::Event;
use crate::executor::Executor;
use crate::orchestration::DAG_EXECUTIONS_COLLECTION;
use crate::registry::get_global_registry;
use crate::scheduler::buffer::OwnedExecution;
use crate::scheduler::{DagExecution, DagStatus, Scheduler, TaskState};
use crate::storage::StorageBackend;
use crate::Dag;

use super::error::OrchestratorError;

// ============================================================================
// OrchestratorInner
// ============================================================================

/// Internal state shared across Orchestrator clones.
struct OrchestratorInner<B, E>
where
    B: StorageBackend + Send + Sync,
    E: Executor + Send + Sync,
{
    /// The scheduler that orchestrates DAG execution.
    scheduler: Scheduler<B, E>,
    /// Token for signaling graceful shutdown.
    cancellation_token: CancellationToken,
    /// Handles to background tasks: tick loop, claimer, heartbeat.
    handles: Mutex<Vec<JoinHandle<()>>>,
    /// Optional event receiver for message channel.
    event_rx: Mutex<Option<mpsc::Receiver<Event>>>,
}

// ============================================================================
// Orchestrator
// ============================================================================

/// The main entry point for DAG execution.
///
/// The Orchestrator manages the lifecycle of DAG executions, providing a clean
/// API for scheduling, monitoring, and controlling executions.
///
/// # Thread Safety
///
/// The Orchestrator is `Clone`, `Send`, and `Sync`. Cloning shares the same
/// internal state, allowing multiple handles to the same orchestrator.
///
/// # Lifecycle
///
/// 1. Build with [`OrchestratorBuilder`](super::OrchestratorBuilder)
/// 2. Call [`start()`](Self::start) to begin the tick loop
/// 3. Schedule DAGs with [`schedule()`](Self::schedule)
/// 4. Monitor with [`status()`](Self::status) and [`task_states()`](Self::task_states)
/// 5. Call [`shutdown()`](Self::shutdown) for graceful termination
///
/// # Example
///
/// ```ignore
/// let orchestrator = OrchestratorBuilder::new()
///     .with_memory()
///     .with_local_executor(LocalExecutorConfig::default()).await?
///     .build();
///
/// orchestrator.start();
///
/// let execution_id = orchestrator.schedule("my_dag", json!({})).await?;
///
/// // ... wait for completion or signals ...
///
/// orchestrator.shutdown().await;
/// ```
pub struct Orchestrator<B, E>
where
    B: StorageBackend + Send + Sync,
    E: Executor + Send + Sync,
{
    inner: Arc<OrchestratorInner<B, E>>,
}

impl<B, E> Clone for Orchestrator<B, E>
where
    B: StorageBackend + Send + Sync,
    E: Executor + Send + Sync,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<B, E> Orchestrator<B, E>
where
    B: StorageBackend + Send + Sync,
    E: Executor + Send + Sync,
{
    /// Create a new Orchestrator with the given scheduler.
    ///
    /// This is called by [`OrchestratorBuilder::build()`](super::OrchestratorBuilder::build).
    pub(super) fn new(scheduler: Scheduler<B, E>, event_rx: Option<mpsc::Receiver<Event>>) -> Self {
        Self {
            inner: Arc::new(OrchestratorInner {
                scheduler,
                cancellation_token: CancellationToken::new(),
                handles: Mutex::new(Vec::new()),
                event_rx: Mutex::new(event_rx),
            }),
        }
    }

    // ========================================================================
    // Lifecycle
    // ========================================================================

    /// Start the orchestrator tick loop.
    ///
    /// Spawns a background task that continuously processes DAG executions.
    /// The task runs until [`shutdown()`](Self::shutdown) is called.
    ///
    /// # Panics
    ///
    /// Panics if called when the orchestrator is already running.
    pub fn start(&self)
    where
        B: 'static,
        E: 'static,
    {
        let inner = Arc::clone(&self.inner);
        let token = inner.cancellation_token.clone();

        // --- Tick loop task ---
        let tick_inner = Arc::clone(&inner);
        let tick_token = token.clone();
        let tick_handle = tokio::spawn(
            async move {
                // Crash recovery: reset interrupted tasks and fix inconsistencies
                match tick_inner.scheduler.verify_and_repair().await {
                    Ok(report) if !report.is_clean() => {
                        warn!(
                            interrupted_tasks = report.interrupted_tasks.len(),
                            progress_mismatches = report.progress_mismatches.len(),
                            status_corrections = report.status_corrections.len(),
                            "Repaired state after unclean shutdown"
                        );
                    }
                    Ok(_) => {
                        info!("State verification: clean");
                    }
                    Err(e) => {
                        error!(error = %e, "State verification failed, continuing anyway");
                    }
                }

                // Get buffer notifier for the select (persists across loop iterations)
                let buffer_notify = {
                    let buffer = tick_inner.scheduler.buffer().read().await;
                    buffer.notifier()
                };

                loop {
                    if tick_token.is_cancelled() {
                        break;
                    }

                    let tick_start = std::time::Instant::now();

                    // 1. Drain executor events — process_events() automatically
                    //    marks affected executions as ready in the buffer.
                    if let Err(e) = tick_inner.scheduler.process_events().await {
                        error!(error = %e, "failed to process executor events");
                    }

                    // 2. Poll ready executions from the buffer (oldest first)
                    let mut work_done = false;
                    loop {
                        // Skip polling when the executor is saturated — ticking
                        // more executions would just hit "at capacity" and waste
                        // DB queries. Ready entries stay in the buffer until a
                        // task completion frees a slot and wakes us via select!.
                        if tick_inner.scheduler.executor().running_count()
                            >= tick_inner.scheduler.executor().max_concurrency()
                        {
                            break;
                        }

                        let exec_id = {
                            let mut buffer = tick_inner.scheduler.buffer().write().await;
                            buffer.poll()
                        };

                        let Some(exec_id) = exec_id else { break };

                        let tick_span = tracing::debug_span!(
                            "scheduler::tick",
                            execution_id = %exec_id,
                        );
                        match async { tick_inner.scheduler.tick(&exec_id).await }
                            .instrument(tick_span)
                            .await
                        {
                            Ok(did_work) => work_done |= did_work,
                            Err(e) => {
                                error!(
                                    execution_id = %exec_id,
                                    error = %e,
                                    "tick failed"
                                );

                                // Non-retryable errors (bad payload, missing DAG)
                                // must fail the execution to avoid infinite retries.
                                if !e.is_retryable() {
                                    if let Ok(Some(mut exec)) =
                                        tick_inner.scheduler.get_execution(&exec_id).await
                                    {
                                        exec.status = DagStatus::Failed;
                                        exec.completed_at = Some(Utc::now());
                                        let _ = tick_inner
                                            .scheduler
                                            .backend()
                                            .set(
                                                DAG_EXECUTIONS_COLLECTION,
                                                &exec_id.to_string(),
                                                &exec,
                                            )
                                            .await;
                                    }
                                    let mut buffer = tick_inner.scheduler.buffer().write().await;
                                    buffer.remove(&exec_id);
                                    let _ = tick_inner
                                        .scheduler
                                        .backend()
                                        .release(DAG_EXECUTIONS_COLLECTION, &exec_id.to_string())
                                        .await;
                                    warn!(
                                        execution_id = %exec_id,
                                        "execution failed due to non-retryable tick error"
                                    );
                                }
                            }
                        }

                        // After tick: check if execution became terminal
                        match tick_inner.scheduler.get_execution(&exec_id).await {
                            Ok(Some(exec)) if exec.status.is_terminal() => {
                                let mut buffer = tick_inner.scheduler.buffer().write().await;
                                buffer.remove(&exec_id);

                                // Release ownership in storage backend
                                if let Err(e) = tick_inner
                                    .scheduler
                                    .backend()
                                    .release(DAG_EXECUTIONS_COLLECTION, &exec_id.to_string())
                                    .await
                                {
                                    warn!(
                                        execution_id = %exec_id,
                                        error = %e,
                                        "failed to release execution ownership"
                                    );
                                }
                            }
                            Ok(Some(exec)) => {
                                // Update buffer status for accurate metrics
                                let mut buffer = tick_inner.scheduler.buffer().write().await;
                                buffer.update_status(&exec_id, exec.status);
                            }
                            Ok(None) => {
                                // Execution disappeared — remove from buffer
                                let mut buffer = tick_inner.scheduler.buffer().write().await;
                                buffer.remove(&exec_id);
                            }
                            Err(e) => {
                                warn!(
                                    execution_id = %exec_id,
                                    error = %e,
                                    "failed to check execution status after tick"
                                );
                            }
                        }
                    }

                    // 3. Record tick performance metrics (backlog gauges are
                    //    updated by the claimer loop from DB counts).
                    tick_inner
                        .scheduler
                        .metrics()
                        .record_tick(tick_start.elapsed());

                    // Record executor state
                    tick_inner.scheduler.metrics().record_executor_state(
                        tick_inner.scheduler.executor().running_count(),
                        tick_inner.scheduler.executor().max_concurrency(),
                    );

                    // If work was done, loop immediately — more may be available
                    if work_done {
                        continue;
                    }

                    // 4. Wait for new work: buffer notifications (from claimer,
                    //    schedule, resume) or executor events (task completions).
                    tokio::select! {
                        _ = tick_token.cancelled() => break,
                        _ = buffer_notify.notified() => {},
                        _ = tick_inner.scheduler.executor().events().wait() => {},
                    }
                }

                debug!("tick loop terminated");
            }
            .instrument(tracing::info_span!("orchestrator::tick_loop")),
        );

        // --- Claimer loop task ---
        let claimer_inner = Arc::clone(&inner);
        let claimer_token = token.clone();
        let claimer_handle = tokio::spawn(
            async move {
                claimer_inner
                    .scheduler
                    .run_claimer_loop(claimer_token)
                    .await;
            }
            .instrument(tracing::info_span!("orchestrator::claimer_loop")),
        );

        // --- Heartbeat loop task ---
        let heartbeat_inner = Arc::clone(&inner);
        let heartbeat_token = token;
        let heartbeat_handle = tokio::spawn(
            async move {
                heartbeat_inner
                    .scheduler
                    .run_heartbeat_loop(heartbeat_token)
                    .await;
            }
            .instrument(tracing::info_span!("orchestrator::heartbeat_loop")),
        );

        let mut guard = self.inner.handles.lock().expect("handles mutex poisoned");
        if !guard.is_empty() {
            panic!("Orchestrator is already running");
        }
        guard.push(tick_handle);
        guard.push(claimer_handle);
        guard.push(heartbeat_handle);
    }

    /// Shutdown the orchestrator gracefully.
    ///
    /// Signals the tick loop to stop and waits for it to complete.
    /// After this returns, no more tasks will be started.
    ///
    /// This method is idempotent - calling it multiple times is safe.
    pub async fn shutdown(&self) {
        // Signal cancellation
        self.inner.cancellation_token.cancel();

        // Take and await all handles (tick loop, claimer, heartbeat)
        let handles = {
            let mut guard = self.inner.handles.lock().expect("handles mutex poisoned");
            std::mem::take(&mut *guard)
        };

        for handle in handles {
            let _ = handle.await;
        }
    }

    /// Check if the orchestrator is currently running.
    pub fn is_running(&self) -> bool {
        let guard = self.inner.handles.lock().expect("handles mutex poisoned");
        !guard.is_empty()
    }

    /// Run the orchestrator until the given shutdown signal completes.
    ///
    /// This is a convenience method that combines [`start()`](Self::start),
    /// waiting for a shutdown signal, and [`shutdown()`](Self::shutdown).
    ///
    /// # Example
    ///
    /// ```ignore
    /// use tokio_util::sync::CancellationToken;
    ///
    /// let token = CancellationToken::new();
    ///
    /// // Run orchestrator with shared shutdown signal
    /// orchestrator.with_graceful_shutdown(token.cancelled()).await;
    /// ```
    pub async fn with_graceful_shutdown<F>(&self, signal: F)
    where
        B: 'static,
        E: 'static,
        F: std::future::Future<Output = ()> + Send,
    {
        self.start();
        signal.await;
        self.shutdown().await;
    }

    // ========================================================================
    // DAG Operations
    // ========================================================================

    /// Schedule a DAG for execution.
    ///
    /// # Arguments
    ///
    /// * `dag_name` - Name of the DAG to execute (must be registered)
    /// * `payload` - Typed payload passed to the DAG (must implement `Serialize`)
    ///
    /// # Returns
    ///
    /// The execution ID that can be used to track progress.
    ///
    /// # Errors
    ///
    /// * [`OrchestratorError::DagNotFound`] - DAG is not registered
    /// * [`OrchestratorError::PayloadSerializationError`] - Failed to serialize payload
    /// * [`OrchestratorError::DagBuildError`] - Failed to build DAG from payload
    pub async fn schedule(
        &self,
        dag_name: &str,
        payload: impl Serialize,
    ) -> Result<Uuid, OrchestratorError> {
        let payload_value = serde_json::to_value(payload)
            .map_err(|e| OrchestratorError::PayloadSerializationError(e.to_string()))?;

        // Look up DAG definition from global registry
        let registry = get_global_registry();
        let dag_def = registry
            .get_latest(dag_name)
            .ok_or_else(|| OrchestratorError::DagNotFound(dag_name.to_string()))?;

        // Build the DAG from the payload
        let dag = dag_def
            .builder
            .build(&payload_value)
            .map_err(|e| OrchestratorError::DagBuildError(e.to_string()))?;

        // Schedule with the scheduler (persists payload for worker rebuild)
        let execution_id = self.inner.scheduler.schedule(&dag, payload_value).await?;

        // Insert directly into buffer for immediate processing (skip claim cycle).
        // buffer.insert() internally notifies the tick loop.
        {
            let mut buffer = self.inner.scheduler.buffer().write().await;
            if buffer.available_capacity() > 0 {
                buffer.insert(
                    execution_id,
                    OwnedExecution {
                        dag_name: dag_name.to_string(),
                        created_at: Utc::now(),
                        status: DagStatus::Pending,
                    },
                );
            }
        }

        Ok(execution_id)
    }

    /// Resume a failed or timed-out execution.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - ID of the execution to resume
    ///
    /// # Returns
    ///
    /// The same execution ID (for consistency).
    ///
    /// # Errors
    ///
    /// * [`OrchestratorError::ExecutionNotFound`] - Execution doesn't exist
    /// * [`OrchestratorError::NotResumable`] - Execution is not in a resumable state
    pub async fn resume(&self, execution_id: Uuid) -> Result<Uuid, OrchestratorError> {
        // Get execution to validate state
        let execution = self
            .inner
            .scheduler
            .get_execution(&execution_id)
            .await?
            .ok_or(OrchestratorError::ExecutionNotFound(execution_id))?;

        // Validate resumable state
        match execution.status {
            // Failed/TimedOut: user-initiated resume of a terminal execution
            DagStatus::Failed | DagStatus::TimedOut => {}
            // Running: crash recovery — process died while execution was in progress.
            // reset_interrupted_tasks() will handle Running/Scheduled tasks.
            DagStatus::Running => {}
            DagStatus::Completed => {
                return Err(OrchestratorError::NotResumable {
                    execution_id,
                    reason: "Execution already completed successfully".to_string(),
                });
            }
            DagStatus::RollingBack | DagStatus::Cancelling => {
                return Err(OrchestratorError::NotResumable {
                    execution_id,
                    reason: format!("Cannot resume execution in {:?} state", execution.status),
                });
            }
            DagStatus::Cancelled => {
                return Err(OrchestratorError::NotResumable {
                    execution_id,
                    reason: "Cannot resume a cancelled execution".to_string(),
                });
            }
            DagStatus::RolledBack => {
                return Err(OrchestratorError::NotResumable {
                    execution_id,
                    reason: "Cannot resume a rolled-back execution".to_string(),
                });
            }
            DagStatus::Pending => {
                return Err(OrchestratorError::NotResumable {
                    execution_id,
                    reason: "Execution has not started yet".to_string(),
                });
            }
        }

        // Prepare execution state for resume (reset failed tasks, set status to Running)
        self.inner.scheduler.resume(&execution_id).await?;

        // Mark ready or insert into buffer for immediate processing.
        // buffer.insert()/mark_ready() internally notifies the tick loop.
        {
            let mut buffer = self.inner.scheduler.buffer().write().await;
            if buffer.contains(&execution_id) {
                buffer.update_status(&execution_id, DagStatus::Running);
                buffer.mark_ready(execution_id);
            } else if buffer.available_capacity() > 0 {
                buffer.insert(
                    execution_id,
                    OwnedExecution {
                        dag_name: execution.dag_name.clone(),
                        created_at: execution.created_at,
                        status: DagStatus::Running,
                    },
                );
            }
        }

        Ok(execution_id)
    }

    /// Cancel a running execution.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - ID of the execution to cancel
    ///
    /// # Errors
    ///
    /// * [`OrchestratorError::ExecutionNotFound`] - Execution doesn't exist
    pub async fn cancel(&self, execution_id: Uuid) -> Result<(), OrchestratorError> {
        self.inner
            .scheduler
            .cancel(&execution_id)
            .await
            .map_err(OrchestratorError::Scheduler)?;
        Ok(())
    }

    // ========================================================================
    // Query Operations
    // ========================================================================

    /// Get the status of an execution.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - ID of the execution to query
    ///
    /// # Returns
    ///
    /// The execution details, or `None` if not found.
    pub async fn status(
        &self,
        execution_id: Uuid,
    ) -> Result<Option<DagExecution>, OrchestratorError> {
        Ok(self.inner.scheduler.get_execution(&execution_id).await?)
    }

    /// Get the task states for an execution.
    ///
    /// # Arguments
    ///
    /// * `execution_id` - ID of the execution to query
    ///
    /// # Returns
    ///
    /// Vector of task states for all tasks in the execution.
    pub async fn task_states(
        &self,
        execution_id: Uuid,
    ) -> Result<Vec<TaskState>, OrchestratorError> {
        Ok(self.inner.scheduler.get_task_states(&execution_id).await?)
    }

    /// List DAG executions, sorted by creation time (newest first).
    ///
    /// # Arguments
    ///
    /// * `dag_name` - Optional filter by DAG name
    /// * `status` - Optional filter by execution status
    /// * `limit` - Maximum number of results to return
    pub async fn list_executions(
        &self,
        dag_name: Option<&str>,
        status: Option<DagStatus>,
        limit: usize,
    ) -> Result<Vec<DagExecution>, OrchestratorError> {
        Ok(self
            .inner
            .scheduler
            .list_executions(dag_name, status, limit)
            .await?)
    }

    /// List all registered DAGs.
    ///
    /// Builds empty DAGs (no payload) for each registered DAG.
    ///
    /// # Returns
    ///
    /// Vector of DAGs for all registered DAGs.
    pub fn list_dags(&self) -> Vec<Dag> {
        let registry = get_global_registry();
        registry
            .list_dags()
            .into_iter()
            .filter_map(|name| {
                let definition = registry.get_latest(&name)?;
                Some(definition.builder.build_empty())
            })
            .collect()
    }

    /// Get a DAG by name.
    ///
    /// Builds an empty DAG (no payload) for analysis purposes.
    ///
    /// # Returns
    ///
    /// The built DAG, or `None` if not found.
    pub fn get_dag(&self, name: &str) -> Option<Dag> {
        let registry = get_global_registry();
        let definition = registry.get_latest(name)?;
        Some(definition.builder.build_empty())
    }

    /// Take the event receiver, if one was configured.
    ///
    /// This can only be called once - subsequent calls return `None`.
    /// Use this to forward orchestrator events to external systems (e.g., NATS, gRPC streams).
    pub fn take_event_rx(&self) -> Option<mpsc::Receiver<Event>> {
        let mut guard = self.inner.event_rx.lock().expect("event_rx mutex poisoned");
        guard.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{LocalExecutorConfig, OrchestratorBuilder};

    #[tokio::test]
    async fn test_orchestrator_lifecycle() {
        let orchestrator = OrchestratorBuilder::new()
            .with_memory()
            .with_local_executor(LocalExecutorConfig::default())
            .await
            .unwrap()
            .build();

        assert!(!orchestrator.is_running());

        orchestrator.start();
        assert!(orchestrator.is_running());

        orchestrator.shutdown().await;
        assert!(!orchestrator.is_running());
    }

    #[tokio::test]
    async fn test_orchestrator_clone_shares_state() {
        let orchestrator = OrchestratorBuilder::new()
            .with_memory()
            .with_local_executor(LocalExecutorConfig::default())
            .await
            .unwrap()
            .build();

        let clone = orchestrator.clone();

        orchestrator.start();

        // Clone should see running state
        assert!(clone.is_running());

        // Shutdown via clone should work
        clone.shutdown().await;
        assert!(!orchestrator.is_running());
    }

    #[tokio::test]
    async fn test_list_dags_empty() {
        let orchestrator = OrchestratorBuilder::new()
            .with_memory()
            .with_local_executor(LocalExecutorConfig::default())
            .await
            .unwrap()
            .build();

        let dags = orchestrator.list_dags();
        assert!(dags.is_empty());
    }

    #[tokio::test]
    async fn test_schedule_unknown_dag() {
        let orchestrator = OrchestratorBuilder::new()
            .with_memory()
            .with_local_executor(LocalExecutorConfig::default())
            .await
            .unwrap()
            .build();

        let result = orchestrator
            .schedule("unknown_dag", serde_json::json!({}))
            .await;
        assert!(matches!(result, Err(OrchestratorError::DagNotFound(_))));
    }
}
