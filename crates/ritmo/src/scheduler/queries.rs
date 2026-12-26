//! Query methods for the Scheduler.
//!
//! This module contains methods for querying DAG executions and task states,
//! as well as active execution protection methods.

use super::{DagExecution, DagResult, DagStatus, ExecutionId, SchedulerError, TaskState};
use crate::executor::Executor;
use crate::orchestration::{DAG_EXECUTIONS_COLLECTION, TASK_STATES_COLLECTION};
use crate::state::ActiveExecution;
use crate::storage::{Filter, StorageBackend};

use super::Scheduler;

impl<B, E> Scheduler<B, E>
where
    B: StorageBackend,
    E: Executor,
{
    // ========================================================================
    // Query Methods
    // ========================================================================

    /// Get current state of a DAG execution.
    ///
    /// Returns `None` if the execution ID is not found.
    ///
    /// # Example
    ///
    /// ```ignore
    /// if let Some(exec) = scheduler.get_execution(&execution_id).await? {
    ///     println!("Status: {}, Progress: {}/{}",
    ///         exec.status, exec.tasks_completed, exec.task_count);
    /// }
    /// ```
    pub async fn get_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> DagResult<Option<DagExecution>> {
        let key = execution_id.to_string();
        let execution: Option<DagExecution> = self
            .backend
            .get(DAG_EXECUTIONS_COLLECTION, &key)
            .await
            .map_err(SchedulerError::Storage)?;
        Ok(execution)
    }

    /// Get all task states for an execution.
    ///
    /// Returns task states sorted by task name for consistent ordering.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let tasks = scheduler.get_task_states(&execution_id).await?;
    /// for task in &tasks {
    ///     println!("  {} - {}", task.task_name, task.status);
    /// }
    /// ```
    pub async fn get_task_states(&self, execution_id: &ExecutionId) -> DagResult<Vec<TaskState>> {
        let filter = Filter::eq("dag_execution_id", execution_id.to_string());
        let mut states: Vec<TaskState> = self
            .backend
            .query(TASK_STATES_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;
        states.sort_by(|a, b| a.task_name.cmp(&b.task_name));
        Ok(states)
    }

    // ========================================================================
    // History / Listing
    // ========================================================================

    /// List all DAG executions, sorted by creation time (newest first).
    ///
    /// Optionally filter by DAG name and/or status. Results are limited
    /// to `limit` entries.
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
    ) -> DagResult<Vec<DagExecution>> {
        let mut filters = Vec::new();

        if let Some(name) = dag_name {
            filters.push(Filter::eq("dag_name", name));
        }

        if let Some(status) = status {
            filters.push(Filter::eq("status", status.as_str()));
        }

        let filter = if filters.is_empty() {
            Filter::all()
        } else if filters.len() == 1 {
            filters.remove(0)
        } else {
            Filter::and(filters)
        };

        let mut executions: Vec<DagExecution> = self
            .backend
            .query(DAG_EXECUTIONS_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        // Sort by created_at descending (newest first)
        executions.sort_by_key(|execution| std::cmp::Reverse(execution.created_at));

        // Apply limit
        executions.truncate(limit);

        Ok(executions)
    }

    // ========================================================================
    // Active Execution Protection
    // ========================================================================

    /// List all active DAG executions.
    ///
    /// Returns executions with status `Running` or `RollingBack` (i.e., not in
    /// a terminal state and actively making progress).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let active = scheduler.list_active().await?;
    /// for exec in &active {
    ///     println!("{} v{} - {}% complete",
    ///         exec.dag_name, exec.dag_version, exec.progress_percent);
    /// }
    /// ```
    pub async fn list_active(&self) -> DagResult<Vec<ActiveExecution>> {
        // Find executions with active statuses (Running or RollingBack)
        let filter = Filter::or(vec![
            Filter::eq("status", "running"),
            Filter::eq("status", "rolling_back"),
        ]);

        let executions: Vec<DagExecution> = self
            .backend
            .query(DAG_EXECUTIONS_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        Ok(executions.into_iter().map(ActiveExecution::from).collect())
    }

    /// List all non-terminal DAG executions.
    ///
    /// Returns executions with status `Pending`, `Running`, `RollingBack`, or
    /// `Cancelling` — any execution that has not reached a final state.
    ///
    /// This is used by the Orchestrator tick loop to discover all executions
    /// that need processing.
    pub async fn list_non_terminal(&self) -> DagResult<Vec<DagExecution>> {
        let filter = Filter::or(vec![
            Filter::eq("status", "pending"),
            Filter::eq("status", "running"),
            Filter::eq("status", "rolling_back"),
            Filter::eq("status", "cancelling"),
        ]);

        let executions: Vec<DagExecution> = self
            .backend
            .query(DAG_EXECUTIONS_COLLECTION, &filter)
            .await
            .map_err(SchedulerError::Storage)?;

        Ok(executions)
    }

    /// Check if a major version of a DAG can be safely removed.
    ///
    /// A version can be removed if there are no active executions using
    /// that major version. This prevents removing code that's still in use.
    ///
    /// # Arguments
    ///
    /// * `dag_name` - Name of the DAG to check
    /// * `major_version` - Major version number to check (e.g., 1 for "1.x")
    ///
    /// # Returns
    ///
    /// * `Ok(true)` - Safe to remove, no active executions
    /// * `Ok(false)` - Cannot remove, active executions exist
    ///
    /// # Example
    ///
    /// ```ignore
    /// if scheduler.can_remove_version("provision", 1).await? {
    ///     println!("Safe to remove provision v1.x");
    /// } else {
    ///     println!("Cannot remove - active executions exist");
    /// }
    /// ```
    pub async fn can_remove_version(&self, dag_name: &str, major_version: u64) -> DagResult<bool> {
        let active = self.list_active().await?;

        // Check if any active execution matches the dag_name and major version
        let has_active = active
            .iter()
            .any(|exec| exec.dag_name == dag_name && exec.major_version() == Some(major_version));

        Ok(!has_active)
    }

    /// Force an execution to the Failed state.
    ///
    /// This is used to unstick executions that are stuck in an active state
    /// (e.g., after a crash where the execution wasn't properly cleaned up).
    ///
    /// # Arguments
    ///
    /// * `execution_id` - The ID of the execution to force-fail
    ///
    /// # Returns
    ///
    /// The updated `DagExecution` with status set to `Failed`.
    ///
    /// # Errors
    ///
    /// * `ExecutionNotFound` - If the execution ID doesn't exist
    /// * `Storage` - If there's a storage backend error
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Force-fail a stuck execution
    /// let exec = scheduler.force_fail(&execution_id).await?;
    /// assert_eq!(exec.status, DagStatus::Failed);
    /// ```
    pub async fn force_fail(&self, execution_id: &ExecutionId) -> DagResult<DagExecution> {
        let mut execution = self
            .get_execution(execution_id)
            .await?
            .ok_or(SchedulerError::ExecutionNotFound(*execution_id))?;

        // Update status to Failed
        execution.status = DagStatus::Failed;
        execution.completed_at = Some(chrono::Utc::now());

        // Persist the update
        self.backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .map_err(SchedulerError::Storage)?;

        Ok(execution)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::SchedulerConfig;
    use crate::storage::InMemoryBackend;
    use crate::test_utils::{create_simple_dag, create_test_executor};
    use uuid::Uuid;

    // ========================================================================
    // Query Method Tests
    // ========================================================================

    #[tokio::test]
    async fn test_get_execution_not_found() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let fake_id = Uuid::now_v7();
        let result = scheduler.get_execution(&fake_id).await.unwrap();

        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_get_task_states_empty_for_unknown_execution() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let fake_id = Uuid::now_v7();
        let tasks = scheduler.get_task_states(&fake_id).await.unwrap();

        assert!(tasks.is_empty());
    }

    // ========================================================================
    // Active Execution Protection Tests
    // ========================================================================

    #[tokio::test]
    async fn test_list_active_empty() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let active = scheduler.list_active().await.unwrap();
        assert!(active.is_empty());
    }

    #[tokio::test]
    async fn test_list_active_finds_running() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Set status to Running
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let active = scheduler.list_active().await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].id, execution_id);
        assert_eq!(active[0].status, DagStatus::Running);
    }

    #[tokio::test]
    async fn test_list_active_finds_rolling_back() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Set status to RollingBack
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::RollingBack;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        let active = scheduler.list_active().await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].status, DagStatus::RollingBack);
    }

    #[tokio::test]
    async fn test_list_active_ignores_terminal_states() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Create executions with various statuses
        let id1 = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();
        let id2 = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();
        let id3 = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Set id1 to Completed, id2 to Failed, id3 to RolledBack
        for (id, status) in [
            (id1, DagStatus::Completed),
            (id2, DagStatus::Failed),
            (id3, DagStatus::RolledBack),
        ] {
            let mut execution = scheduler.get_execution(&id).await.unwrap().unwrap();
            execution.status = status;
            scheduler
                .backend
                .set(
                    DAG_EXECUTIONS_COLLECTION,
                    &execution.id.to_string(),
                    &execution,
                )
                .await
                .unwrap();
        }

        let active = scheduler.list_active().await.unwrap();
        assert!(active.is_empty());
    }

    #[tokio::test]
    async fn test_list_active_ignores_pending() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        // Pending executions should not be listed as active
        let _execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        let active = scheduler.list_active().await.unwrap();
        assert!(active.is_empty());
    }

    #[tokio::test]
    async fn test_can_remove_version_no_active_executions() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        // No active executions, should be safe to remove
        let can_remove = scheduler.can_remove_version("provision", 1).await.unwrap();
        assert!(can_remove);
    }

    #[tokio::test]
    async fn test_can_remove_version_with_active_execution() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag(); // version is "1.0"

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Set status to Running
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Cannot remove version 1 for "simple" dag (active execution exists)
        let can_remove = scheduler.can_remove_version("simple", 1).await.unwrap();
        assert!(!can_remove);
    }

    #[tokio::test]
    async fn test_can_remove_version_different_dag() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag(); // dag_name is "simple"

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Set status to Running
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Can remove "provision" dag - no active executions for that dag
        let can_remove = scheduler.can_remove_version("provision", 1).await.unwrap();
        assert!(can_remove);
    }

    #[tokio::test]
    async fn test_can_remove_version_different_major_version() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag(); // version is "1.0"

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Set status to Running
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Can remove version 2 for "simple" - no active executions for that version
        let can_remove = scheduler.can_remove_version("simple", 2).await.unwrap();
        assert!(can_remove);
    }

    #[tokio::test]
    async fn test_force_fail_success() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Set to Running first
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Force fail
        let result = scheduler.force_fail(&execution_id).await.unwrap();
        assert_eq!(result.status, DagStatus::Failed);
        assert!(result.completed_at.is_some());

        // Verify persisted
        let persisted = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.status, DagStatus::Failed);
    }

    #[tokio::test]
    async fn test_force_fail_not_found() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());

        let fake_id = Uuid::now_v7();
        let result = scheduler.force_fail(&fake_id).await;

        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            SchedulerError::ExecutionNotFound(_)
        ));
    }

    #[tokio::test]
    async fn test_force_fail_removes_from_active() {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let scheduler = Scheduler::new(backend, executor, SchedulerConfig::default());
        let dag = create_simple_dag();

        let execution_id = scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap();

        // Set to Running
        let mut execution = scheduler
            .get_execution(&execution_id)
            .await
            .unwrap()
            .unwrap();
        execution.status = DagStatus::Running;
        scheduler
            .backend
            .set(
                DAG_EXECUTIONS_COLLECTION,
                &execution.id.to_string(),
                &execution,
            )
            .await
            .unwrap();

        // Verify it's active
        let active = scheduler.list_active().await.unwrap();
        assert_eq!(active.len(), 1);

        // Force fail
        scheduler.force_fail(&execution_id).await.unwrap();

        // Verify it's no longer active
        let active = scheduler.list_active().await.unwrap();
        assert!(active.is_empty());
    }
}
