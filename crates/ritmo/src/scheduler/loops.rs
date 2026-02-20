//! Claimer and heartbeat loops for event-driven scheduling.
//!
//! These loops run as background tasks alongside the tick loop:
//!
//! - **Claimer**: periodically claims unowned/expired-lease executions from the
//!   database and inserts them into the `ExecutionBuffer`.
//! - **Heartbeat**: periodically renews leases for all owned executions so
//!   other processes don't reclaim them.
//!
//! Both loops are spawned in `Orchestrator::start()` and exit when the
//! `CancellationToken` is cancelled.

use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use super::buffer::OwnedExecution;
use super::error::DagResult;
use super::SchedulerError;
use crate::executor::Executor;
use crate::orchestration::DAG_EXECUTIONS_COLLECTION;
use crate::state::DagExecution;
use crate::storage::{Filter, StorageBackend};

impl<B: StorageBackend, E: Executor> super::Scheduler<B, E> {
    // ========================================================================
    // Single-iteration methods (testable)
    // ========================================================================

    /// Run one iteration of the claimer: claim unowned executions into the buffer.
    ///
    /// Returns the number of executions claimed.
    pub async fn claimer_tick(&self) -> DagResult<usize> {
        let capacity = {
            let buffer = self.buffer.read().await;
            buffer.available_capacity()
        };

        if capacity == 0 {
            return Ok(0);
        }

        let filter = non_terminal_filter();

        let claimed: Vec<DagExecution> = self
            .backend
            .claim(
                DAG_EXECUTIONS_COLLECTION,
                &filter,
                &self.owner_id,
                capacity,
                self.config.buffer.lease_ttl,
            )
            .await
            .map_err(SchedulerError::Storage)?;

        let count = claimed.len();
        if count > 0 {
            let mut buffer = self.buffer.write().await;
            for exec in claimed {
                buffer.insert(
                    exec.id,
                    OwnedExecution {
                        dag_name: exec.dag_name,
                        created_at: exec.created_at,
                        status: exec.status,
                    },
                );
            }
        }

        Ok(count)
    }

    /// Run one iteration of the heartbeat: renew leases for all owned executions.
    ///
    /// Returns the number of leases renewed.
    pub async fn heartbeat_tick(&self) -> DagResult<usize> {
        let renewed = self
            .backend
            .renew(
                DAG_EXECUTIONS_COLLECTION,
                &self.owner_id,
                self.config.buffer.lease_ttl,
            )
            .await
            .map_err(SchedulerError::Storage)?;

        Ok(renewed)
    }

    /// Count pending and running executions in the database.
    ///
    /// Two cheap `COUNT(*)` queries — used by the claimer loop to record
    /// global backlog metrics without fetching rows.
    async fn count_backlog(&self) -> DagResult<(usize, usize)> {
        let pending = self
            .backend
            .count(DAG_EXECUTIONS_COLLECTION, &Filter::eq("status", "pending"))
            .await
            .map_err(SchedulerError::Storage)? as usize;

        let running = self
            .backend
            .count(
                DAG_EXECUTIONS_COLLECTION,
                &Filter::or(vec![
                    Filter::eq("status", "running"),
                    Filter::eq("status", "rolling_back"),
                    Filter::eq("status", "cancelling"),
                ]),
            )
            .await
            .map_err(SchedulerError::Storage)? as usize;

        Ok((pending, running))
    }

    // ========================================================================
    // Full loops (spawned as background tasks)
    // ========================================================================

    /// Run the claimer loop until cancellation.
    ///
    /// Claims unowned/expired-lease executions from the database into the
    /// buffer on each `claim_interval`. Exits when the token is cancelled.
    pub async fn run_claimer_loop(&self, token: CancellationToken) {
        let interval = self.config.buffer.claim_interval;
        debug!(
            interval_secs = interval.as_secs(),
            owner_id = %self.owner_id,
            "claimer loop started"
        );

        loop {
            tokio::select! {
                _ = token.cancelled() => break,
                _ = tokio::time::sleep(interval) => {},
            }

            match self.claimer_tick().await {
                Ok(count) if count > 0 => {
                    debug!(claimed = count, "claimed executions into buffer");
                }
                Ok(_) => {}
                Err(e) => {
                    warn!(error = %e, "claimer tick failed");
                }
            }

            // Record global backlog metrics from DB (cheap COUNT queries)
            match self.count_backlog().await {
                Ok((pending, running)) => {
                    self.metrics.record_backlog(pending, running);
                }
                Err(e) => {
                    warn!(error = %e, "backlog count query failed");
                }
            }
        }

        debug!("claimer loop terminated");
    }

    /// Run the heartbeat loop until cancellation.
    ///
    /// Renews leases for all owned executions on each `heartbeat_interval`.
    /// Exits when the token is cancelled.
    pub async fn run_heartbeat_loop(&self, token: CancellationToken) {
        let interval = self.config.buffer.heartbeat_interval;
        debug!(
            interval_secs = interval.as_secs(),
            owner_id = %self.owner_id,
            "heartbeat loop started"
        );

        loop {
            tokio::select! {
                _ = token.cancelled() => break,
                _ = tokio::time::sleep(interval) => {},
            }

            match self.heartbeat_tick().await {
                Ok(renewed) if renewed > 0 => {
                    debug!(renewed, "renewed execution leases");
                }
                Ok(_) => {}
                Err(e) => {
                    warn!(error = %e, "heartbeat tick failed");
                }
            }
        }

        debug!("heartbeat loop terminated");
    }
}

/// Build the non-terminal status filter (same criteria as `list_non_terminal`).
fn non_terminal_filter() -> Filter {
    Filter::or(vec![
        Filter::eq("status", "pending"),
        Filter::eq("status", "running"),
        Filter::eq("status", "rolling_back"),
        Filter::eq("status", "cancelling"),
    ])
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::scheduler::config::BufferConfig;
    use crate::scheduler::SchedulerConfig;
    use crate::storage::InMemoryBackend;
    use crate::test_utils::{create_simple_dag, create_test_executor};

    use super::*;

    /// Helper: create a scheduler with a given buffer config.
    async fn make_scheduler(
        buffer_config: BufferConfig,
    ) -> super::super::Scheduler<InMemoryBackend, impl Executor> {
        let backend = InMemoryBackend::new();
        let executor = create_test_executor().await;
        let config = SchedulerConfig::default().with_buffer(buffer_config);
        super::super::Scheduler::new(backend, executor, config)
    }

    /// Helper: schedule a simple DAG and return the execution ID.
    async fn schedule_test_dag<B: StorageBackend, E: Executor>(
        scheduler: &super::super::Scheduler<B, E>,
    ) -> uuid::Uuid {
        let dag = create_simple_dag();
        scheduler
            .schedule(&dag, serde_json::json!({}))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_claimer_tick_claims_pending() {
        let scheduler = make_scheduler(BufferConfig::default()).await;

        // Schedule a DAG — it goes into storage as Pending
        let exec_id = schedule_test_dag(&scheduler).await;

        // Claimer should find and claim it
        let claimed = scheduler.claimer_tick().await.unwrap();
        assert_eq!(claimed, 1);

        // Buffer should contain the execution
        let buffer = scheduler.buffer().read().await;
        assert!(buffer.contains(&exec_id));
        assert_eq!(buffer.len(), 1);
    }

    #[tokio::test]
    async fn test_claimer_tick_respects_capacity() {
        let config = BufferConfig::default().with_max_size(1);
        let scheduler = make_scheduler(config).await;

        // Schedule 3 DAGs
        schedule_test_dag(&scheduler).await;
        schedule_test_dag(&scheduler).await;
        schedule_test_dag(&scheduler).await;

        // Claimer should only claim 1 (buffer max_size=1)
        let claimed = scheduler.claimer_tick().await.unwrap();
        assert_eq!(claimed, 1);

        let buffer = scheduler.buffer().read().await;
        assert_eq!(buffer.len(), 1);
        assert_eq!(buffer.available_capacity(), 0);
    }

    #[tokio::test]
    async fn test_claimer_tick_empty_db() {
        let scheduler = make_scheduler(BufferConfig::default()).await;

        // No executions in storage — claimer should find nothing
        let claimed = scheduler.claimer_tick().await.unwrap();
        assert_eq!(claimed, 0);

        let buffer = scheduler.buffer().read().await;
        assert!(buffer.is_empty());
    }

    #[tokio::test]
    async fn test_heartbeat_tick_succeeds() {
        let scheduler = make_scheduler(BufferConfig::default()).await;

        // InMemoryBackend.renew() is a no-op that returns 0
        let renewed = scheduler.heartbeat_tick().await.unwrap();
        assert_eq!(renewed, 0);
    }

    #[tokio::test]
    async fn test_claimer_loop_exits_on_cancellation() {
        let scheduler =
            make_scheduler(BufferConfig::default().with_claim_interval(Duration::from_millis(10)))
                .await;

        let token = CancellationToken::new();
        let token_clone = token.clone();

        let handle = tokio::spawn(async move {
            scheduler.run_claimer_loop(token_clone).await;
        });

        // Let it run briefly, then cancel
        tokio::time::sleep(Duration::from_millis(50)).await;
        token.cancel();

        // Should exit cleanly
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("claimer loop should exit within timeout")
            .expect("claimer loop should not panic");
    }

    #[tokio::test]
    async fn test_heartbeat_loop_exits_on_cancellation() {
        let scheduler = make_scheduler(
            BufferConfig::default().with_heartbeat_interval(Duration::from_millis(10)),
        )
        .await;

        let token = CancellationToken::new();
        let token_clone = token.clone();

        let handle = tokio::spawn(async move {
            scheduler.run_heartbeat_loop(token_clone).await;
        });

        // Let it run briefly, then cancel
        tokio::time::sleep(Duration::from_millis(50)).await;
        token.cancel();

        // Should exit cleanly
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("heartbeat loop should exit within timeout")
            .expect("heartbeat loop should not panic");
    }
}
