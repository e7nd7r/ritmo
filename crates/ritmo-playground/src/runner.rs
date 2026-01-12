//! Scheduler runner for managing DAG execution.
//!
#![allow(dead_code)] // Will be used when commands are implemented
//!
//! The Runner provides a high-level interface for executing DAGs in different modes:
//! - One-shot execution (CLI mode)
//! - Continuous execution (Server/Pub-Sub modes)
//!
//! Supports both in-memory and PostgreSQL backends via configuration.

use std::time::Duration;

use pergamini_orchestrator::events::Event;
use pergamini_orchestrator::executor::{ExecutorConfig, LocalExecutor};
use pergamini_orchestrator::registry::get_global_registry;
use pergamini_orchestrator::scheduler::{DagExecution, Scheduler, SchedulerConfig};
use pergamini_orchestrator::storage::{InMemoryBackend, PostgresBackend};
use pergamini_orchestrator::transport::{ChannelClientFactory, ChannelServerTransport};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio::time::interval;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Errors that can occur during runner operations.
#[derive(Debug, Error)]
pub enum RunnerError {
    #[error("DAG '{0}' not found in registry")]
    DagNotFound(String),

    #[error("Failed to build DAG: {0}")]
    DagBuildError(String),

    #[error("Scheduler error: {0}")]
    SchedulerError(#[from] pergamini_orchestrator::scheduler::SchedulerError),

    #[error("Executor error: {0}")]
    ExecutorError(String),

    #[error("Storage error: {0}")]
    StorageError(String),
}

/// Storage backend configuration.
#[derive(Debug, Clone, Default)]
pub enum StorageConfig {
    /// In-memory storage (data lost on restart).
    #[default]
    InMemory,
    /// PostgreSQL storage with connection URL.
    Postgres { url: String },
}

/// Configuration for the runner.
#[derive(Debug, Clone)]
pub struct RunnerConfig {
    /// Storage backend configuration.
    pub storage: StorageConfig,
    /// Tick interval in milliseconds.
    pub tick_interval_ms: u64,
    /// Maximum concurrent DAG executions.
    pub max_concurrent_dags: usize,
    /// Maximum parallelism for task execution.
    pub max_parallelism: usize,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            storage: StorageConfig::default(),
            tick_interval_ms: 100,
            max_concurrent_dags: 50,
            max_parallelism: 4,
        }
    }
}

impl RunnerConfig {
    /// Set the storage backend to PostgreSQL.
    pub fn with_postgres(mut self, url: impl Into<String>) -> Self {
        self.storage = StorageConfig::Postgres { url: url.into() };
        self
    }

    /// Set the storage backend to in-memory.
    pub fn with_memory(mut self) -> Self {
        self.storage = StorageConfig::InMemory;
        self
    }

    /// Set the tick interval in milliseconds.
    pub fn with_tick_interval(mut self, ms: u64) -> Self {
        self.tick_interval_ms = ms;
        self
    }

    /// Set the maximum parallelism for task execution.
    pub fn with_max_parallelism(mut self, max: usize) -> Self {
        self.max_parallelism = max;
        self
    }
}

/// Type alias for the local executor type.
type LocalExec = LocalExecutor<ChannelServerTransport, ChannelClientFactory>;

/// Runner for managing DAG execution with in-memory backend.
pub type InMemoryRunner = RunnerImpl<InMemoryBackend>;

/// Runner for managing DAG execution with PostgreSQL backend.
pub type PostgresRunner = RunnerImpl<PostgresBackend>;

/// Generic runner implementation over storage backend.
pub struct RunnerImpl<B>
where
    B: pergamini_orchestrator::storage::StorageBackend,
{
    scheduler: Scheduler<B, LocalExec>,
    config: RunnerConfig,
    cancellation_token: CancellationToken,
    event_rx: mpsc::Receiver<Event>,
}

impl<B> RunnerImpl<B>
where
    B: pergamini_orchestrator::storage::StorageBackend,
{
    /// Run a single DAG to completion.
    pub async fn run_dag(
        &self,
        dag_name: &str,
        payload: serde_json::Value,
    ) -> Result<DagExecution, RunnerError> {
        let registry = get_global_registry();
        let dag_def = registry
            .get_latest(dag_name)
            .ok_or_else(|| RunnerError::DagNotFound(dag_name.to_string()))?;

        let dag = dag_def
            .builder
            .build(&payload)
            .map_err(|e| RunnerError::DagBuildError(e.to_string()))?;

        let execution = self.scheduler.run(&dag).await?;
        Ok(execution)
    }

    /// Schedule a DAG for execution without waiting for completion.
    pub async fn schedule_dag(
        &self,
        dag_name: &str,
        payload: serde_json::Value,
    ) -> Result<Uuid, RunnerError> {
        let registry = get_global_registry();
        let dag_def = registry
            .get_latest(dag_name)
            .ok_or_else(|| RunnerError::DagNotFound(dag_name.to_string()))?;

        let dag = dag_def
            .builder
            .build(&payload)
            .map_err(|e| RunnerError::DagBuildError(e.to_string()))?;

        let execution_id = self.scheduler.schedule(&dag).await?;
        Ok(execution_id)
    }

    /// Get the status of a DAG execution.
    pub async fn get_status(
        &self,
        execution_id: &Uuid,
    ) -> Result<Option<DagExecution>, RunnerError> {
        Ok(self.scheduler.get_execution(execution_id).await?)
    }

    /// Get task states for a DAG execution.
    pub async fn get_task_states(
        &self,
        execution_id: &Uuid,
    ) -> Result<Vec<pergamini_orchestrator::scheduler::TaskState>, RunnerError> {
        Ok(self.scheduler.get_task_states(execution_id).await?)
    }

    /// Run a single tick of the scheduler for a specific execution.
    pub async fn tick(&self, execution_id: &Uuid) -> Result<bool, RunnerError> {
        Ok(self.scheduler.tick(execution_id).await?)
    }

    /// Run the scheduler continuously until cancelled.
    pub async fn run_continuous(&self) -> Result<(), RunnerError> {
        let mut tick_interval = interval(Duration::from_millis(self.config.tick_interval_ms));

        loop {
            tokio::select! {
                _ = self.cancellation_token.cancelled() => {
                    tracing::info!("Runner shutdown requested");
                    break;
                }
                _ = tick_interval.tick() => {
                    let incomplete = self.scheduler.find_incomplete().await?;
                    for execution in incomplete {
                        let _ = self.scheduler.tick(&execution.id).await;
                    }
                }
            }
        }

        Ok(())
    }

    /// Request shutdown of the continuous runner.
    pub fn shutdown(&self) {
        self.cancellation_token.cancel();
    }

    /// Get a reference to the event receiver.
    pub fn events(&mut self) -> &mut mpsc::Receiver<Event> {
        &mut self.event_rx
    }

    /// Check if a DAG execution is complete.
    pub async fn is_complete(&self, execution_id: &Uuid) -> Result<bool, RunnerError> {
        if let Some(execution) = self.get_status(execution_id).await? {
            Ok(execution.status.is_terminal())
        } else {
            Ok(false)
        }
    }

    /// Get the cancellation token for external shutdown coordination.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation_token.clone()
    }

    /// Get a reference to the scheduler.
    pub fn scheduler(&self) -> &Scheduler<B, LocalExec> {
        &self.scheduler
    }
}

/// Create the local executor (shared by both runner types).
async fn create_executor(
    config: &RunnerConfig,
) -> Result<(LocalExec, mpsc::Receiver<Event>), RunnerError> {
    let (transport, connector) = ChannelServerTransport::new();
    // Use the global registry so Workers can look up DAG definitions
    let registry = get_global_registry();

    let executor_config = ExecutorConfig::default().with_max_concurrency(config.max_parallelism);

    let executor = LocalExecutor::new(executor_config, transport, connector, registry)
        .await
        .map_err(|e| RunnerError::ExecutorError(e.to_string()))?;

    let (_event_tx, event_rx) = mpsc::channel(1000);

    Ok((executor, event_rx))
}

impl InMemoryRunner {
    /// Create a new in-memory runner.
    pub async fn new(config: RunnerConfig) -> Result<Self, RunnerError> {
        let backend = InMemoryBackend::new();
        let (executor, event_rx) = create_executor(&config).await?;

        let scheduler_config =
            SchedulerConfig::default().with_max_parallelism(config.max_parallelism);
        let (event_tx, _) = mpsc::channel(1000);

        let scheduler =
            Scheduler::new(backend, executor, scheduler_config).with_message_sender(event_tx);

        Ok(Self {
            scheduler,
            config,
            cancellation_token: CancellationToken::new(),
            event_rx,
        })
    }
}

impl PostgresRunner {
    /// Create a new PostgreSQL runner.
    ///
    /// Extracts database URL from `config.storage`.
    pub async fn new(config: RunnerConfig) -> Result<Self, RunnerError> {
        let StorageConfig::Postgres { url } = &config.storage else {
            return Err(RunnerError::StorageError(
                "PostgresRunner requires StorageConfig::Postgres".to_string(),
            ));
        };

        let backend = PostgresBackend::connect(url)
            .await
            .map_err(|e| RunnerError::StorageError(e.to_string()))?;

        let (executor, event_rx) = create_executor(&config).await?;

        let scheduler_config =
            SchedulerConfig::default().with_max_parallelism(config.max_parallelism);
        let (event_tx, _) = mpsc::channel(1000);

        let scheduler =
            Scheduler::new(backend, executor, scheduler_config).with_message_sender(event_tx);

        Ok(Self {
            scheduler,
            config,
            cancellation_token: CancellationToken::new(),
            event_rx,
        })
    }
}

/// Dynamic runner that can use either backend at runtime.
///
/// This enum allows selecting the backend at runtime via configuration.
pub enum Runner {
    InMemory(InMemoryRunner),
    Postgres(PostgresRunner),
}

impl Runner {
    /// Build a runner from configuration.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// // In-memory runner (default)
    /// let runner = Runner::from(RunnerConfig::default()).await?;
    ///
    /// // PostgreSQL runner
    /// let config = RunnerConfig::default()
    ///     .with_postgres("postgres://user:pass@localhost:5434/playground");
    /// let runner = Runner::from(config).await?;
    ///
    /// // Custom configuration
    /// let config = RunnerConfig::default()
    ///     .with_tick_interval(50)
    ///     .with_max_parallelism(8);
    /// let runner = Runner::from(config).await?;
    /// ```
    pub async fn from(config: RunnerConfig) -> Result<Self, RunnerError> {
        match &config.storage {
            StorageConfig::InMemory => {
                let runner = InMemoryRunner::new(config).await?;
                Ok(Runner::InMemory(runner))
            }
            StorageConfig::Postgres { .. } => {
                let runner = PostgresRunner::new(config).await?;
                Ok(Runner::Postgres(runner))
            }
        }
    }

    /// Run a single DAG to completion.
    pub async fn run_dag(
        &self,
        dag_name: &str,
        payload: serde_json::Value,
    ) -> Result<DagExecution, RunnerError> {
        match self {
            Runner::InMemory(r) => r.run_dag(dag_name, payload).await,
            Runner::Postgres(r) => r.run_dag(dag_name, payload).await,
        }
    }

    /// Schedule a DAG for execution without waiting for completion.
    pub async fn schedule_dag(
        &self,
        dag_name: &str,
        payload: serde_json::Value,
    ) -> Result<Uuid, RunnerError> {
        match self {
            Runner::InMemory(r) => r.schedule_dag(dag_name, payload).await,
            Runner::Postgres(r) => r.schedule_dag(dag_name, payload).await,
        }
    }

    /// Get the status of a DAG execution.
    pub async fn get_status(
        &self,
        execution_id: &Uuid,
    ) -> Result<Option<DagExecution>, RunnerError> {
        match self {
            Runner::InMemory(r) => r.get_status(execution_id).await,
            Runner::Postgres(r) => r.get_status(execution_id).await,
        }
    }

    /// Get task states for a DAG execution.
    pub async fn get_task_states(
        &self,
        execution_id: &Uuid,
    ) -> Result<Vec<pergamini_orchestrator::scheduler::TaskState>, RunnerError> {
        match self {
            Runner::InMemory(r) => r.get_task_states(execution_id).await,
            Runner::Postgres(r) => r.get_task_states(execution_id).await,
        }
    }

    /// Run a single tick of the scheduler for a specific execution.
    pub async fn tick(&self, execution_id: &Uuid) -> Result<bool, RunnerError> {
        match self {
            Runner::InMemory(r) => r.tick(execution_id).await,
            Runner::Postgres(r) => r.tick(execution_id).await,
        }
    }

    /// Run the scheduler continuously until cancelled.
    pub async fn run_continuous(&self) -> Result<(), RunnerError> {
        match self {
            Runner::InMemory(r) => r.run_continuous().await,
            Runner::Postgres(r) => r.run_continuous().await,
        }
    }

    /// Request shutdown of the continuous runner.
    pub fn shutdown(&self) {
        match self {
            Runner::InMemory(r) => r.shutdown(),
            Runner::Postgres(r) => r.shutdown(),
        }
    }

    /// Check if a DAG execution is complete.
    pub async fn is_complete(&self, execution_id: &Uuid) -> Result<bool, RunnerError> {
        match self {
            Runner::InMemory(r) => r.is_complete(execution_id).await,
            Runner::Postgres(r) => r.is_complete(execution_id).await,
        }
    }

    /// Get the cancellation token for external shutdown coordination.
    pub fn cancellation_token(&self) -> CancellationToken {
        match self {
            Runner::InMemory(r) => r.cancellation_token(),
            Runner::Postgres(r) => r.cancellation_token(),
        }
    }

    /// List available DAGs from the global registry.
    pub fn list_dags() -> Vec<DagInfo> {
        let registry = get_global_registry();
        registry
            .list_dags()
            .into_iter()
            .filter_map(|name| {
                registry.get_latest(&name).map(|def| DagInfo {
                    name,
                    version: def.version.to_string(),
                })
            })
            .collect()
    }
}

/// Information about a registered DAG.
#[derive(Debug, Clone)]
pub struct DagInfo {
    pub name: String,
    pub version: String,
}
