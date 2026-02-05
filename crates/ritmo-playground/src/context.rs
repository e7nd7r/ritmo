//! Application context for dependency injection.
//!
//! Builds and holds the orchestrator based on configuration.

use pergamini_orchestrator::{
    ChannelClientFactory, ChannelServerTransport, InMemoryBackend, LocalExecutor,
    LocalExecutorConfig, Orchestrator, OrchestratorBuilder, OrchestratorError, PostgresBackend,
    PostgresConfig,
};
use pergamini_orchestrator::{Dag, DagExecution, DagStatus, TaskState};
use serde_json::Value;
use uuid::Uuid;

use crate::config::{PlaygroundConfig, StorageConfig};

/// Type alias for the local executor with concrete transport types.
type LocalExec = LocalExecutor<ChannelServerTransport, ChannelClientFactory>;

/// Dispatches a sync method call to whichever orchestrator variant is active.
macro_rules! dispatch {
    ($self:expr, $method:ident ( $($arg:expr),* )) => {
        match $self {
            OrchestratorHandle::InMemory(o) => o.$method($($arg),*),
            OrchestratorHandle::Postgres(o) => o.$method($($arg),*),
        }
    };
}

/// Dispatches an async method call, awaiting inside each arm to unify the return type.
macro_rules! dispatch_async {
    ($self:expr, $method:ident ( $($arg:expr),* )) => {
        match $self {
            OrchestratorHandle::InMemory(o) => o.$method($($arg),*).await,
            OrchestratorHandle::Postgres(o) => o.$method($($arg),*).await,
        }
    };
}

/// Backend-agnostic orchestrator handle.
///
/// Wraps the generic `Orchestrator<B, E>` variants so handlers don't need
/// to know which storage backend is in use.
pub enum OrchestratorHandle {
    /// In-memory storage with local executor.
    InMemory(Orchestrator<InMemoryBackend, LocalExec>),
    /// PostgreSQL storage with local executor.
    Postgres(Orchestrator<PostgresBackend, LocalExec>),
}

impl OrchestratorHandle {
    /// Start the orchestrator tick loop.
    pub fn start(&self) {
        dispatch!(self, start());
    }

    /// Shutdown the orchestrator gracefully.
    pub async fn shutdown(&self) {
        dispatch_async!(self, shutdown());
    }

    /// Schedule a DAG for execution.
    pub async fn schedule(
        &self,
        dag_name: &str,
        payload: Value,
    ) -> Result<Uuid, OrchestratorError> {
        dispatch_async!(self, schedule(dag_name, payload))
    }

    /// Get the status of an execution.
    pub async fn status(
        &self,
        execution_id: Uuid,
    ) -> Result<Option<DagExecution>, OrchestratorError> {
        dispatch_async!(self, status(execution_id))
    }

    /// Get task states for an execution.
    pub async fn task_states(
        &self,
        execution_id: Uuid,
    ) -> Result<Vec<TaskState>, OrchestratorError> {
        dispatch_async!(self, task_states(execution_id))
    }

    /// Resume a failed or timed-out execution.
    pub async fn resume(&self, execution_id: Uuid) -> Result<Uuid, OrchestratorError> {
        dispatch_async!(self, resume(execution_id))
    }

    /// List DAG executions, sorted by creation time (newest first).
    pub async fn list_executions(
        &self,
        dag_name: Option<&str>,
        status: Option<DagStatus>,
        limit: usize,
    ) -> Result<Vec<DagExecution>, OrchestratorError> {
        dispatch_async!(self, list_executions(dag_name, status, limit))
    }

    /// Cancel a running execution.
    pub async fn cancel(&self, execution_id: Uuid) -> Result<(), OrchestratorError> {
        dispatch_async!(self, cancel(execution_id))
    }

    /// List all registered DAGs.
    pub fn list_dags(&self) -> Vec<Dag> {
        dispatch!(self, list_dags())
    }
}

/// Application context holding configuration and the orchestrator.
pub struct AppContext {
    /// The configuration used to build this context.
    #[allow(dead_code)]
    pub config: PlaygroundConfig,
    /// The orchestrator handle (backend-agnostic).
    pub orchestrator: OrchestratorHandle,
}

impl AppContext {
    /// Build the context from configuration.
    pub async fn from(config: PlaygroundConfig) -> Result<Self, OrchestratorError> {
        let executor_config =
            LocalExecutorConfig::default().with_max_concurrency(config.max_parallelism);

        let orchestrator = match &config.storage {
            StorageConfig::InMemory => {
                let o = OrchestratorBuilder::new()
                    .with_memory()
                    .with_local_executor(executor_config)
                    .await?
                    .build();
                OrchestratorHandle::InMemory(o)
            }
            StorageConfig::Postgres { url } => {
                let o = OrchestratorBuilder::new()
                    .with_postgres(PostgresConfig::new(url.clone()))
                    .await?
                    .with_local_executor(executor_config)
                    .await?
                    .build();
                OrchestratorHandle::Postgres(o)
            }
        };

        Ok(Self {
            config,
            orchestrator,
        })
    }
}
