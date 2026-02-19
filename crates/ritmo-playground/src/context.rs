//! Backend-agnostic orchestrator handle.

use pergamini_orchestrator::{
    ChannelClientFactory, ChannelServerTransport, Event, InMemoryBackend, LocalExecutor,
    Orchestrator, OrchestratorError, PostgresBackend,
};
use pergamini_orchestrator::{Dag, DagExecution, DagStatus, TaskState};
use serde_json::Value;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::dags::state::PlaygroundWorkerState;

/// Type alias for the local executor with concrete transport types.
type LocalExec = LocalExecutor<ChannelServerTransport, ChannelClientFactory, PlaygroundWorkerState>;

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
#[derive(Clone)]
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

    /// Run the orchestrator until the given shutdown signal completes.
    pub async fn with_graceful_shutdown<F>(&self, signal: F)
    where
        F: std::future::Future<Output = ()> + Send,
    {
        match self {
            OrchestratorHandle::InMemory(o) => o.with_graceful_shutdown(signal).await,
            OrchestratorHandle::Postgres(o) => o.with_graceful_shutdown(signal).await,
        }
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

    /// Take the event receiver, if one was configured.
    ///
    /// This can only be called once - subsequent calls return `None`.
    pub fn take_event_rx(&self) -> Option<mpsc::Receiver<Event>> {
        dispatch!(self, take_event_rx())
    }
}
