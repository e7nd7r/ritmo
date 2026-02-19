//! Typestate builder for the Orchestrator.
//!
//! Uses a single generic struct with marker types for compile-time state tracking.
//! This ensures at compile time that both a backend and executor are configured
//! before building.
//!
//! # Example
//!
//! ```ignore
//! let orchestrator = OrchestratorBuilder::new()
//!     .with_postgres(PostgresConfig::new("postgres://localhost/db")).await?
//!     .with_local_executor(LocalExecutorConfig::default()).await?
//!     .build();
//! ```

use std::sync::Arc;

use tokio::sync::mpsc;

use crate::events::Event;
use crate::executor::{Executor, ExecutorConfig, LocalExecutor};
use crate::metrics::MetricsRecorder;
use crate::registry::{get_global_registry, DagRegistry};
use crate::scheduler::{Scheduler, SchedulerConfig};
#[cfg(feature = "postgres-backend")]
use crate::storage::PostgresBackend;
use crate::storage::{InMemoryBackend, StorageBackend};
use crate::transport::ChannelServerTransport;

use super::config::LocalExecutorConfig;
#[cfg(feature = "postgres-backend")]
use super::config::PostgresConfig;
use super::error::OrchestratorError;
use super::Orchestrator;

// ============================================================================
// Marker Types (Zero-Sized)
// ============================================================================

/// Marker type indicating no backend has been configured.
#[derive(Debug, Default)]
pub struct NoBackend;

/// Marker type indicating no executor has been configured.
#[derive(Debug, Default)]
pub struct NoExecutor;

/// Marker type indicating no worker state has been configured.
#[derive(Debug, Default)]
pub struct NoWorkerState;

// ============================================================================
// OrchestratorBuilder<B, E>
// ============================================================================

/// Builder for creating an [`Orchestrator`].
///
/// Uses the typestate pattern to ensure at compile time that both a storage
/// backend and executor are configured before building.
///
/// # Type Parameters
///
/// * `B` - Backend state: either [`NoBackend`] or a [`StorageBackend`] implementation
/// * `E` - Executor state: either [`NoExecutor`] or an [`Executor`] implementation
/// * `WS` - Worker state: either [`NoWorkerState`] or a concrete state type for `Dep<T>` extraction
///
/// # Example
///
/// ```ignore
/// let orchestrator = OrchestratorBuilder::new()
///     .with_memory()
///     .with_local_executor(LocalExecutorConfig::default()).await?
///     .build();
/// ```
#[derive(Debug)]
pub struct OrchestratorBuilder<B, E, WS> {
    backend: B,
    executor: E,
    config: SchedulerConfig,
    registry: Arc<DagRegistry>,
    message_tx: Option<mpsc::Sender<Event>>,
    message_rx: Option<mpsc::Receiver<Event>>,
    metrics_prefix: Option<String>,
    worker_state: Option<Arc<WS>>,
}

// ============================================================================
// Initial State: OrchestratorBuilder<NoBackend, NoExecutor>
// ============================================================================

impl OrchestratorBuilder<NoBackend, NoExecutor, NoWorkerState> {
    /// Create a new OrchestratorBuilder.
    ///
    /// Uses the global DAG registry by default. Call [`with_registry`](Self::with_registry)
    /// to use a custom registry.
    pub fn new() -> Self {
        Self {
            backend: NoBackend,
            executor: NoExecutor,
            config: SchedulerConfig::default(),
            registry: get_global_registry(),
            message_tx: None,
            message_rx: None,
            metrics_prefix: None,
            worker_state: None,
        }
    }
}

impl Default for OrchestratorBuilder<NoBackend, NoExecutor, NoWorkerState> {
    fn default() -> Self {
        Self::new()
    }
}

// ============================================================================
// Configuration Methods (Available in Any State)
// ============================================================================

impl<B, E, WS> OrchestratorBuilder<B, E, WS> {
    /// Set a custom scheduler configuration.
    pub fn with_config(mut self, config: SchedulerConfig) -> Self {
        self.config = config;
        self
    }

    /// Set a custom DAG registry.
    ///
    /// If not called, the global registry is used.
    pub fn with_registry(mut self, registry: Arc<DagRegistry>) -> Self {
        self.registry = registry;
        self
    }

    /// Create a message channel for receiving orchestrator events.
    ///
    /// After building, call [`Orchestrator::take_event_rx()`](super::Orchestrator::take_event_rx)
    /// to retrieve the receiver for forwarding events to external systems (e.g., NATS).
    ///
    /// The channel is bounded with the given buffer size.
    pub fn with_message_channel(mut self, buffer: usize) -> Self {
        let (tx, rx) = mpsc::channel(buffer);
        self.message_tx = Some(tx);
        self.message_rx = Some(rx);
        self
    }

    /// Set a custom metrics prefix for all metric names.
    ///
    /// Default: `"orchestrator"` → metrics like `orchestrator.tick.duration_seconds`
    /// Custom: `"pergamini"` → metrics like `pergamini.tick.duration_seconds`
    pub fn with_metrics_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.metrics_prefix = Some(prefix.into());
        self
    }
}

// ============================================================================
// Backend Methods (Only When NoBackend)
// ============================================================================

impl<E, WS> OrchestratorBuilder<NoBackend, E, WS> {
    /// Configure with PostgreSQL backend.
    ///
    /// # Errors
    ///
    /// Returns [`OrchestratorError::StorageConnection`] if connection fails.
    #[cfg(feature = "postgres-backend")]
    pub async fn with_postgres(
        self,
        config: PostgresConfig,
    ) -> Result<OrchestratorBuilder<PostgresBackend, E, WS>, OrchestratorError> {
        let backend = PostgresBackend::connect(&config.url)
            .await
            .map_err(|e| OrchestratorError::StorageConnection(e.to_string()))?;

        Ok(OrchestratorBuilder {
            backend,
            executor: self.executor,
            config: self.config,
            registry: self.registry,
            message_tx: self.message_tx,
            message_rx: self.message_rx,
            metrics_prefix: self.metrics_prefix,
            worker_state: self.worker_state,
        })
    }

    /// Configure with in-memory backend.
    ///
    /// Data is stored in memory and lost when the orchestrator is dropped.
    /// Primarily intended for testing.
    pub fn with_memory(self) -> OrchestratorBuilder<InMemoryBackend, E, WS> {
        OrchestratorBuilder {
            backend: InMemoryBackend::new(),
            executor: self.executor,
            config: self.config,
            registry: self.registry,
            message_tx: self.message_tx,
            message_rx: self.message_rx,
            metrics_prefix: self.metrics_prefix,
            worker_state: self.worker_state,
        }
    }
}

// ============================================================================
// Executor Methods (Only When Backend Set, NoExecutor)
// ============================================================================

impl<B: StorageBackend, WS: Send + Sync + 'static> OrchestratorBuilder<B, NoExecutor, WS> {
    /// Configure with local executor.
    ///
    /// The local executor runs tasks as tokio tasks in the same process.
    /// If worker state was configured via [`with_worker_state`](OrchestratorBuilder::with_worker_state),
    /// it is passed to the executor for `Dep<T>` extraction.
    ///
    /// # Errors
    ///
    /// Returns [`OrchestratorError::ExecutorCreation`] if executor creation fails.
    pub async fn with_local_executor(
        self,
        config: LocalExecutorConfig,
    ) -> Result<
        OrchestratorBuilder<
            B,
            LocalExecutor<
                crate::transport::ChannelServerTransport,
                crate::transport::ChannelClientFactory,
                WS,
            >,
            WS,
        >,
        OrchestratorError,
    > {
        let (transport, connector) = ChannelServerTransport::new();
        let executor_config = ExecutorConfig::new(config.max_concurrency, config.default_timeout);

        let executor = LocalExecutor::new(
            executor_config,
            transport,
            connector,
            self.registry.clone(),
            self.worker_state.clone(),
        )
        .await
        .map_err(|e| OrchestratorError::ExecutorCreation(e.to_string()))?;

        Ok(OrchestratorBuilder {
            backend: self.backend,
            executor,
            config: self.config,
            registry: self.registry,
            message_tx: self.message_tx,
            message_rx: self.message_rx,
            metrics_prefix: self.metrics_prefix,
            worker_state: self.worker_state,
        })
    }
}

// ============================================================================
// Worker State Method (Only When NoWorkerState)
// ============================================================================

impl<B, E> OrchestratorBuilder<B, E, NoWorkerState> {
    /// Configure infrastructure state for `Dep<T>` extraction.
    ///
    /// The state is passed to Workers spawned by the executor, making it
    /// available to tasks via `Dep<T>` parameters.
    ///
    /// Must be called before [`with_local_executor`](OrchestratorBuilder::with_local_executor).
    pub fn with_worker_state<WS: Send + Sync + 'static>(
        self,
        state: WS,
    ) -> OrchestratorBuilder<B, E, WS> {
        OrchestratorBuilder {
            backend: self.backend,
            executor: self.executor,
            config: self.config,
            registry: self.registry,
            message_tx: self.message_tx,
            message_rx: self.message_rx,
            metrics_prefix: self.metrics_prefix,
            worker_state: Some(Arc::new(state)),
        }
    }
}

// ============================================================================
// Build Method (Only When Both Backend and Executor Set)
// ============================================================================

impl<B, E, WS> OrchestratorBuilder<B, E, WS>
where
    B: StorageBackend + Send + Sync,
    E: Executor + Send + Sync,
{
    /// Build the Orchestrator.
    ///
    /// This consumes the builder and returns a configured [`Orchestrator`].
    pub fn build(self) -> Orchestrator<B, E> {
        let metrics = match self.metrics_prefix {
            Some(prefix) => MetricsRecorder::new(prefix),
            None => MetricsRecorder::default(),
        };
        let mut scheduler =
            Scheduler::new(self.backend, self.executor, self.config).with_metrics(metrics);
        if let Some(tx) = self.message_tx {
            scheduler = scheduler.with_message_sender(tx);
        }
        Orchestrator::new(scheduler, self.message_rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_builder_with_memory_compiles() {
        // This test verifies the typestate pattern compiles correctly
        let _builder = OrchestratorBuilder::new().with_memory();
    }

    #[tokio::test]
    async fn test_builder_full_chain() {
        let orchestrator = OrchestratorBuilder::new()
            .with_memory()
            .with_local_executor(LocalExecutorConfig::default())
            .await
            .expect("failed to create executor")
            .build();

        // Should be able to list DAGs (empty since none registered)
        let dags = orchestrator.list_dags();
        assert!(dags.is_empty());
    }

    #[tokio::test]
    async fn test_builder_with_custom_config() {
        let config = SchedulerConfig::default().with_max_parallelism(8);

        let _orchestrator = OrchestratorBuilder::new()
            .with_config(config)
            .with_memory()
            .with_local_executor(LocalExecutorConfig::default())
            .await
            .expect("failed to create executor")
            .build();
    }

    // This should NOT compile (uncomment to verify):
    // #[test]
    // fn test_cannot_build_without_backend() {
    //     let builder = OrchestratorBuilder::new();
    //     builder.build(); // ERROR: no method `build` on OrchestratorBuilder<NoBackend, NoExecutor>
    // }

    // This should NOT compile (uncomment to verify):
    // #[test]
    // fn test_cannot_build_without_executor() {
    //     let builder = OrchestratorBuilder::new().with_memory();
    //     builder.build(); // ERROR: no method `build` on OrchestratorBuilder<InMemoryBackend, NoExecutor>
    // }
}
