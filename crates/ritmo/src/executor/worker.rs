//! Worker abstraction for task execution.
//!
//! The Worker struct encapsulates task execution logic. It's used by both
//! LocalExecutor (in-process) and K8sExecutor (in K8s Jobs).
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │                    Worker<T: ClientTransport>                │
//! │  ┌─────────────────────────────────────────────────────────┐│
//! │  │  transport: T (ClientTransport)                         ││
//! │  │  registry: Arc<DagRegistry>                             ││
//! │  └─────────────────────────────────────────────────────────┘│
//! │                           │                                  │
//! │                     run_once()                               │
//! │                           │                                  │
//! │           ┌───────────────┼───────────────┐                  │
//! │           ▼               ▼               ▼                  │
//! │      Look up task    Execute task    Send result             │
//! │      in registry     with payload    via transport           │
//! └─────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::executor::Worker;
//! use pergamini_orchestrator::transport::WebSocketClientTransport;
//! use pergamini_orchestrator::registry::DagRegistry;
//!
//! let transport = WebSocketClientTransport::connect("ws://executor:8080", worker_id).await?;
//! let registry = Arc::new(DagRegistry::new());
//! let worker = Worker::new(transport, registry);
//!
//! // One-shot execution (K8s Jobs)
//! let result = worker.run_once("task_name", execution_id, payload).await?;
//!
//! // Continuous mode (long-running workers)
//! worker.run().await?;
//! ```

use std::sync::Arc;

use crate::registry::DagRegistry;
use crate::transport::ClientTransport;

/// Worker executes tasks and reports results via transport.
///
/// The Worker is generic over the transport type, allowing it to work
/// with different communication backends (WebSocket, channels, etc.).
///
/// # Type Parameters
///
/// * `T` - The transport type implementing `ClientTransport`
///
/// # Usage Modes
///
/// - **One-shot mode**: Use `run_once()` for K8s Jobs that execute a single task
/// - **Continuous mode**: Use `run()` for long-running workers that process multiple tasks
pub struct Worker<T: ClientTransport> {
    /// Transport for communicating with the Executor.
    transport: T,

    /// Registry containing task definitions for lookup.
    registry: Arc<DagRegistry>,
}

impl<T: ClientTransport> Worker<T> {
    /// Create a new Worker with the given transport and registry.
    ///
    /// # Arguments
    ///
    /// * `transport` - The transport for communicating with the Executor
    /// * `registry` - The registry containing task definitions
    ///
    /// # Example
    ///
    /// ```ignore
    /// let worker = Worker::new(transport, Arc::new(registry));
    /// ```
    pub fn new(transport: T, registry: Arc<DagRegistry>) -> Self {
        Self {
            transport,
            registry,
        }
    }

    /// Get a reference to the transport.
    pub fn transport(&self) -> &T {
        &self.transport
    }

    /// Get a reference to the registry.
    pub fn registry(&self) -> &DagRegistry {
        &self.registry
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::Event;
    use crate::transport::{EventStream, TransportError};
    use async_trait::async_trait;

    /// Mock transport for testing.
    #[derive(Clone)]
    struct MockTransport;

    #[async_trait]
    impl ClientTransport for MockTransport {
        async fn send(&self, _event: Event) -> Result<(), TransportError> {
            Ok(())
        }

        async fn recv(&self) -> Result<EventStream, TransportError> {
            unimplemented!("not needed for this test")
        }
    }

    #[test]
    fn test_worker_new() {
        let transport = MockTransport;
        let registry = Arc::new(DagRegistry::new());
        let worker = Worker::new(transport, registry);

        // Verify we can access transport and registry
        let _t = worker.transport();
        let _r = worker.registry();

        // Verify registry is empty (new registry)
        assert_eq!(worker.registry().dag_count(), 0);
    }
}
