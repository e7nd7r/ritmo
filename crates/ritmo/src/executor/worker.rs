//! Worker abstraction for task execution.
//!
//! The Worker struct encapsulates task execution logic. It's used by both
//! LocalExecutor (in-process) and K8sExecutor (in K8s Jobs).
//!
//! # Implementation Tasks
//!
//! - W01: Define Worker struct with ClientTransport
//! - W02: Implement Worker::run_once() for one-shot execution
//! - W03: Implement Worker::run() for continuous mode
//! - W04: Unit tests for Worker

use std::marker::PhantomData;

use crate::transport::ClientTransport;

/// Worker executes tasks and reports results via transport.
///
/// The Worker is generic over the transport type, allowing it to work
/// with different communication backends (WebSocket, channels, etc.).
pub struct Worker<T: ClientTransport> {
    // Fields will be added in W01:
    // - transport: T
    // - registry: Arc<DagRegistry>
    _marker: PhantomData<T>,
}

impl<T: ClientTransport> Worker<T> {
    /// Create a new Worker with the given transport.
    ///
    /// Full implementation in W01.
    pub fn new(_transport: T) -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}
