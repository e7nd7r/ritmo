//! LocalExecutor implementation.
//!
//! The LocalExecutor runs tasks as tokio tasks in the current process.
//! This is suitable for CLI tools and small-scale deployments.
//!
//! # Implementation Tasks
//!
//! - E05: Implement LocalExecutor with Worker and ServerTransport
//! - E06: Implement retry loop with backoff and cancellation
//! - E07: Implement timeout handling with tokio::select!
//! - E08: Implement cancel_task() for LocalExecutor
//! - E09: Unit tests for LocalExecutor

/// Executor that runs tasks as tokio tasks in the current process.
///
/// This is the Phase 0 executor - simple, single-process execution.
/// Suitable for CLI tools and small-scale deployments.
#[derive(Clone)]
pub struct LocalExecutor {
    // Fields will be added in E05:
    // - config: ExecutorConfig
    // - running_tasks: Arc<RwLock<HashMap<Uuid, RunningTask>>>
    _private: (),
}

impl LocalExecutor {
    /// Create a new LocalExecutor.
    ///
    /// Full implementation in E05.
    pub fn new() -> Self {
        Self { _private: () }
    }
}

impl Default for LocalExecutor {
    fn default() -> Self {
        Self::new()
    }
}
