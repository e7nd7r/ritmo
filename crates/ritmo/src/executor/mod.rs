//! Executor abstractions for task execution backends.
//!
//! The executor layer provides the `Executor` trait that abstracts different
//! execution backends:
//!
//! - **LocalExecutor**: Spawns tokio tasks in-process (this crate)
//! - **K8sExecutor**: Launches Kubernetes Jobs (see DES-006)
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │                      Scheduler<B, E>                        │
//! │         (DAG orchestration, dependency resolution)          │
//! │                            │                                │
//! │              "What task should run next?"                   │
//! │                            │                                │
//! │                            ▼                                │
//! │              ┌───────────────────────┐                      │
//! │              │   Executor trait      │  ← abstraction       │
//! │              │   (task execution)    │                      │
//! │              └───────────────────────┘                      │
//! │                            │                                │
//! │              "How do I run this task?"                      │
//! │                            │                                │
//! │        ┌───────────────────┼───────────────────┐            │
//! │        ▼                   ▼                   ▼            │
//! │  ┌───────────┐       ┌───────────┐       ┌───────────┐      │
//! │  │   Local   │       │    K8s    │       │  Future   │      │
//! │  │ Executor  │       │ Executor  │       │ Backends  │      │
//! │  │ (tokio)   │       │  (Jobs)   │       │           │      │
//! │  └───────────┘       └───────────┘       └───────────┘      │
//! └─────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Responsibility Separation
//!
//! | Component | Responsibility |
//! |-----------|----------------|
//! | **Scheduler** | DAG orchestration, dependency resolution, state persistence |
//! | **Executor** | Task execution, retries, timeouts, lifecycle events |
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::executor::{Executor, LocalExecutor, ExecutorConfig};
//!
//! let executor = LocalExecutor::new(ExecutorConfig::default());
//! let outcome = executor.execute(&task, ctx).await?;
//! ```

mod local;
mod worker;

pub use local::LocalExecutor;
pub use worker::Worker;

// Types will be added in subsequent tasks:
// - E02: Executor trait with cancel_task()
// - E03: ExecutorError, TaskOutcome types
// - E04: ExecutorConfig, ExecutionContext with CancellationToken
