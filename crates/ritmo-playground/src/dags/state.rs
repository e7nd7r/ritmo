//! Worker state for playground DAGs.
//!
//! Declares infrastructure dependencies that tasks can access via `Dep<T>`.

use pergamini_orchestrator::FromDeps;

/// A fake database connection for testing `Dep<T>` extraction.
#[derive(Debug, Clone)]
pub struct FakeDatabase {
    pub url: String,
}

/// Worker state for the playground.
///
/// Contains all infrastructure dependencies that tasks can extract via `Dep<T>`.
#[derive(Clone, FromDeps)]
pub struct PlaygroundWorkerState {
    pub db: FakeDatabase,
}
