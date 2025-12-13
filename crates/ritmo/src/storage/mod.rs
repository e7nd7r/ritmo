//! Storage backend abstraction for the orchestrator.
//!
//! This module provides a generic storage interface that orchestrator components
//! use for persistence. The backend is completely abstract - it knows nothing
//! about DAGs, tasks, or orchestration semantics.
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │                 Orchestrator Components                      │
//! │        (Scheduler, Executor, Recovery)                       │
//! │                          │                                   │
//! │                          ▼                                   │
//! │              ┌───────────────────────┐                       │
//! │              │   StorageBackend      │  ← trait              │
//! │              │   (abstract API)      │                       │
//! │              └───────────────────────┘                       │
//! │                          │                                   │
//! │        ┌─────────────────┼─────────────────┐                 │
//! │        ▼                 ▼                 ▼                 │
//! │  ┌───────────┐    ┌───────────┐    ┌───────────┐            │
//! │  │ Postgres  │    │   Redis   │    │ InMemory  │            │
//! │  │  Backend  │    │  Backend  │    │  Backend  │            │
//! │  └───────────┘    └───────────┘    └───────────┘            │
//! └─────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::storage::{StorageBackend, InMemoryBackend, Filter};
//!
//! // Create a backend
//! let backend = InMemoryBackend::new();
//!
//! // Store data
//! backend.set("tasks", "task-1", &json!({"status": "pending"})).await?;
//!
//! // Query data
//! let pending: Vec<Task> = backend
//!     .query("tasks", &Filter::eq("status", "pending"))
//!     .await?;
//!
//! // Use transactions for atomic operations
//! backend.transaction(|mut tx| async move {
//!     tx.set("tasks", "task-1", &json!({"status": "running"})).await?;
//!     Ok(())
//! }).await?;
//!
//! // Use locks for distributed coordination
//! let lock = backend.lock("task-1", Duration::from_secs(30)).await?;
//! // ... exclusive access ...
//! drop(lock); // Released automatically
//! ```

mod backend;
pub mod backends;
mod error;
mod filter;
mod lock;
mod transaction;

pub use backend::{BoxFuture, StorageBackend};
pub use backends::InMemoryBackend;
#[cfg(feature = "postgres-backend")]
pub use backends::PostgresBackend;
pub use error::StorageError;
pub use filter::{Filter, FilterBuilder};
pub use lock::LockGuard;
pub use transaction::{Transaction, TransactionOps};
