//! Orchestrator runtime - the main entry point for DAG execution.
//!
//! This module provides the [`Orchestrator`] and [`OrchestratorBuilder`] types
//! for creating and managing DAG executions.
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::runtime::{
//!     Orchestrator, OrchestratorBuilder, LocalExecutorConfig, PostgresConfig,
//! };
//!
//! // Build with PostgreSQL
//! let orchestrator = OrchestratorBuilder::new()
//!     .with_postgres(PostgresConfig::new("postgres://localhost/db")).await?
//!     .with_local_executor(LocalExecutorConfig::default()).await?
//!     .build();
//!
//! // Or with in-memory storage (for testing)
//! let orchestrator = OrchestratorBuilder::new()
//!     .with_memory()
//!     .with_local_executor(LocalExecutorConfig::default()).await?
//!     .build();
//!
//! // Start the tick loop
//! orchestrator.start();
//!
//! // Schedule a DAG
//! let execution_id = orchestrator.schedule("my_dag", serde_json::json!({})).await?;
//!
//! // Graceful shutdown
//! orchestrator.shutdown().await;
//! ```

mod builder;
mod config;
mod error;
mod orchestrator;

pub use builder::{NoWorkerState, OrchestratorBuilder};
#[cfg(feature = "postgres-backend")]
pub use config::PostgresConfig;
pub use config::{InMemoryConfig, LocalExecutorConfig};
pub use error::OrchestratorError;
pub use orchestrator::Orchestrator;
