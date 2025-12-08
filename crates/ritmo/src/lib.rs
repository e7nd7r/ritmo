//! Pergamini Orchestrator - Generic DAG executor
//!
//! This crate provides a generic DAG (Directed Acyclic Graph) executor for
//! running tasks with dependencies, retries, and event-based communication.
//!
//! The orchestrator is completely abstract - it knows nothing about tenants,
//! resources, or provisioning. It only knows about tasks, dependencies, and
//! events with opaque JSON payloads.

pub mod error;
pub mod events;
pub mod registry;
pub mod types;

pub use error::*;
pub use events::*;
pub use registry::*;
pub use types::*;
