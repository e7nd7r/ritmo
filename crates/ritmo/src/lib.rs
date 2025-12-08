//! Pergamini Orchestrator - Generic DAG executor
//!
//! This crate provides a generic DAG (Directed Acyclic Graph) executor for
//! running tasks with dependencies, retries, and event-based communication.
//!
//! The orchestrator is completely abstract - it knows nothing about tenants,
//! resources, or provisioning. It only knows about tasks, dependencies, and
//! events with opaque JSON payloads.
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::dag;
//!
//! #[dag(name = "provision", version = "1.0")]
//! pub struct ProvisionDag {
//!     pub tenant_id: Uuid,
//! }
//! ```

pub mod dag;
pub mod error;
pub mod events;
pub mod registry;
pub mod types;

pub use dag::*;
pub use error::*;
pub use events::*;
pub use registry::*;
pub use types::*;

// Re-export the proc macro
pub use pergamini_orchestrator_macros::dag;
