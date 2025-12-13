//! Storage backend implementations.
//!
//! This module contains concrete implementations of the `StorageBackend` trait.
//!
//! # Available Backends
//!
//! - [`InMemoryBackend`] - In-memory storage for testing (always available)
//! - [`PostgresBackend`] - PostgreSQL storage for production (requires `postgres` feature)

mod memory;

#[cfg(feature = "postgres-backend")]
mod postgres;

pub use memory::InMemoryBackend;

#[cfg(feature = "postgres-backend")]
pub use postgres::PostgresBackend;
