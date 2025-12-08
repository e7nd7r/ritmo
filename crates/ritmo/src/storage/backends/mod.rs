//! Storage backend implementations.
//!
//! This module contains concrete implementations of the `StorageBackend` trait.
//!
//! # Available Backends
//!
//! - [`InMemoryBackend`] - In-memory storage for testing (always available)
//! - [`PostgresBackend`] - PostgreSQL storage for production (requires `postgres` feature)

mod memory;

#[cfg(feature = "postgres")]
mod postgres;

pub use memory::InMemoryBackend;

#[cfg(feature = "postgres")]
pub use postgres::PostgresBackend;
