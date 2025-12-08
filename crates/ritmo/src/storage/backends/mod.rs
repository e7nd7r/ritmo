//! Storage backend implementations.
//!
//! This module contains concrete implementations of the `StorageBackend` trait.

mod memory;

pub use memory::InMemoryBackend;
