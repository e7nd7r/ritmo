//! View models for CLI commands.
//!
//! This module contains renderable structs that implement the `Render` trait
//! for outputting data in different formats (human, table, json).

pub mod history;
pub mod list;
pub mod status;

pub use list::{DagInfo, ListOutput};
