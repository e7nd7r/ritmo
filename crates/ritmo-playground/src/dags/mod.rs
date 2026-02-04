//! Example DAGs for testing the playground.
//!
//! These DAGs are auto-registered via the `#[dag]` and `#[task]` macros.
//! Available via `playground list` and `playground run`.

mod data_processing;
mod simple_pipeline;
