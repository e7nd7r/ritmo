//! Example DAGs for testing the playground.
//!
//! These DAGs are auto-registered via the `#[dag]` and `#[task]` macros.
//! Available via `playground list` and `playground run`.

mod data_processing;
mod failing_pipeline;
mod simple_pipeline;
