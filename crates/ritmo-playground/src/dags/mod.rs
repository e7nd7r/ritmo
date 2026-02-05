//! Example DAGs for testing the playground.
//!
//! These DAGs are auto-registered via the `#[dag]` and `#[task]` macros.
//! Available via `playground list` and `playground run`.

mod data_processing;
mod diamond;
mod failing_pipeline;
mod fanout;
mod flaky;
mod infra_deps;
mod multi_dep;
mod order;
mod rollback;
mod simple_pipeline;
mod slow;
mod typed_io;
