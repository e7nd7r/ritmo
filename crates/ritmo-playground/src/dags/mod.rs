//! Example DAGs for testing the playground.
//!
//! These DAGs are auto-registered via the `#[dag]` and `#[task]` macros.
//! Available via `playground list` and `playground run`.

pub mod state;

mod data_processing;
mod dep_test;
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

use fake::{Fake, Faker};

/// Generate a fake payload for the given DAG name.
///
/// Each DAG struct derives `Dummy`, so `Faker.fake()` produces a valid instance.
/// Today all structs are empty (`{}`), but as fields are added the faker will
/// automatically generate them.
pub fn fake_payload(dag_name: &str) -> serde_json::Value {
    match dag_name {
        "simple_pipeline" => {
            serde_json::to_value(Faker.fake::<simple_pipeline::SimplePipelineDag>())
        }
        "diamond" => serde_json::to_value(Faker.fake::<diamond::DiamondDag>()),
        "data_processing" => {
            serde_json::to_value(Faker.fake::<data_processing::DataProcessingDag>())
        }
        "dep_test" => serde_json::to_value(Faker.fake::<dep_test::DepTestDag>()),
        "failing_pipeline" => {
            serde_json::to_value(Faker.fake::<failing_pipeline::FailingPipelineDag>())
        }
        "wide_fanout" => serde_json::to_value(Faker.fake::<fanout::WideFanoutDag>()),
        "flaky_task" => serde_json::to_value(Faker.fake::<flaky::FlakyTaskDag>()),
        "infra_deps" => serde_json::to_value(Faker.fake::<infra_deps::InfraDepsDag>()),
        "multi_dep" => serde_json::to_value(Faker.fake::<multi_dep::MultiDepDag>()),
        "order_workflow" => serde_json::to_value(Faker.fake::<order::OrderWorkflowDag>()),
        "rollback_flow" => serde_json::to_value(Faker.fake::<rollback::RollbackFlowDag>()),
        "slow_pipeline" => serde_json::to_value(Faker.fake::<slow::SlowPipelineDag>()),
        "typed_io" => serde_json::to_value(Faker.fake::<typed_io::TypedIoDag>()),
        _ => Ok(serde_json::json!({})),
    }
    .expect("DAG struct is always serializable")
}
