//! Handler for the `list` command.
//!
//! Contains business logic for listing registered DAGs.

use crate::cli::views::{DagInfo, ListOutput};
use crate::render::{OutputFormat, RenderContext};
use pergamini_orchestrator::{get_global_registry, DagRegistry};

/// Execute the list command.
pub fn execute(format: OutputFormat, no_color: bool) {
    let registry = get_global_registry();
    let output = get_dag_list(&registry);
    let ctx = RenderContext::new(format, no_color);
    ctx.print(&output);
}

/// Get information about all registered DAGs.
pub fn get_dag_list(registry: &DagRegistry) -> ListOutput {
    let dag_names = registry.list_dags();
    let mut dags: Vec<DagInfo> = dag_names
        .into_iter()
        .filter_map(|name| {
            let definition = registry.get_latest(&name)?;
            let dag = definition.builder.build_empty();

            // Count only non-rollback tasks for display
            let task_count = dag
                .tasks
                .values()
                .filter(|t| t.rollback_task.is_none())
                .count();

            let topology = analyze_topology(&dag);

            Some(DagInfo {
                name,
                version: definition.version.to_string(),
                task_count,
                topology,
            })
        })
        .collect();

    // Sort by name for consistent output
    dags.sort_by(|a, b| a.name.cmp(&b.name));

    let total = dags.len();
    ListOutput { dags, total }
}

/// Analyze the DAG topology and return a description.
fn analyze_topology(dag: &pergamini_orchestrator::Dag) -> String {
    let task_count = dag.tasks.len();

    if task_count == 0 {
        return "empty".to_string();
    }

    if task_count == 1 {
        return "single task".to_string();
    }

    // Count tasks with no dependencies (roots)
    let roots: Vec<_> = dag
        .tasks
        .values()
        .filter(|t| t.depends_on.is_empty() && t.rollback_task.is_none())
        .collect();

    // Count tasks with no dependents (leaves)
    let mut has_dependents: std::collections::HashSet<_> = std::collections::HashSet::new();
    for task in dag.tasks.values() {
        for dep_id in &task.depends_on {
            has_dependents.insert(*dep_id);
        }
    }
    let leaves: Vec<_> = dag
        .tasks
        .values()
        .filter(|t| !has_dependents.contains(&t.id) && t.rollback_task.is_none())
        .collect();

    // Determine topology based on structure
    if roots.len() == 1 && leaves.len() == 1 {
        // Check if it's a linear chain or has parallel branches
        let root = roots[0];
        let leaf = leaves[0];

        // Simple heuristic: if any task has multiple dependencies, it's a join
        let has_join = dag.tasks.values().any(|t| t.depends_on.len() > 1);

        if has_join {
            "diamond pattern".to_string()
        } else if root.id == leaf.id {
            "single task".to_string()
        } else {
            // Build the chain representation
            let chain = build_task_chain(dag);
            if chain.len() <= 5 {
                format!("linear ({})", chain.join(" → "))
            } else {
                "linear chain".to_string()
            }
        }
    } else if roots.len() == 1 && leaves.len() > 1 {
        format!("fan-out ({} branches)", leaves.len())
    } else if roots.len() > 1 && leaves.len() == 1 {
        format!("fan-in ({} sources)", roots.len())
    } else if roots.len() > 1 && leaves.len() > 1 {
        "complex graph".to_string()
    } else {
        "unknown".to_string()
    }
}

/// Build a linear chain of task names for display.
fn build_task_chain(dag: &pergamini_orchestrator::Dag) -> Vec<String> {
    // Find the root task (no dependencies)
    let root = dag
        .tasks
        .values()
        .find(|t| t.depends_on.is_empty() && t.rollback_task.is_none());

    let Some(root) = root else {
        return vec![];
    };

    let mut chain = vec![root.name.clone()];
    let mut current_id = root.id;

    // Follow the chain
    loop {
        // Find task that depends on current
        let next = dag
            .tasks
            .values()
            .find(|t| t.depends_on.contains(&current_id) && t.rollback_task.is_none());

        match next {
            Some(task) => {
                chain.push(task.name.clone());
                current_id = task.id;
            }
            None => break,
        }
    }

    chain
}

#[cfg(test)]
mod tests {
    use super::*;
    use pergamini_orchestrator::{Dag, RetryConfig, TaskDefinition};
    use serde_json::json;
    use std::sync::Arc;

    /// Create a minimal task definition for testing.
    fn test_task(name: &str) -> TaskDefinition {
        TaskDefinition::new(
            name,
            Arc::new(()),
            json!({}),
            RetryConfig::default(),
            None,
            |_ctx, _dag_ctx| Box::pin(async { Ok(json!({})) }),
        )
    }

    #[test]
    fn test_analyze_topology_empty() {
        let dag = Dag::new("test");
        assert_eq!(analyze_topology(&dag), "empty");
    }

    #[test]
    fn test_analyze_topology_single_task() {
        let mut dag = Dag::new("test");
        dag.add_task(test_task("task_a"));
        assert_eq!(analyze_topology(&dag), "single task");
    }

    #[test]
    fn test_analyze_topology_linear_chain() {
        let mut dag = Dag::new("test");
        let a = dag.add_task(test_task("task_a"));
        let b = dag.add_task(test_task("task_b"));
        let c = dag.add_task(test_task("task_c"));
        dag.add_dependency(b, a);
        dag.add_dependency(c, b);

        let topology = analyze_topology(&dag);
        assert!(topology.starts_with("linear"));
        assert!(topology.contains("task_a"));
        assert!(topology.contains("task_b"));
        assert!(topology.contains("task_c"));
    }

    #[test]
    fn test_analyze_topology_diamond() {
        // Diamond: A -> B, A -> C, B -> D, C -> D
        let mut dag = Dag::new("test");
        let a = dag.add_task(test_task("task_a"));
        let b = dag.add_task(test_task("task_b"));
        let c = dag.add_task(test_task("task_c"));
        let d = dag.add_task(test_task("task_d"));
        dag.add_dependency(b, a);
        dag.add_dependency(c, a);
        dag.add_dependency(d, b);
        dag.add_dependency(d, c);

        assert_eq!(analyze_topology(&dag), "diamond pattern");
    }

    #[test]
    fn test_analyze_topology_fan_out() {
        // Fan-out: A -> B, A -> C, A -> D
        let mut dag = Dag::new("test");
        let a = dag.add_task(test_task("task_a"));
        let b = dag.add_task(test_task("task_b"));
        let c = dag.add_task(test_task("task_c"));
        let d = dag.add_task(test_task("task_d"));
        dag.add_dependency(b, a);
        dag.add_dependency(c, a);
        dag.add_dependency(d, a);

        assert_eq!(analyze_topology(&dag), "fan-out (3 branches)");
    }

    #[test]
    fn test_analyze_topology_fan_in() {
        // Fan-in: A -> D, B -> D, C -> D
        let mut dag = Dag::new("test");
        let a = dag.add_task(test_task("task_a"));
        let b = dag.add_task(test_task("task_b"));
        let c = dag.add_task(test_task("task_c"));
        let d = dag.add_task(test_task("task_d"));
        dag.add_dependency(d, a);
        dag.add_dependency(d, b);
        dag.add_dependency(d, c);

        assert_eq!(analyze_topology(&dag), "fan-in (3 sources)");
    }

    #[test]
    fn test_analyze_topology_complex() {
        // Complex: A -> C, B -> D (two independent chains)
        let mut dag = Dag::new("test");
        let a = dag.add_task(test_task("task_a"));
        let b = dag.add_task(test_task("task_b"));
        let c = dag.add_task(test_task("task_c"));
        let d = dag.add_task(test_task("task_d"));
        dag.add_dependency(c, a);
        dag.add_dependency(d, b);

        assert_eq!(analyze_topology(&dag), "complex graph");
    }

    #[test]
    fn test_build_task_chain_linear() {
        let mut dag = Dag::new("test");
        let a = dag.add_task(test_task("first"));
        let b = dag.add_task(test_task("second"));
        let c = dag.add_task(test_task("third"));
        dag.add_dependency(b, a);
        dag.add_dependency(c, b);

        let chain = build_task_chain(&dag);
        assert_eq!(chain, vec!["first", "second", "third"]);
    }

    #[test]
    fn test_build_task_chain_empty() {
        let dag = Dag::new("test");
        let chain = build_task_chain(&dag);
        assert!(chain.is_empty());
    }

    #[test]
    fn test_get_dag_list_empty_registry() {
        let registry = DagRegistry::new();
        let output = get_dag_list(&registry);
        assert_eq!(output.total, 0);
        assert!(output.dags.is_empty());
    }
}
