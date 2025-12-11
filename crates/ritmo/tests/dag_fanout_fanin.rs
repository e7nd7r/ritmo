//! Test 1.3 & 1.4: Fan-Out and Fan-In Patterns
//!
//! Fan-Out: One task branches to multiple parallel tasks
//! ```text
//!        ┌──▶ B
//!    A ──┼──▶ C
//!        └──▶ D
//! ```
//!
//! Fan-In: Multiple parallel tasks converge to one
//! ```text
//!    A ──┐
//!    B ──┼──▶ D
//!    C ──┘
//! ```

use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
use serde_json::json;
use std::collections::HashSet;

// =============================================================================
// Test 1.3: Fan-Out Pattern
// =============================================================================

mod fan_out {
    use super::*;

    #[dag(name = "fan_out_dag", version = "1.0", auto_register = false)]
    pub struct FanOutDag {
        #[allow(dead_code)]
        pub value: String,
    }

    #[task(dag = FanOutDag, idempotent = true)]
    pub async fn task_a(_ctx: &FanOutDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "a"}))
    }

    #[task(dag = FanOutDag, depends_on = [task_a], idempotent = true)]
    pub async fn task_b(_ctx: &FanOutDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "b"}))
    }

    #[task(dag = FanOutDag, depends_on = [task_a], idempotent = true)]
    pub async fn task_c(_ctx: &FanOutDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "c"}))
    }

    #[task(dag = FanOutDag, depends_on = [task_a], idempotent = true)]
    pub async fn task_d(_ctx: &FanOutDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "d"}))
    }

    #[test]
    fn test_fan_out_structure() {
        let dag = FanOutDag {
            value: "test".into(),
        }
        .into_dag();

        assert_eq!(dag.task_count(), 4);
    }

    #[test]
    fn test_only_a_initially_ready() {
        let dag = FanOutDag {
            value: "test".into(),
        }
        .into_dag();

        let completed = HashSet::new();
        let ready = dag.ready_tasks(&completed);

        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].name, "task_a");
    }

    #[test]
    fn test_all_dependents_ready_after_a() {
        let dag = FanOutDag {
            value: "test".into(),
        }
        .into_dag();

        let task_a_id = dag
            .tasks
            .values()
            .find(|t| t.name == "task_a")
            .map(|t| t.id)
            .unwrap();

        let mut completed = HashSet::new();
        completed.insert(task_a_id);

        let ready = dag.ready_tasks(&completed);

        // All three (B, C, D) should be ready in parallel
        assert_eq!(ready.len(), 3);
        let ready_names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
        assert!(ready_names.contains(&"task_b"));
        assert!(ready_names.contains(&"task_c"));
        assert!(ready_names.contains(&"task_d"));
    }

    #[test]
    fn test_fan_out_dependencies() {
        let dag = FanOutDag {
            value: "test".into(),
        }
        .into_dag();

        // A has no dependencies
        let task_a = dag.tasks.values().find(|t| t.name == "task_a").unwrap();
        assert!(task_a.depends_on.is_empty());

        // B, C, D each depend only on A
        for name in &["task_b", "task_c", "task_d"] {
            let task = dag.tasks.values().find(|t| t.name == *name).unwrap();
            assert_eq!(
                task.depends_on.len(),
                1,
                "{} should have 1 dependency",
                name
            );
        }
    }
}

// =============================================================================
// Test 1.4: Fan-In Pattern
// =============================================================================

mod fan_in {
    use super::*;

    #[dag(name = "fan_in_dag", version = "1.0", auto_register = false)]
    pub struct FanInDag {
        #[allow(dead_code)]
        pub value: String,
    }

    // Three parallel root tasks
    #[task(dag = FanInDag, idempotent = true)]
    pub async fn task_a(_ctx: &FanInDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "a"}))
    }

    #[task(dag = FanInDag, idempotent = true)]
    pub async fn task_b(_ctx: &FanInDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "b"}))
    }

    #[task(dag = FanInDag, idempotent = true)]
    pub async fn task_c(_ctx: &FanInDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "c"}))
    }

    // Converges all three
    #[task(dag = FanInDag, depends_on = [task_a, task_b, task_c], idempotent = true)]
    pub async fn task_d(_ctx: &FanInDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "d"}))
    }

    #[test]
    fn test_fan_in_structure() {
        let dag = FanInDag {
            value: "test".into(),
        }
        .into_dag();

        assert_eq!(dag.task_count(), 4);
    }

    #[test]
    fn test_all_roots_initially_ready() {
        let dag = FanInDag {
            value: "test".into(),
        }
        .into_dag();

        let completed = HashSet::new();
        let ready = dag.ready_tasks(&completed);

        // A, B, C should all be ready (parallel roots)
        assert_eq!(ready.len(), 3);
        let ready_names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
        assert!(ready_names.contains(&"task_a"));
        assert!(ready_names.contains(&"task_b"));
        assert!(ready_names.contains(&"task_c"));
    }

    #[test]
    fn test_d_waits_for_all() {
        let dag = FanInDag {
            value: "test".into(),
        }
        .into_dag();

        let task_a_id = dag
            .tasks
            .values()
            .find(|t| t.name == "task_a")
            .map(|t| t.id)
            .unwrap();
        let task_b_id = dag
            .tasks
            .values()
            .find(|t| t.name == "task_b")
            .map(|t| t.id)
            .unwrap();
        let task_c_id = dag
            .tasks
            .values()
            .find(|t| t.name == "task_c")
            .map(|t| t.id)
            .unwrap();

        // Only A complete - D not ready
        let mut completed = HashSet::new();
        completed.insert(task_a_id);
        let ready = dag.ready_tasks(&completed);
        let ready_names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
        assert!(
            !ready_names.contains(&"task_d"),
            "D should not be ready with only A"
        );

        // A and B complete - D still not ready
        completed.insert(task_b_id);
        let ready = dag.ready_tasks(&completed);
        let ready_names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
        assert!(
            !ready_names.contains(&"task_d"),
            "D should not be ready with only A,B"
        );

        // All complete - D is ready
        completed.insert(task_c_id);
        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].name, "task_d");
    }

    #[test]
    fn test_fan_in_dependencies() {
        let dag = FanInDag {
            value: "test".into(),
        }
        .into_dag();

        // D depends on all three
        let task_d = dag.tasks.values().find(|t| t.name == "task_d").unwrap();
        assert_eq!(task_d.depends_on.len(), 3);
    }
}
