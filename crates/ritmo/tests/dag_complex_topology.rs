#![cfg(feature = "integration")]
//! Test 2.1-2.3: Complex DAG Topology Tests
//!
//! Tests for more complex graph structures.

use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
use serde_json::json;
use std::collections::HashSet;

// =============================================================================
// Test 2.1: Nested Diamonds
// =============================================================================
//
// ```text
//        ┌──▶ B ──┐       ┌──▶ E ──┐
//    A ──┤        ├──▶ D ─┤        ├──▶ G
//        └──▶ C ──┘       └──▶ F ──┘
// ```

mod nested_diamonds {
    use super::*;

    #[dag(name = "nested_diamonds", version = "1.0", auto_register = false)]
    pub struct NestedDiamondsDag {
        #[allow(dead_code)]
        pub value: String,
    }

    #[task(dag = NestedDiamondsDag, idempotent = true)]
    pub async fn task_a(
        _ctx: &NestedDiamondsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "a"}))
    }

    #[task(dag = NestedDiamondsDag, depends_on = [task_a], idempotent = true)]
    pub async fn task_b(
        _ctx: &NestedDiamondsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "b"}))
    }

    #[task(dag = NestedDiamondsDag, depends_on = [task_a], idempotent = true)]
    pub async fn task_c(
        _ctx: &NestedDiamondsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "c"}))
    }

    #[task(dag = NestedDiamondsDag, depends_on = [task_b, task_c], idempotent = true)]
    pub async fn task_d(
        _ctx: &NestedDiamondsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "d"}))
    }

    #[task(dag = NestedDiamondsDag, depends_on = [task_d], idempotent = true)]
    pub async fn task_e(
        _ctx: &NestedDiamondsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "e"}))
    }

    #[task(dag = NestedDiamondsDag, depends_on = [task_d], idempotent = true)]
    pub async fn task_f(
        _ctx: &NestedDiamondsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "f"}))
    }

    #[task(dag = NestedDiamondsDag, depends_on = [task_e, task_f], idempotent = true)]
    pub async fn task_g(
        _ctx: &NestedDiamondsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "g"}))
    }

    #[test]
    fn test_nested_diamonds_structure() {
        let dag = NestedDiamondsDag {
            value: "test".into(),
        }
        .into_dag();

        assert_eq!(dag.task_count(), 7);
    }

    #[test]
    fn test_correct_progression() {
        let dag = NestedDiamondsDag {
            value: "test".into(),
        }
        .into_dag();

        // Helper to get task ID by name
        let get_id = |name: &str| {
            dag.tasks
                .values()
                .find(|t| t.name == name)
                .map(|t| t.id)
                .unwrap()
        };

        let mut completed = HashSet::new();

        // Stage 1: Only A ready
        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].name, "task_a");

        // Stage 2: After A, B and C ready
        completed.insert(get_id("task_a"));
        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 2);
        let names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
        assert!(names.contains(&"task_b"));
        assert!(names.contains(&"task_c"));

        // Stage 3: After B and C, D ready
        completed.insert(get_id("task_b"));
        completed.insert(get_id("task_c"));
        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].name, "task_d");

        // Stage 4: After D, E and F ready
        completed.insert(get_id("task_d"));
        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 2);
        let names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
        assert!(names.contains(&"task_e"));
        assert!(names.contains(&"task_f"));

        // Stage 5: After E and F, G ready
        completed.insert(get_id("task_e"));
        completed.insert(get_id("task_f"));
        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].name, "task_g");
    }
}

// =============================================================================
// Test 2.2: Multiple Independent Chains
// =============================================================================
//
// ```text
//    A1 ──▶ A2 ──▶ A3
//    B1 ──▶ B2 ──▶ B3
// ```

mod independent_chains {
    use super::*;

    #[dag(name = "independent_chains", version = "1.0", auto_register = false)]
    pub struct IndependentChainsDag {
        #[allow(dead_code)]
        pub value: String,
    }

    // Chain A
    #[task(dag = IndependentChainsDag, idempotent = true)]
    pub async fn task_a1(
        _ctx: &IndependentChainsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "a1"}))
    }

    #[task(dag = IndependentChainsDag, depends_on = [task_a1], idempotent = true)]
    pub async fn task_a2(
        _ctx: &IndependentChainsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "a2"}))
    }

    #[task(dag = IndependentChainsDag, depends_on = [task_a2], idempotent = true)]
    pub async fn task_a3(
        _ctx: &IndependentChainsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "a3"}))
    }

    // Chain B
    #[task(dag = IndependentChainsDag, idempotent = true)]
    pub async fn task_b1(
        _ctx: &IndependentChainsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "b1"}))
    }

    #[task(dag = IndependentChainsDag, depends_on = [task_b1], idempotent = true)]
    pub async fn task_b2(
        _ctx: &IndependentChainsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "b2"}))
    }

    #[task(dag = IndependentChainsDag, depends_on = [task_b2], idempotent = true)]
    pub async fn task_b3(
        _ctx: &IndependentChainsDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "b3"}))
    }

    #[test]
    fn test_independent_chains_structure() {
        let dag = IndependentChainsDag {
            value: "test".into(),
        }
        .into_dag();

        assert_eq!(dag.task_count(), 6);
    }

    #[test]
    fn test_both_roots_initially_ready() {
        let dag = IndependentChainsDag {
            value: "test".into(),
        }
        .into_dag();

        let completed = HashSet::new();
        let ready = dag.ready_tasks(&completed);

        assert_eq!(ready.len(), 2);
        let names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
        assert!(names.contains(&"task_a1"));
        assert!(names.contains(&"task_b1"));
    }

    #[test]
    fn test_chains_progress_independently() {
        let dag = IndependentChainsDag {
            value: "test".into(),
        }
        .into_dag();

        let get_id = |name: &str| {
            dag.tasks
                .values()
                .find(|t| t.name == name)
                .map(|t| t.id)
                .unwrap()
        };

        let mut completed = HashSet::new();

        // Complete A1 only - A2 ready, B1 still ready
        completed.insert(get_id("task_a1"));
        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 2);
        let names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
        assert!(names.contains(&"task_a2"));
        assert!(names.contains(&"task_b1"));

        // Complete B1 too - A2 and B2 ready
        completed.insert(get_id("task_b1"));
        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 2);
        let names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
        assert!(names.contains(&"task_a2"));
        assert!(names.contains(&"task_b2"));
    }

    #[test]
    fn test_no_cross_dependencies() {
        let dag = IndependentChainsDag {
            value: "test".into(),
        }
        .into_dag();

        // Get all chain A tasks
        let chain_a: Vec<_> = dag
            .tasks
            .values()
            .filter(|t| t.name.starts_with("task_a"))
            .collect();

        // Get all chain B task IDs
        let chain_b_ids: HashSet<_> = dag
            .tasks
            .values()
            .filter(|t| t.name.starts_with("task_b"))
            .map(|t| t.id)
            .collect();

        // No chain A task should depend on chain B
        for task in &chain_a {
            for dep in &task.depends_on {
                assert!(
                    !chain_b_ids.contains(dep),
                    "Chain A task {} should not depend on chain B",
                    task.name
                );
            }
        }
    }
}

// =============================================================================
// Test 2.3: Complex Real-World Pattern (Provision DAG)
// =============================================================================
//
// ```text
//    create_database ────┬──▶ run_migrations ──┬──▶ seed_roles ──┐
//                        │                     │                 │
//    create_s3_bucket ───┴─────────────────────┴─────────────────┴──▶ finalize
// ```

mod provision_dag {
    use super::*;

    #[dag(name = "provision", version = "1.0", auto_register = false)]
    pub struct ProvisionDag {
        #[allow(dead_code)]
        pub tenant_id: String,
    }

    #[task(dag = ProvisionDag, idempotent = true)]
    pub async fn create_database(
        _ctx: &ProvisionDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"database": "created"}))
    }

    #[task(dag = ProvisionDag, idempotent = true)]
    pub async fn create_s3_bucket(
        _ctx: &ProvisionDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"bucket": "created"}))
    }

    #[task(dag = ProvisionDag, depends_on = [create_database], idempotent = true)]
    pub async fn run_migrations(
        _ctx: &ProvisionDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"migrations": "done"}))
    }

    #[task(dag = ProvisionDag, depends_on = [run_migrations], idempotent = true)]
    pub async fn seed_roles(
        _ctx: &ProvisionDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"roles": "seeded"}))
    }

    #[task(dag = ProvisionDag, depends_on = [create_database, create_s3_bucket, run_migrations, seed_roles], idempotent = true)]
    pub async fn finalize(
        _ctx: &ProvisionDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"status": "provisioned"}))
    }

    #[test]
    fn test_provision_dag_structure() {
        let dag = ProvisionDag {
            tenant_id: "test-tenant".into(),
        }
        .into_dag();

        assert_eq!(dag.name, "provision");
        assert_eq!(dag.task_count(), 5);
    }

    #[test]
    fn test_root_tasks() {
        let dag = ProvisionDag {
            tenant_id: "test-tenant".into(),
        }
        .into_dag();

        let completed = HashSet::new();
        let ready = dag.ready_tasks(&completed);

        assert_eq!(ready.len(), 2);
        let names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();
        assert!(names.contains(&"create_database"));
        assert!(names.contains(&"create_s3_bucket"));
    }

    #[test]
    fn test_migrations_only_needs_database() {
        let dag = ProvisionDag {
            tenant_id: "test-tenant".into(),
        }
        .into_dag();

        let get_id = |name: &str| {
            dag.tasks
                .values()
                .find(|t| t.name == name)
                .map(|t| t.id)
                .unwrap()
        };

        // Only complete create_database
        let mut completed = HashSet::new();
        completed.insert(get_id("create_database"));

        let ready = dag.ready_tasks(&completed);
        let names: Vec<&str> = ready.iter().map(|t| t.name.as_str()).collect();

        // run_migrations should be ready (only depends on create_database)
        assert!(names.contains(&"run_migrations"));
        // create_s3_bucket should still be ready (no deps)
        assert!(names.contains(&"create_s3_bucket"));
        // finalize should NOT be ready
        assert!(!names.contains(&"finalize"));
    }

    #[test]
    fn test_finalize_waits_for_all() {
        let dag = ProvisionDag {
            tenant_id: "test-tenant".into(),
        }
        .into_dag();

        let finalize = dag.task_by_name("finalize").unwrap();

        // finalize depends on 4 tasks
        assert_eq!(finalize.depends_on.len(), 4);
    }

    #[test]
    fn test_full_progression() {
        let dag = ProvisionDag {
            tenant_id: "test-tenant".into(),
        }
        .into_dag();

        let get_id = |name: &str| {
            dag.tasks
                .values()
                .find(|t| t.name == name)
                .map(|t| t.id)
                .unwrap()
        };

        let mut completed = HashSet::new();

        // Complete all prerequisites for finalize
        completed.insert(get_id("create_database"));
        completed.insert(get_id("create_s3_bucket"));
        completed.insert(get_id("run_migrations"));
        completed.insert(get_id("seed_roles"));

        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].name, "finalize");
    }
}
