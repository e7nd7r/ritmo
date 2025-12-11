//! Test 3.3-3.4: Advanced Rollback Tests
//!
//! Tests for rollback chain ordering and partial rollback scenarios.

use pergamini_orchestrator::{dag, rollback_task, task, EventSender, TaskResult};
use serde_json::json;

// =============================================================================
// Test 3.3: Rollback Chain Structure
// =============================================================================
//
// Verifies that rollback tasks are properly linked to forward tasks
// and can be identified for reverse execution.
//
// ```text
//    A ──▶ B ──▶ C
//    ↓     ↓     ↓
//   RA    RB    RC
// ```

mod rollback_chain {
    use super::*;

    #[dag(name = "rollback_chain", version = "1.0", auto_register = false)]
    pub struct RollbackChainDag {
        #[allow(dead_code)]
        pub value: String,
    }

    // Define rollback tasks first (before forward tasks reference them)
    #[rollback_task(dag = RollbackChainDag)]
    pub async fn rollback_a(
        _ctx: &RollbackChainDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"rollback": "a"}))
    }

    #[rollback_task(dag = RollbackChainDag)]
    pub async fn rollback_b(
        _ctx: &RollbackChainDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"rollback": "b"}))
    }

    #[rollback_task(dag = RollbackChainDag)]
    pub async fn rollback_c(
        _ctx: &RollbackChainDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"rollback": "c"}))
    }

    // Forward tasks with their rollback associations
    #[task(dag = RollbackChainDag, rollback = rollback_a)]
    pub async fn step_a(
        _ctx: &RollbackChainDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"step": "a"}))
    }

    #[task(dag = RollbackChainDag, depends_on = [step_a], rollback = rollback_b)]
    pub async fn step_b(
        _ctx: &RollbackChainDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"step": "b"}))
    }

    #[task(dag = RollbackChainDag, depends_on = [step_b], rollback = rollback_c)]
    pub async fn step_c(
        _ctx: &RollbackChainDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"step": "c"}))
    }

    #[test]
    fn test_rollback_chain_structure() {
        let dag = RollbackChainDag {
            value: "test".into(),
        }
        .into_dag();

        // 3 forward tasks + 3 rollback tasks = 6 total
        assert_eq!(dag.task_count(), 6);
    }

    #[test]
    fn test_all_forward_tasks_have_rollback() {
        let dag = RollbackChainDag {
            value: "test".into(),
        }
        .into_dag();

        let forward_names = ["step_a", "step_b", "step_c"];
        let rollback_names = ["rollback_a", "rollback_b", "rollback_c"];

        // Each forward task should have a corresponding rollback
        for (forward, rollback) in forward_names.iter().zip(rollback_names.iter()) {
            let fwd_task = dag.tasks.values().find(|t| t.name == *forward).unwrap();
            assert_eq!(
                fwd_task.rollback_task.as_deref(),
                Some(*rollback),
                "{} should have rollback_task = {}",
                forward,
                rollback
            );
        }
    }

    #[test]
    fn test_rollback_tasks_are_marked() {
        let dag = RollbackChainDag {
            value: "test".into(),
        }
        .into_dag();

        let rollback_tasks: Vec<_> = dag.tasks.values().filter(|t| t.is_rollback).collect();

        assert_eq!(rollback_tasks.len(), 3);
        for rt in &rollback_tasks {
            assert!(rt.is_idempotent, "Rollback tasks should be idempotent");
            assert!(
                rt.rollback_task.is_none(),
                "Rollback tasks should not have their own rollback"
            );
        }
    }

    #[test]
    fn test_forward_tasks_can_be_collected() {
        let dag = RollbackChainDag {
            value: "test".into(),
        }
        .into_dag();

        let forward_tasks: Vec<_> = dag
            .tasks
            .values()
            .filter(|t| !t.is_rollback && t.rollback_task.is_some())
            .collect();

        assert_eq!(forward_tasks.len(), 3);
    }

    #[test]
    fn test_forward_to_rollback_mapping() {
        let dag = RollbackChainDag {
            value: "test".into(),
        }
        .into_dag();

        // Build a mapping from forward task name to rollback task name
        let mut forward_to_rollback = std::collections::HashMap::new();
        for task in dag.tasks.values() {
            if !task.is_rollback {
                if let Some(ref rollback_name) = task.rollback_task {
                    forward_to_rollback.insert(task.name.as_str(), rollback_name.as_str());
                }
            }
        }

        assert_eq!(forward_to_rollback.get("step_a"), Some(&"rollback_a"));
        assert_eq!(forward_to_rollback.get("step_b"), Some(&"rollback_b"));
        assert_eq!(forward_to_rollback.get("step_c"), Some(&"rollback_c"));
    }
}

// =============================================================================
// Test 3.4: Partial Rollback Scenario
// =============================================================================
//
// Tests structure needed for partial rollback when only some tasks completed.
//
// Scenario: If A and B completed but C fails, rollback should execute
// for B then A (reverse order of completion).

mod partial_rollback {
    use super::*;
    use std::collections::HashSet;

    #[dag(name = "partial_rollback", version = "1.0", auto_register = false)]
    pub struct PartialRollbackDag {
        #[allow(dead_code)]
        pub value: String,
    }

    // Define rollback tasks first
    #[rollback_task(dag = PartialRollbackDag)]
    pub async fn undo_a(
        _ctx: &PartialRollbackDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"undo": "a"}))
    }

    #[rollback_task(dag = PartialRollbackDag)]
    pub async fn undo_b(
        _ctx: &PartialRollbackDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"undo": "b"}))
    }

    // Forward tasks
    #[task(dag = PartialRollbackDag, rollback = undo_a)]
    pub async fn task_a(
        _ctx: &PartialRollbackDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"task": "a"}))
    }

    #[task(dag = PartialRollbackDag, depends_on = [task_a], rollback = undo_b)]
    pub async fn task_b(
        _ctx: &PartialRollbackDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"task": "b"}))
    }

    // task_c is idempotent (no rollback needed)
    #[task(dag = PartialRollbackDag, depends_on = [task_b], idempotent = true)]
    pub async fn task_c(
        _ctx: &PartialRollbackDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"task": "c"}))
    }

    #[test]
    fn test_partial_rollback_structure() {
        let dag = PartialRollbackDag {
            value: "test".into(),
        }
        .into_dag();

        // 3 forward + 2 rollback = 5 total
        assert_eq!(dag.task_count(), 5);
    }

    #[test]
    fn test_identify_rollback_for_completed_tasks() {
        let dag = PartialRollbackDag {
            value: "test".into(),
        }
        .into_dag();

        // Simulate: task_a and task_b completed, task_c failed
        let completed_task_names: HashSet<&str> = ["task_a", "task_b"].into_iter().collect();

        // Find forward tasks that completed and have rollbacks
        let tasks_needing_rollback: Vec<_> = dag
            .tasks
            .values()
            .filter(|t| {
                !t.is_rollback
                    && completed_task_names.contains(t.name.as_str())
                    && t.rollback_task.is_some()
            })
            .collect();

        assert_eq!(tasks_needing_rollback.len(), 2);

        // Get the rollback task names
        let rollback_names: Vec<&str> = tasks_needing_rollback
            .iter()
            .filter_map(|t| t.rollback_task.as_deref())
            .collect();
        assert!(rollback_names.contains(&"undo_a"));
        assert!(rollback_names.contains(&"undo_b"));
    }

    #[test]
    fn test_task_without_rollback() {
        let dag = PartialRollbackDag {
            value: "test".into(),
        }
        .into_dag();

        // task_c has no rollback (it's idempotent)
        let task_c = dag.tasks.values().find(|t| t.name == "task_c").unwrap();

        assert!(
            task_c.rollback_task.is_none(),
            "task_c should have no rollback"
        );
        assert!(task_c.is_idempotent, "task_c should be idempotent");
    }

    #[test]
    fn test_rollback_order_determination() {
        let dag = PartialRollbackDag {
            value: "test".into(),
        }
        .into_dag();

        // Get forward tasks in dependency order
        let task_a = dag.tasks.values().find(|t| t.name == "task_a").unwrap();
        let task_b = dag.tasks.values().find(|t| t.name == "task_b").unwrap();

        // task_b depends on task_a, so task_b should rollback first
        assert!(
            task_b.depends_on.contains(&task_a.id),
            "task_b should depend on task_a"
        );

        // For rollback: reverse the dependency order
        // If completed = [task_a, task_b], rollback order = [undo_b, undo_a]
        // This is determined by the executor at runtime, but the structure supports it
    }
}
