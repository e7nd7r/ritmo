//! Test 3.3-3.4: Advanced Rollback Tests
//!
//! Tests for rollback chain ordering and partial rollback scenarios.

use pergamini_orchestrator::{dag, task, EventSender, TaskResult};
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

    #[task(dag = RollbackChainDag)]
    pub async fn step_a(_ctx: &RollbackChainDag, _events: EventSender) -> TaskResult {
        Ok(json!({"step": "a"}))
    }

    #[task(dag = RollbackChainDag, depends_on = [step_a])]
    pub async fn step_b(_ctx: &RollbackChainDag, _events: EventSender) -> TaskResult {
        Ok(json!({"step": "b"}))
    }

    #[task(dag = RollbackChainDag, depends_on = [step_b])]
    pub async fn step_c(_ctx: &RollbackChainDag, _events: EventSender) -> TaskResult {
        Ok(json!({"step": "c"}))
    }

    #[task(dag = RollbackChainDag, rollback_for = step_a)]
    pub async fn rollback_a(_ctx: &RollbackChainDag, _events: EventSender) -> TaskResult {
        Ok(json!({"rollback": "a"}))
    }

    #[task(dag = RollbackChainDag, rollback_for = step_b)]
    pub async fn rollback_b(_ctx: &RollbackChainDag, _events: EventSender) -> TaskResult {
        Ok(json!({"rollback": "b"}))
    }

    #[task(dag = RollbackChainDag, rollback_for = step_c)]
    pub async fn rollback_c(_ctx: &RollbackChainDag, _events: EventSender) -> TaskResult {
        Ok(json!({"rollback": "c"}))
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
            let rb_task = dag.tasks.values().find(|t| t.name == *rollback).unwrap();
            assert_eq!(
                rb_task.rollback_for.as_deref(),
                Some(*forward),
                "{} should be rollback for {}",
                rollback,
                forward
            );
        }
    }

    #[test]
    fn test_rollback_tasks_can_be_collected() {
        let dag = RollbackChainDag {
            value: "test".into(),
        }
        .into_dag();

        let rollback_tasks: Vec<_> = dag
            .tasks
            .values()
            .filter(|t| t.rollback_for.is_some())
            .collect();

        assert_eq!(rollback_tasks.len(), 3);
    }

    #[test]
    fn test_forward_to_rollback_mapping() {
        let dag = RollbackChainDag {
            value: "test".into(),
        }
        .into_dag();

        // Build a mapping from forward task name to rollback task
        let mut forward_to_rollback = std::collections::HashMap::new();
        for task in dag.tasks.values() {
            if let Some(ref forward_name) = task.rollback_for {
                forward_to_rollback.insert(forward_name.as_str(), task.name.as_str());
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

    #[task(dag = PartialRollbackDag)]
    pub async fn task_a(_ctx: &PartialRollbackDag, _events: EventSender) -> TaskResult {
        Ok(json!({"task": "a"}))
    }

    #[task(dag = PartialRollbackDag, depends_on = [task_a])]
    pub async fn task_b(_ctx: &PartialRollbackDag, _events: EventSender) -> TaskResult {
        Ok(json!({"task": "b"}))
    }

    #[task(dag = PartialRollbackDag, depends_on = [task_b])]
    pub async fn task_c(_ctx: &PartialRollbackDag, _events: EventSender) -> TaskResult {
        Ok(json!({"task": "c"}))
    }

    #[task(dag = PartialRollbackDag, rollback_for = task_a)]
    pub async fn undo_a(_ctx: &PartialRollbackDag, _events: EventSender) -> TaskResult {
        Ok(json!({"undo": "a"}))
    }

    #[task(dag = PartialRollbackDag, rollback_for = task_b)]
    pub async fn undo_b(_ctx: &PartialRollbackDag, _events: EventSender) -> TaskResult {
        Ok(json!({"undo": "b"}))
    }

    // Note: task_c has no rollback (simulating a task that doesn't need cleanup)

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

        // Find rollback tasks for completed tasks
        let rollback_tasks: Vec<_> = dag
            .tasks
            .values()
            .filter(|t| {
                t.rollback_for
                    .as_ref()
                    .map(|name| completed_task_names.contains(name.as_str()))
                    .unwrap_or(false)
            })
            .collect();

        assert_eq!(rollback_tasks.len(), 2);
        let rollback_names: Vec<&str> = rollback_tasks.iter().map(|t| t.name.as_str()).collect();
        assert!(rollback_names.contains(&"undo_a"));
        assert!(rollback_names.contains(&"undo_b"));
    }

    #[test]
    fn test_task_without_rollback() {
        let dag = PartialRollbackDag {
            value: "test".into(),
        }
        .into_dag();

        // task_c has no rollback
        let task_c_rollback = dag
            .tasks
            .values()
            .find(|t| t.rollback_for.as_deref() == Some("task_c"));

        assert!(task_c_rollback.is_none(), "task_c should have no rollback");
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
