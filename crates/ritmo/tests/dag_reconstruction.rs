#![cfg(feature = "integration")]
//! Test 7.1-7.4: Graph Reconstruction Tests
//!
//! Tests for serializing DAG structure to a model and reconstructing/verifying
//! the graph from that model. This is essential for state recovery scenarios.
//!
//! Note: The actual `Dag` type contains function pointers which cannot be
//! serialized. These tests verify we can capture and restore the DAG's
//! structural information (topology, dependencies, payloads).

use pergamini_orchestrator::{dag, task, EventSender, RetryConfig, TaskResult};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashMap;

// =============================================================================
// Model Types for Serialization
// =============================================================================

/// Serializable representation of a task's structure.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskModel {
    pub id: u64,
    pub name: String,
    pub payload: serde_json::Value,
    pub depends_on: Vec<u64>,
    pub rollback_task: Option<String>,
    pub retry_config: RetryConfigModel,
}

/// Serializable representation of retry configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RetryConfigModel {
    pub max_attempts: u32,
    pub initial_delay_ms: u64,
    pub max_delay_ms: u64,
    pub backoff_multiplier: f64,
}

impl From<&RetryConfig> for RetryConfigModel {
    fn from(config: &RetryConfig) -> Self {
        Self {
            max_attempts: config.max_attempts,
            initial_delay_ms: config.initial_delay.as_millis() as u64,
            max_delay_ms: config.max_delay.as_millis() as u64,
            backoff_multiplier: config.backoff_multiplier,
        }
    }
}

/// Serializable representation of a DAG's structure.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DagModel {
    pub name: String,
    pub version: String,
    pub max_attempts: u32,
    pub tasks: HashMap<u64, TaskModel>,
}

impl DagModel {
    /// Create a model from a DAG, capturing its structure.
    pub fn from_dag(dag: &pergamini_orchestrator::Dag) -> Self {
        let tasks = dag
            .tasks
            .iter()
            .map(|(id, task)| {
                (
                    id.0,
                    TaskModel {
                        id: task.id.0,
                        name: task.name.clone(),
                        payload: task.payload.clone(),
                        depends_on: task.depends_on.iter().map(|d| d.0).collect(),
                        rollback_task: task.rollback_task.clone(),
                        retry_config: RetryConfigModel::from(&task.retry_config),
                    },
                )
            })
            .collect();

        Self {
            name: dag.name.clone(),
            version: dag.version.clone(),
            max_attempts: dag.max_attempts,
            tasks,
        }
    }

    /// Get task names in dependency order (topological sort).
    pub fn topological_order(&self) -> Vec<&str> {
        let mut result = Vec::new();
        let mut visited = std::collections::HashSet::new();
        let mut temp_mark = std::collections::HashSet::new();

        fn visit<'a>(
            task_id: u64,
            tasks: &'a HashMap<u64, TaskModel>,
            visited: &mut std::collections::HashSet<u64>,
            temp_mark: &mut std::collections::HashSet<u64>,
            result: &mut Vec<&'a str>,
        ) {
            if visited.contains(&task_id) {
                return;
            }
            if temp_mark.contains(&task_id) {
                return; // Cycle detected, skip
            }

            temp_mark.insert(task_id);

            if let Some(task) = tasks.get(&task_id) {
                for dep in &task.depends_on {
                    visit(*dep, tasks, visited, temp_mark, result);
                }
                temp_mark.remove(&task_id);
                visited.insert(task_id);
                result.push(&task.name);
            }
        }

        for &task_id in self.tasks.keys() {
            visit(
                task_id,
                &self.tasks,
                &mut visited,
                &mut temp_mark,
                &mut result,
            );
        }

        result
    }

    /// Parse version string into (major, minor, patch) components.
    fn parse_version(version: &str) -> Option<(u32, u32, u32)> {
        let parts: Vec<&str> = version.split('.').collect();
        match parts.as_slice() {
            [major] => Some((major.parse().ok()?, 0, 0)),
            [major, minor] => Some((major.parse().ok()?, minor.parse().ok()?, 0)),
            [major, minor, patch] => Some((
                major.parse().ok()?,
                minor.parse().ok()?,
                patch.parse().ok()?,
            )),
            _ => None,
        }
    }

    /// Check if version is compatible using semantic versioning rules.
    ///
    /// Compatibility rules:
    /// - Same major version is compatible (minor/patch can differ)
    /// - Different major version is incompatible (requires new DAG code)
    pub fn is_version_compatible(&self, other_version: &str) -> bool {
        let Some((self_major, _, _)) = Self::parse_version(&self.version) else {
            return self.version == other_version; // Fallback to exact match
        };
        let Some((other_major, _, _)) = Self::parse_version(other_version) else {
            return self.version == other_version; // Fallback to exact match
        };

        // Same major version = compatible
        self_major == other_major
    }
}

// =============================================================================
// Test 7.1: DAG to Model (Forward Serialization)
// =============================================================================

mod dag_to_model {
    use super::*;

    #[dag(name = "serialization_test", version = "1.0", auto_register = false)]
    pub struct SerializationDag {
        pub tenant_id: String,
    }

    #[task(dag = SerializationDag, idempotent = true)]
    #[payload(tenant_id = ctx.tenant_id)]
    pub async fn task_a(
        _ctx: &SerializationDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "a"}))
    }

    #[task(dag = SerializationDag, depends_on = [task_a], idempotent = true)]
    pub async fn task_b(
        _ctx: &SerializationDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "b"}))
    }

    #[task(dag = SerializationDag, depends_on = [task_a], idempotent = true)]
    pub async fn task_c(
        _ctx: &SerializationDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "c"}))
    }

    #[task(dag = SerializationDag, depends_on = [task_b, task_c], idempotent = true)]
    pub async fn task_d(
        _ctx: &SerializationDag,
        _events: EventSender,
    ) -> TaskResult<serde_json::Value> {
        Ok(json!({"result": "d"}))
    }

    #[test]
    fn test_dag_converts_to_model() {
        let dag = SerializationDag {
            tenant_id: "tenant-123".into(),
        }
        .into_dag();

        let model = DagModel::from_dag(&dag);

        assert_eq!(model.name, "serialization_test");
        assert_eq!(model.version, "1.0");
        assert_eq!(model.tasks.len(), 4);
    }

    #[test]
    fn test_model_preserves_task_names() {
        let dag = SerializationDag {
            tenant_id: "tenant-123".into(),
        }
        .into_dag();

        let model = DagModel::from_dag(&dag);

        let names: Vec<&str> = model.tasks.values().map(|t| t.name.as_str()).collect();
        assert!(names.contains(&"task_a"));
        assert!(names.contains(&"task_b"));
        assert!(names.contains(&"task_c"));
        assert!(names.contains(&"task_d"));
    }

    #[test]
    fn test_model_preserves_dependencies() {
        let dag = SerializationDag {
            tenant_id: "tenant-123".into(),
        }
        .into_dag();

        let model = DagModel::from_dag(&dag);

        // Find task_d in the model
        let task_d = model.tasks.values().find(|t| t.name == "task_d").unwrap();

        // task_d should depend on task_b and task_c
        assert_eq!(task_d.depends_on.len(), 2);
    }

    #[test]
    fn test_model_preserves_payloads() {
        let dag = SerializationDag {
            tenant_id: "tenant-123".into(),
        }
        .into_dag();

        let model = DagModel::from_dag(&dag);

        // Find task_a which has a payload
        let task_a = model.tasks.values().find(|t| t.name == "task_a").unwrap();

        assert_eq!(task_a.payload, json!({"tenant_id": "tenant-123"}));
    }

    #[test]
    fn test_model_serializes_to_json() {
        let dag = SerializationDag {
            tenant_id: "tenant-123".into(),
        }
        .into_dag();

        let model = DagModel::from_dag(&dag);

        // Should serialize without error
        let json = serde_json::to_string(&model).expect("Should serialize to JSON");
        assert!(!json.is_empty());

        // Should contain expected fields
        assert!(json.contains("serialization_test"));
        assert!(json.contains("1.0"));
    }
}

// =============================================================================
// Test 7.2: Model to DAG (Backward Reconstruction)
// =============================================================================

mod model_to_dag {
    use super::*;

    #[test]
    fn test_model_deserializes_from_json() {
        let json = r#"{
            "name": "reconstructed_dag",
            "version": "2.0",
            "max_attempts": 3,
            "tasks": {
                "1": {
                    "id": 1,
                    "name": "task_a",
                    "payload": {"key": "value"},
                    "depends_on": [],
                    "rollback_task": null,
                    "retry_config": {
                        "max_attempts": 3,
                        "initial_delay_ms": 1000,
                        "max_delay_ms": 30000,
                        "backoff_multiplier": 2.0
                    }
                },
                "2": {
                    "id": 2,
                    "name": "task_b",
                    "payload": {},
                    "depends_on": [1],
                    "rollback_task": null,
                    "retry_config": {
                        "max_attempts": 3,
                        "initial_delay_ms": 1000,
                        "max_delay_ms": 30000,
                        "backoff_multiplier": 2.0
                    }
                }
            }
        }"#;

        let model: DagModel = serde_json::from_str(json).expect("Should deserialize from JSON");

        assert_eq!(model.name, "reconstructed_dag");
        assert_eq!(model.version, "2.0");
        assert_eq!(model.max_attempts, 3);
        assert_eq!(model.tasks.len(), 2);
    }

    #[test]
    fn test_reconstructed_model_has_correct_structure() {
        let json = r#"{
            "name": "test_dag",
            "version": "1.0",
            "max_attempts": 1,
            "tasks": {
                "1": {
                    "id": 1,
                    "name": "first",
                    "payload": {},
                    "depends_on": [],
                    "rollback_task": null,
                    "retry_config": {"max_attempts": 1, "initial_delay_ms": 0, "max_delay_ms": 0, "backoff_multiplier": 1.0}
                },
                "2": {
                    "id": 2,
                    "name": "second",
                    "payload": {},
                    "depends_on": [1],
                    "rollback_task": null,
                    "retry_config": {"max_attempts": 1, "initial_delay_ms": 0, "max_delay_ms": 0, "backoff_multiplier": 1.0}
                },
                "3": {
                    "id": 3,
                    "name": "third",
                    "payload": {},
                    "depends_on": [2],
                    "rollback_task": null,
                    "retry_config": {"max_attempts": 1, "initial_delay_ms": 0, "max_delay_ms": 0, "backoff_multiplier": 1.0}
                }
            }
        }"#;

        let model: DagModel = serde_json::from_str(json).unwrap();

        // Verify dependency chain
        let second = model.tasks.get(&2).unwrap();
        assert!(second.depends_on.contains(&1));

        let third = model.tasks.get(&3).unwrap();
        assert!(third.depends_on.contains(&2));
    }

    #[test]
    fn test_topological_order() {
        let json = r#"{
            "name": "ordered_dag",
            "version": "1.0",
            "max_attempts": 1,
            "tasks": {
                "1": {"id": 1, "name": "a", "payload": {}, "depends_on": [], "rollback_task": null, "retry_config": {"max_attempts": 1, "initial_delay_ms": 0, "max_delay_ms": 0, "backoff_multiplier": 1.0}},
                "2": {"id": 2, "name": "b", "payload": {}, "depends_on": [1], "rollback_task": null, "retry_config": {"max_attempts": 1, "initial_delay_ms": 0, "max_delay_ms": 0, "backoff_multiplier": 1.0}},
                "3": {"id": 3, "name": "c", "payload": {}, "depends_on": [1], "rollback_task": null, "retry_config": {"max_attempts": 1, "initial_delay_ms": 0, "max_delay_ms": 0, "backoff_multiplier": 1.0}},
                "4": {"id": 4, "name": "d", "payload": {}, "depends_on": [2, 3], "rollback_task": null, "retry_config": {"max_attempts": 1, "initial_delay_ms": 0, "max_delay_ms": 0, "backoff_multiplier": 1.0}}
            }
        }"#;

        let model: DagModel = serde_json::from_str(json).unwrap();
        let order = model.topological_order();

        // 'a' must come before 'b', 'c', and 'd'
        let a_pos = order.iter().position(|&n| n == "a").unwrap();
        let b_pos = order.iter().position(|&n| n == "b").unwrap();
        let c_pos = order.iter().position(|&n| n == "c").unwrap();
        let d_pos = order.iter().position(|&n| n == "d").unwrap();

        assert!(a_pos < b_pos, "a must come before b");
        assert!(a_pos < c_pos, "a must come before c");
        assert!(b_pos < d_pos, "b must come before d");
        assert!(c_pos < d_pos, "c must come before d");
    }

    #[test]
    fn test_roundtrip_serialization() {
        // Create DAG
        #[dag(name = "roundtrip_test", version = "3.0", auto_register = false)]
        pub struct RoundtripDag {
            #[allow(dead_code)]
            pub value: String,
        }

        #[task(dag = RoundtripDag, idempotent = true)]
        pub async fn root(
            _ctx: &RoundtripDag,
            _events: EventSender,
        ) -> TaskResult<serde_json::Value> {
            Ok(json!({}))
        }

        #[task(dag = RoundtripDag, depends_on = [root], idempotent = true)]
        pub async fn child(
            _ctx: &RoundtripDag,
            _events: EventSender,
        ) -> TaskResult<serde_json::Value> {
            Ok(json!({}))
        }

        let dag = RoundtripDag {
            value: "test".into(),
        }
        .into_dag();

        // Convert to model
        let model = DagModel::from_dag(&dag);

        // Serialize to JSON
        let json = serde_json::to_string(&model).unwrap();

        // Deserialize back
        let restored: DagModel = serde_json::from_str(&json).unwrap();

        // Verify equality
        assert_eq!(model, restored);
    }
}

// =============================================================================
// Test 7.3: State Recovery Mid-Execution
// =============================================================================

mod state_recovery {
    use super::*;
    use std::collections::HashSet;

    /// Represents the execution state that can be persisted.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ExecutionState {
        pub dag_model: DagModel,
        pub completed_task_ids: HashSet<u64>,
        pub failed_task_id: Option<u64>,
        pub current_attempt: u32,
    }

    impl ExecutionState {
        /// Get tasks that are ready to run based on completed tasks.
        pub fn ready_task_ids(&self) -> Vec<u64> {
            self.dag_model
                .tasks
                .values()
                .filter(|t| !self.completed_task_ids.contains(&t.id))
                .filter(|t| {
                    t.depends_on
                        .iter()
                        .all(|d| self.completed_task_ids.contains(d))
                })
                .filter(|t| t.rollback_task.is_none()) // Exclude rollback tasks
                .map(|t| t.id)
                .collect()
        }

        /// Get rollback tasks for completed forward tasks.
        #[allow(dead_code)]
        pub fn rollback_task_ids(&self) -> Vec<u64> {
            self.dag_model
                .tasks
                .values()
                .filter(|t| {
                    t.rollback_task
                        .as_ref()
                        .map(|forward_name| {
                            // Check if the forward task was completed
                            self.dag_model.tasks.values().any(|ft| {
                                ft.name == *forward_name && self.completed_task_ids.contains(&ft.id)
                            })
                        })
                        .unwrap_or(false)
                })
                .map(|t| t.id)
                .collect()
        }
    }

    #[dag(name = "recovery_test", version = "1.0", auto_register = false)]
    pub struct RecoveryDag {
        #[allow(dead_code)]
        pub value: String,
    }

    #[task(dag = RecoveryDag, idempotent = true)]
    pub async fn step_1(_ctx: &RecoveryDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({}))
    }

    #[task(dag = RecoveryDag, depends_on = [step_1], idempotent = true)]
    pub async fn step_2(_ctx: &RecoveryDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({}))
    }

    #[task(dag = RecoveryDag, depends_on = [step_2], idempotent = true)]
    pub async fn step_3(_ctx: &RecoveryDag, _events: EventSender) -> TaskResult<serde_json::Value> {
        Ok(json!({}))
    }

    #[test]
    fn test_execution_state_serializes() {
        let dag = RecoveryDag {
            value: "test".into(),
        }
        .into_dag();

        let model = DagModel::from_dag(&dag);
        let step1_id = model
            .tasks
            .values()
            .find(|t| t.name == "step_1")
            .unwrap()
            .id;

        let state = ExecutionState {
            dag_model: model,
            completed_task_ids: [step1_id].into_iter().collect(),
            failed_task_id: None,
            current_attempt: 1,
        };

        let json = serde_json::to_string(&state).expect("Should serialize");
        let restored: ExecutionState = serde_json::from_str(&json).expect("Should deserialize");

        assert_eq!(restored.completed_task_ids.len(), 1);
        assert!(restored.completed_task_ids.contains(&step1_id));
    }

    #[test]
    fn test_ready_tasks_after_partial_completion() {
        let dag = RecoveryDag {
            value: "test".into(),
        }
        .into_dag();

        let model = DagModel::from_dag(&dag);
        let step1_id = model
            .tasks
            .values()
            .find(|t| t.name == "step_1")
            .unwrap()
            .id;

        let state = ExecutionState {
            dag_model: model,
            completed_task_ids: [step1_id].into_iter().collect(),
            failed_task_id: None,
            current_attempt: 1,
        };

        let ready = state.ready_task_ids();
        assert_eq!(ready.len(), 1);

        // The ready task should be step_2
        let ready_task = state.dag_model.tasks.get(&ready[0]).unwrap();
        assert_eq!(ready_task.name, "step_2");
    }

    #[test]
    fn test_recovery_from_mid_execution() {
        let dag = RecoveryDag {
            value: "test".into(),
        }
        .into_dag();

        let model = DagModel::from_dag(&dag);
        let step1_id = model
            .tasks
            .values()
            .find(|t| t.name == "step_1")
            .unwrap()
            .id;
        let step2_id = model
            .tasks
            .values()
            .find(|t| t.name == "step_2")
            .unwrap()
            .id;

        // Simulate: step_1 and step_2 completed, step_3 failed
        let state = ExecutionState {
            dag_model: model,
            completed_task_ids: [step1_id, step2_id].into_iter().collect(),
            failed_task_id: Some(step2_id + 1), // step_3
            current_attempt: 1,
        };

        // Serialize and restore (simulating process restart)
        let json = serde_json::to_string(&state).unwrap();
        let restored: ExecutionState = serde_json::from_str(&json).unwrap();

        // After recovery, step_3 should be ready (if we retry)
        let ready = restored.ready_task_ids();
        let ready_task = restored.dag_model.tasks.get(&ready[0]).unwrap();
        assert_eq!(ready_task.name, "step_3");
    }
}

// =============================================================================
// Test 7.4: Version Compatibility Check
// =============================================================================

mod version_compatibility {
    use super::*;

    #[test]
    fn test_same_version_is_compatible() {
        let model = DagModel {
            name: "test".into(),
            version: "1.0.0".into(),
            max_attempts: 1,
            tasks: HashMap::new(),
        };

        assert!(model.is_version_compatible("1.0.0"));
    }

    #[test]
    fn test_minor_version_is_compatible() {
        let model = DagModel {
            name: "test".into(),
            version: "1.0.0".into(),
            max_attempts: 1,
            tasks: HashMap::new(),
        };

        // Minor version changes are compatible
        assert!(model.is_version_compatible("1.1.0"));
        assert!(model.is_version_compatible("1.2.5"));
        assert!(model.is_version_compatible("1.99.99"));
    }

    #[test]
    fn test_patch_version_is_compatible() {
        let model = DagModel {
            name: "test".into(),
            version: "1.2.0".into(),
            max_attempts: 1,
            tasks: HashMap::new(),
        };

        // Patch version changes are compatible
        assert!(model.is_version_compatible("1.2.1"));
        assert!(model.is_version_compatible("1.2.99"));
        assert!(model.is_version_compatible("1.0.0")); // Same major
    }

    #[test]
    fn test_major_version_is_incompatible() {
        let model = DagModel {
            name: "test".into(),
            version: "1.0.0".into(),
            max_attempts: 1,
            tasks: HashMap::new(),
        };

        // Major version changes are incompatible
        assert!(!model.is_version_compatible("2.0.0"));
        assert!(!model.is_version_compatible("3.0.0"));
        assert!(!model.is_version_compatible("0.9.0")); // v0 != v1
    }

    #[test]
    fn test_version_parsing_short_forms() {
        // Version "1.0" should be compatible with "1.x.x"
        let model = DagModel {
            name: "test".into(),
            version: "1.0".into(),
            max_attempts: 1,
            tasks: HashMap::new(),
        };

        assert!(model.is_version_compatible("1.0.0"));
        assert!(model.is_version_compatible("1.5.0"));
        assert!(!model.is_version_compatible("2.0.0"));
    }

    #[test]
    fn test_version_parsing_single_digit() {
        // Version "2" should be compatible with "2.x.x"
        let model = DagModel {
            name: "test".into(),
            version: "2".into(),
            max_attempts: 1,
            tasks: HashMap::new(),
        };

        assert!(model.is_version_compatible("2"));
        assert!(model.is_version_compatible("2.0"));
        assert!(model.is_version_compatible("2.0.0"));
        assert!(model.is_version_compatible("2.5.3"));
        assert!(!model.is_version_compatible("1.0.0"));
        assert!(!model.is_version_compatible("3.0.0"));
    }

    #[test]
    fn test_version_preserved_through_serialization() {
        #[dag(name = "versioned", version = "2.5", auto_register = false)]
        pub struct VersionedDag {
            #[allow(dead_code)]
            pub value: String,
        }

        #[task(dag = VersionedDag, idempotent = true)]
        pub async fn task(
            _ctx: &VersionedDag,
            _events: EventSender,
        ) -> TaskResult<serde_json::Value> {
            Ok(json!({}))
        }

        let dag = VersionedDag {
            value: "test".into(),
        }
        .into_dag();

        let model = DagModel::from_dag(&dag);
        let json = serde_json::to_string(&model).unwrap();
        let restored: DagModel = serde_json::from_str(&json).unwrap();

        // Same major version (2.x) is compatible
        assert!(restored.is_version_compatible("2.5"));
        assert!(restored.is_version_compatible("2.0"));
        assert!(restored.is_version_compatible("2.9"));

        // Different major version is incompatible
        assert!(!restored.is_version_compatible("1.5"));
        assert!(!restored.is_version_compatible("3.0"));
    }

    #[test]
    fn test_dag_version_from_macro() {
        #[dag(name = "version_test", version = "3.2", auto_register = false)]
        pub struct VersionTestDag {
            #[allow(dead_code)]
            pub value: String,
        }

        #[task(dag = VersionTestDag, idempotent = true)]
        pub async fn task(
            _ctx: &VersionTestDag,
            _events: EventSender,
        ) -> TaskResult<serde_json::Value> {
            Ok(json!({}))
        }

        let dag = VersionTestDag {
            value: "test".into(),
        }
        .into_dag();

        assert_eq!(dag.version, "3.2");
    }
}
