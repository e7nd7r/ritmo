//! DAG (Directed Acyclic Graph) data structures.
//!
//! This module provides the core `Dag` and `Task` types used by the executor.
//!
//! # Snapshot Testing
//!
//! The module includes infrastructure for task graph snapshot testing via
//! [`Dag::task_graph()`] and the [`TaskGraph`]/[`TaskNode`] types. This enables
//! CI to detect when a minor version change inadvertently modifies the task
//! graph structure.
//!
//! ```ignore
//! use insta::assert_yaml_snapshot;
//!
//! let dag = ProvisionDag::new().into_dag();
//! assert_yaml_snapshot!("provision_v1", dag.task_graph());
//! ```

use std::collections::{BTreeMap, HashMap, HashSet};

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::{EventSender, RetryConfig, TaskId, TaskResult};

// ============================================================================
// Task Graph Snapshot Types
// ============================================================================

/// Serializable representation of a DAG's task graph structure.
///
/// This type captures the essential structure of a DAG for snapshot testing:
/// - DAG metadata (name, version)
/// - Task names and their dependencies
/// - Rollback associations
///
/// The structure is deterministic (sorted by task name) to ensure consistent
/// snapshots across test runs.
///
/// # Example
///
/// ```ignore
/// let dag = MyDag::new().into_dag();
/// let graph = dag.task_graph();
///
/// // Use with insta for snapshot testing
/// insta::assert_yaml_snapshot!("my_dag_v1", graph);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskGraph {
    /// Name of the DAG.
    pub dag_name: String,
    /// Version of the DAG.
    pub dag_version: String,
    /// Tasks in the graph, sorted by name for deterministic output.
    pub tasks: Vec<TaskNode>,
}

/// A single task node in the task graph.
///
/// Contains the task's identity and relationships but not runtime details
/// like payloads or executors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskNode {
    /// Task name (unique within the DAG).
    pub name: String,
    /// Names of tasks this task depends on (sorted).
    pub depends_on: Vec<String>,
    /// If this is a rollback task, the name of the forward task.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rollback_for: Option<String>,
}

impl TaskGraph {
    /// Check if the task graph is empty.
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Get the number of tasks in the graph.
    pub fn task_count(&self) -> usize {
        self.tasks.len()
    }

    /// Get a task by name.
    pub fn get_task(&self, name: &str) -> Option<&TaskNode> {
        self.tasks.iter().find(|t| t.name == name)
    }

    /// Get all forward (non-rollback) tasks.
    pub fn forward_tasks(&self) -> Vec<&TaskNode> {
        self.tasks
            .iter()
            .filter(|t| t.rollback_for.is_none())
            .collect()
    }

    /// Get all rollback tasks.
    pub fn rollback_tasks(&self) -> Vec<&TaskNode> {
        self.tasks
            .iter()
            .filter(|t| t.rollback_for.is_some())
            .collect()
    }
}

/// Type alias for task executor functions.
pub type TaskExecutor =
    Box<dyn Fn(EventSender) -> BoxFuture<'static, TaskResult> + Send + Sync + 'static>;

/// A task in a DAG.
pub struct Task {
    /// Unique identifier for this task.
    pub id: TaskId,

    /// Human-readable name for logs and debugging.
    pub name: String,

    /// Initial payload sent with TaskStarted event.
    pub payload: serde_json::Value,

    /// Task IDs this task depends on.
    pub depends_on: Vec<TaskId>,

    /// Retry configuration for this task.
    pub retry_config: RetryConfig,

    /// If this is a rollback task, the name of the forward task.
    pub rollback_for: Option<String>,

    /// The executor function.
    executor: TaskExecutor,
}

impl Task {
    /// Create a new task.
    pub fn new<F>(
        name: impl Into<String>,
        payload: serde_json::Value,
        retry_config: RetryConfig,
        rollback_for: Option<&'static str>,
        executor: F,
    ) -> Self
    where
        F: Fn(EventSender) -> BoxFuture<'static, TaskResult> + Send + Sync + 'static,
    {
        Self {
            id: TaskId(0), // Will be set when added to DAG
            name: name.into(),
            payload,
            depends_on: Vec::new(),
            retry_config,
            rollback_for: rollback_for.map(String::from),
            executor: Box::new(executor),
        }
    }

    /// Execute this task with the given event sender.
    pub fn execute(&self, events: EventSender) -> BoxFuture<'static, TaskResult> {
        (self.executor)(events)
    }
}

/// A DAG (Directed Acyclic Graph) of tasks.
pub struct Dag {
    /// Name of the DAG.
    pub name: String,

    /// Version string for recovery compatibility.
    pub version: String,

    /// All tasks in the DAG, keyed by ID.
    pub tasks: HashMap<TaskId, Task>,

    /// Maximum retry attempts for the entire DAG.
    pub max_attempts: u32,

    /// Whether the DAG is idempotent (safe to re-run).
    pub is_idempotent: bool,

    /// Counter for generating unique task IDs.
    next_task_id: u64,
}

impl Dag {
    /// Create a new DAG with the given name.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            version: String::new(),
            tasks: HashMap::new(),
            max_attempts: 1,
            is_idempotent: false,
            next_task_id: 1,
        }
    }

    /// Set the DAG version.
    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    /// Mark the DAG as idempotent.
    pub fn idempotent(mut self) -> Self {
        self.is_idempotent = true;
        self
    }

    /// Set maximum retry attempts for the DAG.
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    /// Add a task to the DAG and return its ID.
    pub fn add_task(&mut self, mut task: Task) -> TaskId {
        let id = TaskId(self.next_task_id);
        self.next_task_id += 1;
        task.id = id;
        self.tasks.insert(id, task);
        id
    }

    /// Add a dependency: `task_id` depends on `depends_on_id`.
    pub fn add_dependency(&mut self, task_id: TaskId, depends_on_id: TaskId) {
        if let Some(task) = self.tasks.get_mut(&task_id) {
            if !task.depends_on.contains(&depends_on_id) {
                task.depends_on.push(depends_on_id);
            }
        }
    }

    /// Get the number of tasks in the DAG.
    pub fn task_count(&self) -> usize {
        self.tasks.len()
    }

    /// Get tasks that are ready to run (all dependencies completed).
    pub fn ready_tasks(&self, completed: &HashSet<TaskId>) -> Vec<&Task> {
        self.tasks
            .values()
            .filter(|t| !completed.contains(&t.id))
            .filter(|t| t.depends_on.iter().all(|dep| completed.contains(dep)))
            .collect()
    }

    /// Validate the DAG structure.
    ///
    /// Returns an error if:
    /// - The DAG has no tasks
    /// - There are circular dependencies
    /// - Retry is configured without idempotency or rollback tasks
    pub fn validate(&self) -> Result<(), DagValidationError> {
        if self.tasks.is_empty() {
            return Err(DagValidationError::EmptyDag);
        }

        // Check for cycles using DFS
        let mut visited = HashSet::new();
        let mut rec_stack = HashSet::new();

        for task_id in self.tasks.keys() {
            if self.has_cycle(*task_id, &mut visited, &mut rec_stack) {
                return Err(DagValidationError::CyclicDependency);
            }
        }

        // Check retry configuration
        if self.max_attempts > 1 && !self.is_idempotent && !self.has_rollback_tasks() {
            return Err(DagValidationError::RetryWithoutSafety);
        }

        Ok(())
    }

    fn has_cycle(
        &self,
        task_id: TaskId,
        visited: &mut HashSet<TaskId>,
        rec_stack: &mut HashSet<TaskId>,
    ) -> bool {
        if rec_stack.contains(&task_id) {
            return true;
        }
        if visited.contains(&task_id) {
            return false;
        }

        visited.insert(task_id);
        rec_stack.insert(task_id);

        if let Some(task) = self.tasks.get(&task_id) {
            for dep_id in &task.depends_on {
                if self.has_cycle(*dep_id, visited, rec_stack) {
                    return true;
                }
            }
        }

        rec_stack.remove(&task_id);
        false
    }

    fn has_rollback_tasks(&self) -> bool {
        self.tasks.values().any(|t| t.rollback_for.is_some())
    }

    // ========================================================================
    // Snapshot Testing
    // ========================================================================

    /// Extract the task graph structure for snapshot testing.
    ///
    /// Returns a serializable [`TaskGraph`] that captures:
    /// - DAG name and version
    /// - Task names and their dependencies
    /// - Rollback associations
    ///
    /// The output is deterministic (sorted by task name) to ensure consistent
    /// snapshots across test runs.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use insta::assert_yaml_snapshot;
    ///
    /// let dag = ProvisionDag::new().into_dag();
    /// assert_yaml_snapshot!("provision_v1", dag.task_graph());
    /// ```
    ///
    /// # Use Case: Version Compatibility
    ///
    /// Snapshot tests help ensure that minor version updates don't accidentally
    /// change the task graph structure:
    ///
    /// ```ignore
    /// // In tests/snapshots/provision_dag.rs
    /// #[test]
    /// fn provision_v1_task_graph() {
    ///     let dag = ProvisionDag { tenant_id: "test".into() }.into_dag();
    ///     insta::assert_yaml_snapshot!("provision_v1", dag.task_graph());
    /// }
    /// ```
    ///
    /// If a code change modifies the task graph, the test fails and the
    /// developer must explicitly acknowledge the change with `cargo insta review`.
    pub fn task_graph(&self) -> TaskGraph {
        // Build a map from TaskId to task name for dependency resolution
        let id_to_name: BTreeMap<TaskId, &str> = self
            .tasks
            .iter()
            .map(|(id, task)| (*id, task.name.as_str()))
            .collect();

        // Build task nodes sorted by name for deterministic output
        let mut tasks: Vec<TaskNode> = self
            .tasks
            .values()
            .map(|task| {
                // Resolve dependency IDs to names and sort
                let mut depends_on: Vec<String> = task
                    .depends_on
                    .iter()
                    .filter_map(|dep_id| id_to_name.get(dep_id).map(|s| s.to_string()))
                    .collect();
                depends_on.sort();

                TaskNode {
                    name: task.name.clone(),
                    depends_on,
                    rollback_for: task.rollback_for.clone(),
                }
            })
            .collect();

        // Sort tasks by name for deterministic output
        tasks.sort_by(|a, b| a.name.cmp(&b.name));

        TaskGraph {
            dag_name: self.name.clone(),
            dag_version: self.version.clone(),
            tasks,
        }
    }
}

/// Errors from DAG validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagValidationError {
    /// The DAG has no tasks.
    EmptyDag,
    /// The DAG has circular dependencies.
    CyclicDependency,
    /// Retry is configured but DAG is not idempotent and has no rollback tasks.
    RetryWithoutSafety,
}

impl std::fmt::Display for DagValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DagValidationError::EmptyDag => write!(f, "DAG has no tasks"),
            DagValidationError::CyclicDependency => write!(f, "DAG has circular dependencies"),
            DagValidationError::RetryWithoutSafety => {
                write!(f, "DAG retry requires idempotent=true or rollback tasks")
            }
        }
    }
}

impl std::error::Error for DagValidationError {}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dummy_executor(_events: EventSender) -> BoxFuture<'static, TaskResult> {
        Box::pin(async { Ok(json!({})) })
    }

    #[test]
    fn test_dag_new() {
        let dag = Dag::new("test_dag");
        assert_eq!(dag.name, "test_dag");
        assert_eq!(dag.task_count(), 0);
    }

    #[test]
    fn test_dag_with_version() {
        let dag = Dag::new("test").with_version("1.0");
        assert_eq!(dag.version, "1.0");
    }

    #[test]
    fn test_dag_add_task() {
        let mut dag = Dag::new("test");
        let task = Task::new(
            "task1",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let id = dag.add_task(task);

        assert_eq!(dag.task_count(), 1);
        assert!(dag.tasks.contains_key(&id));
    }

    #[test]
    fn test_dag_add_dependency() {
        let mut dag = Dag::new("test");
        let task1 = Task::new(
            "task1",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let task2 = Task::new(
            "task2",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );

        let id1 = dag.add_task(task1);
        let id2 = dag.add_task(task2);

        dag.add_dependency(id2, id1);

        assert!(dag.tasks[&id2].depends_on.contains(&id1));
    }

    #[test]
    fn test_dag_ready_tasks() {
        let mut dag = Dag::new("test");
        let task1 = Task::new(
            "task1",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let task2 = Task::new(
            "task2",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );

        let id1 = dag.add_task(task1);
        let id2 = dag.add_task(task2);

        dag.add_dependency(id2, id1);

        let completed = HashSet::new();
        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].name, "task1");

        let mut completed = HashSet::new();
        completed.insert(id1);
        let ready = dag.ready_tasks(&completed);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].name, "task2");
    }

    #[test]
    fn test_dag_validate_empty() {
        let dag = Dag::new("empty");
        assert_eq!(dag.validate(), Err(DagValidationError::EmptyDag));
    }

    #[test]
    fn test_dag_validate_cycle() {
        let mut dag = Dag::new("cyclic");
        let task1 = Task::new(
            "task1",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let task2 = Task::new(
            "task2",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );

        let id1 = dag.add_task(task1);
        let id2 = dag.add_task(task2);

        dag.add_dependency(id1, id2);
        dag.add_dependency(id2, id1);

        assert_eq!(dag.validate(), Err(DagValidationError::CyclicDependency));
    }

    #[test]
    fn test_dag_validate_retry_without_safety() {
        let mut dag = Dag::new("retry_unsafe").with_max_attempts(3);
        let task = Task::new(
            "task1",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        dag.add_task(task);

        assert_eq!(dag.validate(), Err(DagValidationError::RetryWithoutSafety));
    }

    #[test]
    fn test_dag_validate_retry_with_idempotent() {
        let mut dag = Dag::new("retry_safe").with_max_attempts(3).idempotent();
        let task = Task::new(
            "task1",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        dag.add_task(task);

        assert!(dag.validate().is_ok());
    }

    #[test]
    fn test_dag_validate_retry_with_rollback() {
        let mut dag = Dag::new("retry_rollback").with_max_attempts(3);
        let task1 = Task::new(
            "task1",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let task2 = Task::new(
            "rollback_task1",
            json!({}),
            RetryConfig::default(),
            Some("task1"),
            dummy_executor,
        );
        dag.add_task(task1);
        dag.add_task(task2);

        assert!(dag.validate().is_ok());
    }

    // ========================================================================
    // Task Graph Snapshot Tests
    // ========================================================================

    #[test]
    fn test_task_graph_empty() {
        let dag = Dag::new("empty").with_version("1.0");
        let graph = dag.task_graph();

        assert_eq!(graph.dag_name, "empty");
        assert_eq!(graph.dag_version, "1.0");
        assert!(graph.is_empty());
        assert_eq!(graph.task_count(), 0);
    }

    #[test]
    fn test_task_graph_single_task() {
        let mut dag = Dag::new("single").with_version("1.0");
        let task = Task::new(
            "task_a",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        dag.add_task(task);

        let graph = dag.task_graph();

        assert_eq!(graph.task_count(), 1);
        let task_node = graph.get_task("task_a").unwrap();
        assert_eq!(task_node.name, "task_a");
        assert!(task_node.depends_on.is_empty());
        assert!(task_node.rollback_for.is_none());
    }

    #[test]
    fn test_task_graph_with_dependencies() {
        let mut dag = Dag::new("deps").with_version("1.0");

        let task_a = Task::new(
            "task_a",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let task_b = Task::new(
            "task_b",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let task_c = Task::new(
            "task_c",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        let id_c = dag.add_task(task_c);

        // B depends on A, C depends on A and B
        dag.add_dependency(id_b, id_a);
        dag.add_dependency(id_c, id_a);
        dag.add_dependency(id_c, id_b);

        let graph = dag.task_graph();

        assert_eq!(graph.task_count(), 3);

        // Task A has no dependencies
        let node_a = graph.get_task("task_a").unwrap();
        assert!(node_a.depends_on.is_empty());

        // Task B depends on A
        let node_b = graph.get_task("task_b").unwrap();
        assert_eq!(node_b.depends_on, vec!["task_a"]);

        // Task C depends on A and B (sorted)
        let node_c = graph.get_task("task_c").unwrap();
        assert_eq!(node_c.depends_on, vec!["task_a", "task_b"]);
    }

    #[test]
    fn test_task_graph_with_rollback() {
        let mut dag = Dag::new("rollback").with_version("2.0");

        let task_a = Task::new(
            "create_db",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let rollback_a = Task::new(
            "delete_db",
            json!({}),
            RetryConfig::default(),
            Some("create_db"),
            dummy_executor,
        );

        dag.add_task(task_a);
        dag.add_task(rollback_a);

        let graph = dag.task_graph();

        assert_eq!(graph.forward_tasks().len(), 1);
        assert_eq!(graph.rollback_tasks().len(), 1);

        let rollback_node = graph.get_task("delete_db").unwrap();
        assert_eq!(rollback_node.rollback_for, Some("create_db".to_string()));
    }

    #[test]
    fn test_task_graph_deterministic_order() {
        // Add tasks in non-alphabetical order, verify output is sorted
        let mut dag = Dag::new("order").with_version("1.0");

        let task_z = Task::new(
            "z_task",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let task_a = Task::new(
            "a_task",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let task_m = Task::new(
            "m_task",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );

        dag.add_task(task_z);
        dag.add_task(task_a);
        dag.add_task(task_m);

        let graph = dag.task_graph();

        // Tasks should be sorted alphabetically
        let names: Vec<&str> = graph.tasks.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(names, vec!["a_task", "m_task", "z_task"]);
    }

    #[test]
    fn test_task_graph_serialization() {
        let mut dag = Dag::new("serialize").with_version("1.5");

        let task_a = Task::new(
            "create",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );
        let task_b = Task::new(
            "configure",
            json!({}),
            RetryConfig::default(),
            None,
            dummy_executor,
        );

        let id_a = dag.add_task(task_a);
        let id_b = dag.add_task(task_b);
        dag.add_dependency(id_b, id_a);

        let graph = dag.task_graph();

        // Verify it serializes to YAML without panicking
        let yaml = serde_yaml::to_string(&graph).unwrap();
        assert!(yaml.contains("dag_name: serialize"));
        assert!(yaml.contains("dag_version: '1.5'"));
        assert!(yaml.contains("name: create"));
        assert!(yaml.contains("name: configure"));

        // Verify roundtrip
        let parsed: TaskGraph = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(parsed, graph);
    }

    #[test]
    fn test_task_node_methods() {
        let graph = TaskGraph {
            dag_name: "test".to_string(),
            dag_version: "1.0".to_string(),
            tasks: vec![
                TaskNode {
                    name: "forward".to_string(),
                    depends_on: vec![],
                    rollback_for: None,
                },
                TaskNode {
                    name: "rollback".to_string(),
                    depends_on: vec![],
                    rollback_for: Some("forward".to_string()),
                },
            ],
        };

        assert!(!graph.is_empty());
        assert_eq!(graph.task_count(), 2);
        assert!(graph.get_task("forward").is_some());
        assert!(graph.get_task("nonexistent").is_none());
        assert_eq!(graph.forward_tasks().len(), 1);
        assert_eq!(graph.rollback_tasks().len(), 1);
    }
}
