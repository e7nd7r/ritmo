//! DAG (Directed Acyclic Graph) data structures.
//!
//! This module provides the core `Dag` and `TaskDefinition` types used by the executor.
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

use std::any::Any;
use std::sync::Arc;

use crate::{ExecutionContext, OutputSchema, RetryConfig, TaskFactoryFn, TaskId, TaskResult};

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
    /// The rollback task for this forward task (if any).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rollback_task: Option<String>,
    /// Whether this task is idempotent.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_idempotent: bool,
    /// Whether this task is a rollback task.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_rollback: bool,
    /// Whether this task should always re-run on resume.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub always_rerun: bool,
    /// Whether to run rollback before retrying this task.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rollback_on_retry: bool,
    /// Output schema for validating task results on resume.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<OutputSchema>,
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

    /// Get all forward tasks (tasks that have rollback tasks).
    pub fn forward_tasks(&self) -> Vec<&TaskNode> {
        self.tasks
            .iter()
            .filter(|t| t.rollback_task.is_some())
            .collect()
    }

    /// Get all idempotent tasks.
    pub fn idempotent_tasks(&self) -> Vec<&TaskNode> {
        self.tasks.iter().filter(|t| t.is_idempotent).collect()
    }
}

// ============================================================================
// TaskDefinition
// ============================================================================

/// A task definition in a DAG.
///
/// Holds the factory function directly and uses [`ExecutionContext`]
/// for runtime information, enabling full cancellation support.
///
/// # Example
///
/// ```ignore
/// let task_def = TaskDefinition::new(
///     "create_database",
///     dag_context,
///     json!({}),              // payload
///     RetryConfig::default(),
///     None,                   // rollback_task
///     factory_fn,
/// );
///
/// // Worker creates ExecutionContext with real values
/// let ctx = ExecutionContext { ... };
///
/// // Execute the task
/// let result = task_def.execute(ctx).await;
/// ```
pub struct TaskDefinition {
    /// Unique identifier for this task.
    pub id: TaskId,

    /// Human-readable name for logs and debugging.
    pub name: String,

    /// The DAG context (type-erased).
    ///
    /// This is the user-defined DAG struct, stored as `Arc<dyn Any>` to allow
    /// storage in the DAG without generics.
    pub dag_context: Arc<dyn Any + Send + Sync>,

    /// Initial payload sent with TaskStarted event.
    pub payload: serde_json::Value,

    /// Task IDs this task depends on.
    pub depends_on: Vec<TaskId>,

    /// Retry configuration for this task.
    pub retry_config: RetryConfig,

    /// The rollback task for this forward task.
    pub rollback_task: Option<String>,

    /// Output schema for validating task results on resume.
    pub output_schema: Option<OutputSchema>,

    /// Input schema for validating task inputs on resume.
    pub input_schema: Option<OutputSchema>,

    /// Whether this task is idempotent (can be safely re-run).
    pub is_idempotent: bool,

    /// Whether this task is a rollback task.
    pub is_rollback: bool,

    /// Whether this task should always re-run on resume.
    pub always_rerun: bool,

    /// Whether to run rollback before retrying this task.
    pub rollback_on_retry: bool,

    /// Task timeout in seconds.
    ///
    /// If `Some`, this is the task-specific timeout. If `None`, the system
    /// default timeout (5 minutes) is used. The Scheduler reads this when
    /// creating `TaskAssignment` events, and the Worker enforces it.
    pub timeout_secs: Option<u64>,

    /// The factory function that creates the task's future.
    ///
    /// Takes [`ExecutionContext`] and the DAG context, returns a future
    /// that produces the task result.
    factory: TaskFactoryFn,
}

impl TaskDefinition {
    /// Create a new task definition.
    pub fn new(
        name: impl Into<String>,
        dag_context: Arc<dyn Any + Send + Sync>,
        payload: serde_json::Value,
        retry_config: RetryConfig,
        rollback_task: Option<&'static str>,
        factory: TaskFactoryFn,
    ) -> Self {
        Self {
            id: TaskId(0), // Will be set when added to DAG
            name: name.into(),
            dag_context,
            payload,
            depends_on: Vec::new(),
            retry_config,
            rollback_task: rollback_task.map(String::from),
            output_schema: None,
            input_schema: None,
            is_idempotent: false,
            is_rollback: false,
            always_rerun: false,
            rollback_on_retry: false,
            timeout_secs: None,
            factory,
        }
    }

    /// Set the output schema for this task.
    pub fn with_output_schema(mut self, schema: Option<OutputSchema>) -> Self {
        self.output_schema = schema;
        self
    }

    /// Set the input schema for this task.
    pub fn with_input_schema(mut self, schema: Option<OutputSchema>) -> Self {
        self.input_schema = schema;
        self
    }

    /// Set whether this task is idempotent.
    pub fn with_idempotent(mut self, is_idempotent: bool) -> Self {
        self.is_idempotent = is_idempotent;
        self
    }

    /// Set whether this task is a rollback task.
    pub fn with_rollback(mut self, is_rollback: bool) -> Self {
        self.is_rollback = is_rollback;
        self
    }

    /// Set whether this task should always re-run on resume.
    pub fn with_always_rerun(mut self, always_rerun: bool) -> Self {
        self.always_rerun = always_rerun;
        self
    }

    /// Set whether to run rollback before retrying this task.
    pub fn with_rollback_on_retry(mut self, rollback_on_retry: bool) -> Self {
        self.rollback_on_retry = rollback_on_retry;
        self
    }

    /// Set the task timeout in seconds.
    pub fn with_timeout_secs(mut self, timeout_secs: Option<u64>) -> Self {
        self.timeout_secs = timeout_secs;
        self
    }

    /// Execute this task with the given execution context.
    ///
    /// This is called by the Worker when ready to execute. The Worker provides
    /// the [`ExecutionContext`] with all runtime information:
    /// - Execution ID and attempt number
    /// - Event sender for messages
    /// - Assembled input from dependencies
    /// - Cancellation token
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Worker creates context with real values
    /// let ctx = ExecutionContext {
    ///     execution_id,
    ///     input: assembled_input,  // Real dependency outputs!
    ///     cancellation_token,
    ///     ...
    /// };
    ///
    /// // Execute the task
    /// let result = task_def.execute(ctx).await;
    /// ```
    pub fn execute(
        &self,
        ctx: ExecutionContext,
    ) -> BoxFuture<'static, TaskResult<serde_json::Value>> {
        (self.factory)(ctx, Arc::clone(&self.dag_context))
    }
}

/// A DAG (Directed Acyclic Graph) of tasks.
pub struct Dag {
    /// Name of the DAG.
    pub name: String,

    /// Version string for recovery compatibility.
    pub version: String,

    /// All tasks in the DAG, keyed by ID.
    pub tasks: HashMap<TaskId, TaskDefinition>,

    /// Maximum retry attempts for the entire DAG.
    pub max_attempts: u32,

    /// Whether to automatically re-run tasks whose output schema has changed on resume.
    ///
    /// When `true`, during resume validation, tasks with completed results that don't
    /// match their current output schema will be reset to `Pending` and re-run.
    ///
    /// Default is `false` - schema mismatches cause validation errors.
    pub rerun_on_schema_mismatch: bool,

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
            rerun_on_schema_mismatch: false,
            next_task_id: 1,
        }
    }

    /// Set the DAG version.
    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    /// Set maximum retry attempts for the DAG.
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    /// Set whether to re-run tasks on schema mismatch during resume.
    pub fn with_rerun_on_schema_mismatch(mut self, rerun: bool) -> Self {
        self.rerun_on_schema_mismatch = rerun;
        self
    }

    /// Add a task to the DAG and return its ID.
    pub fn add_task(&mut self, mut task: TaskDefinition) -> TaskId {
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
    pub fn ready_tasks(&self, completed: &HashSet<TaskId>) -> Vec<&TaskDefinition> {
        self.tasks
            .values()
            .filter(|t| !completed.contains(&t.id))
            .filter(|t| t.depends_on.iter().all(|dep| completed.contains(dep)))
            .collect()
    }

    /// Get a task's ID by name.
    ///
    /// Returns `None` if no task with the given name exists.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let dag = my_dag.into_dag();
    /// let task_id = dag.task_id("create_database").expect("task not found");
    /// ```
    pub fn task_id(&self, name: &str) -> Option<TaskId> {
        self.tasks.values().find(|t| t.name == name).map(|t| t.id)
    }

    /// Get a task by name.
    ///
    /// Returns `None` if no task with the given name exists.
    pub fn task_by_name(&self, name: &str) -> Option<&TaskDefinition> {
        self.tasks.values().find(|t| t.name == name)
    }

    /// Validate the DAG structure.
    ///
    /// Returns an error if:
    /// - The DAG has no tasks
    /// - There are circular dependencies
    /// - A non-idempotent task lacks a rollback_task reference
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

        // Check that every non-idempotent task has a rollback_task set
        for task in self.tasks.values() {
            // Non-idempotent tasks must have a rollback task specified
            if !task.is_idempotent && task.rollback_task.is_none() {
                return Err(DagValidationError::TaskRequiresRollback {
                    task_name: task.name.clone(),
                });
            }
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
                    rollback_task: task.rollback_task.clone(),
                    is_idempotent: task.is_idempotent,
                    is_rollback: task.is_rollback,
                    always_rerun: task.always_rerun,
                    rollback_on_retry: task.rollback_on_retry,
                    output_schema: task.output_schema.clone(),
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
    /// A non-idempotent task does not have a rollback task specified.
    ///
    /// Non-idempotent tasks must have rollback tasks to enable safe re-runs
    /// during DAG recovery. Either mark the task as `idempotent = true` or
    /// specify a rollback task with `rollback = rollback_task_name`.
    TaskRequiresRollback {
        /// The name of the task that requires a rollback.
        task_name: String,
    },
}

impl std::fmt::Display for DagValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DagValidationError::EmptyDag => write!(f, "DAG has no tasks"),
            DagValidationError::CyclicDependency => write!(f, "DAG has circular dependencies"),
            DagValidationError::TaskRequiresRollback { task_name } => {
                write!(
                    f,
                    "non-idempotent task '{}' requires a rollback task (add `idempotent = true` or specify `rollback = my_rollback_task`)",
                    task_name
                )
            }
        }
    }
}

impl std::error::Error for DagValidationError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{dummy_factory, test_dag_context};
    use serde_json::json;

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
        let task = TaskDefinition::new(
            "task1",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let id = dag.add_task(task);

        assert_eq!(dag.task_count(), 1);
        assert!(dag.tasks.contains_key(&id));
    }

    #[test]
    fn test_dag_add_dependency() {
        let mut dag = Dag::new("test");
        let task1 = TaskDefinition::new(
            "task1",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task2 = TaskDefinition::new(
            "task2",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );

        let id1 = dag.add_task(task1);
        let id2 = dag.add_task(task2);

        dag.add_dependency(id2, id1);

        assert!(dag.tasks[&id2].depends_on.contains(&id1));
    }

    #[test]
    fn test_dag_ready_tasks() {
        let mut dag = Dag::new("test");
        let task1 = TaskDefinition::new(
            "task1",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task2 = TaskDefinition::new(
            "task2",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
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
        let task1 = TaskDefinition::new(
            "task1",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task2 = TaskDefinition::new(
            "task2",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );

        let id1 = dag.add_task(task1);
        let id2 = dag.add_task(task2);

        dag.add_dependency(id1, id2);
        dag.add_dependency(id2, id1);

        assert_eq!(dag.validate(), Err(DagValidationError::CyclicDependency));
    }

    // ========================================================================
    // Task-Level Idempotency Validation Tests (DES003-16)
    // ========================================================================

    #[test]
    fn test_dag_validate_non_idempotent_without_rollback_fails() {
        let mut dag = Dag::new("no_rollback");

        // Non-idempotent task without rollback should fail validation
        let task = TaskDefinition::new(
            "create_resource",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        dag.add_task(task);

        let result = dag.validate();
        assert!(matches!(
            result,
            Err(DagValidationError::TaskRequiresRollback { task_name }) if task_name == "create_resource"
        ));
    }

    #[test]
    fn test_dag_validate_idempotent_task_without_rollback_ok() {
        let mut dag = Dag::new("idempotent");

        // Idempotent task doesn't need rollback
        let task = TaskDefinition::new(
            "fetch_data",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);
        dag.add_task(task);

        assert!(dag.validate().is_ok());
    }

    #[test]
    fn test_dag_validate_non_idempotent_with_rollback_ok() {
        let mut dag = Dag::new("with_rollback");

        // Non-idempotent forward task with rollback_task specified
        let forward = TaskDefinition::new(
            "create_db",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            Some("delete_db"),
            dummy_factory,
        );
        // Rollback task (idempotent, no rollback needed for itself)
        let rollback = TaskDefinition::new(
            "delete_db",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);
        dag.add_task(forward);
        dag.add_task(rollback);

        assert!(dag.validate().is_ok());
    }

    #[test]
    fn test_dag_validate_rollback_task_is_idempotent() {
        let mut dag = Dag::new("rollback_idempotent");

        // Forward task with rollback
        let forward = TaskDefinition::new(
            "create_db",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            Some("delete_db"),
            dummy_factory,
        );
        // Rollback tasks should typically be idempotent (delete is usually idempotent)
        let rollback = TaskDefinition::new(
            "delete_db",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);
        dag.add_task(forward);
        dag.add_task(rollback);

        assert!(dag.validate().is_ok());
    }

    #[test]
    fn test_dag_validate_mixed_idempotency() {
        let mut dag = Dag::new("mixed");

        // Idempotent task (no rollback needed)
        let read_task = TaskDefinition::new(
            "read_config",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

        // Non-idempotent task with rollback
        let write_task = TaskDefinition::new(
            "write_data",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            Some("delete_data"),
            dummy_factory,
        );
        let rollback_write = TaskDefinition::new(
            "delete_data",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

        dag.add_task(read_task);
        dag.add_task(write_task);
        dag.add_task(rollback_write);

        assert!(dag.validate().is_ok());
    }

    #[test]
    fn test_dag_validate_missing_rollback_reports_first_task() {
        let mut dag = Dag::new("missing_multiple");

        // Multiple non-idempotent tasks without rollbacks
        // Validation should report an error for at least one of them
        let task1 = TaskDefinition::new(
            "task_a",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        let task2 = TaskDefinition::new(
            "task_b",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );
        dag.add_task(task1);
        dag.add_task(task2);

        let result = dag.validate();
        assert!(matches!(
            result,
            Err(DagValidationError::TaskRequiresRollback { .. })
        ));
    }

    #[test]
    fn test_task_with_idempotent_builder() {
        let task = TaskDefinition::new(
            "my_task",
            test_dag_context(),
            json!({"key": "value"}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

        assert!(task.is_idempotent);
    }

    #[test]
    fn test_task_default_not_idempotent() {
        let task = TaskDefinition::new(
            "my_task",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        );

        assert!(!task.is_idempotent);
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
        let task = TaskDefinition::new(
            "task_a",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);
        dag.add_task(task);

        let graph = dag.task_graph();

        assert_eq!(graph.task_count(), 1);
        let task_node = graph.get_task("task_a").unwrap();
        assert_eq!(task_node.name, "task_a");
        assert!(task_node.depends_on.is_empty());
        assert!(task_node.rollback_task.is_none());
        assert!(task_node.is_idempotent);
    }

    #[test]
    fn test_task_graph_with_dependencies() {
        let mut dag = Dag::new("deps").with_version("1.0");

        let task_a = TaskDefinition::new(
            "task_a",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);
        let task_b = TaskDefinition::new(
            "task_b",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);
        let task_c = TaskDefinition::new(
            "task_c",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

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

        // Forward task points to its rollback task
        let forward_task = TaskDefinition::new(
            "create_db",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            Some("delete_db"),
            dummy_factory,
        );
        // Rollback task is idempotent (no rollback needed for itself)
        let rollback_task = TaskDefinition::new(
            "delete_db",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

        dag.add_task(forward_task);
        dag.add_task(rollback_task);

        let graph = dag.task_graph();

        // forward_tasks() now returns tasks that have rollback_task set
        assert_eq!(graph.forward_tasks().len(), 1);
        assert_eq!(graph.idempotent_tasks().len(), 1);

        let forward_node = graph.get_task("create_db").unwrap();
        assert_eq!(forward_node.rollback_task, Some("delete_db".to_string()));
        assert!(!forward_node.is_idempotent);

        let rollback_node = graph.get_task("delete_db").unwrap();
        assert!(rollback_node.is_idempotent);
        assert!(rollback_node.rollback_task.is_none());
    }

    #[test]
    fn test_task_graph_deterministic_order() {
        // Add tasks in non-alphabetical order, verify output is sorted
        let mut dag = Dag::new("order").with_version("1.0");

        let task_z = TaskDefinition::new(
            "z_task",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);
        let task_a = TaskDefinition::new(
            "a_task",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);
        let task_m = TaskDefinition::new(
            "m_task",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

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

        let task_a = TaskDefinition::new(
            "create",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);
        let task_b = TaskDefinition::new(
            "configure",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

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
    fn test_task_graph_with_output_schema() {
        use crate::{SchemaField, SchemaType};
        use std::collections::BTreeMap;

        let mut dag = Dag::new("schema_test").with_version("1.0");

        // Create schema: { db_url: string, port: number, tags: [string], config?: object }
        let mut fields = BTreeMap::new();
        fields.insert(
            "db_url".to_string(),
            SchemaField::required(SchemaType::String),
        );
        fields.insert(
            "port".to_string(),
            SchemaField::required(SchemaType::Number),
        );
        fields.insert(
            "tags".to_string(),
            SchemaField::required(SchemaType::Array(Box::new(SchemaType::String))),
        );
        fields.insert(
            "config".to_string(),
            SchemaField::optional(SchemaType::AnyObject),
        );

        let schema = OutputSchema::new(SchemaType::Object(fields));

        let task_with_schema = TaskDefinition::new(
            "provision_db",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_output_schema(Some(schema.clone()))
        .with_idempotent(true);

        let task_without_schema = TaskDefinition::new(
            "cleanup",
            test_dag_context(),
            json!({}),
            RetryConfig::default(),
            None,
            dummy_factory,
        )
        .with_idempotent(true);

        dag.add_task(task_with_schema);
        dag.add_task(task_without_schema);

        let graph = dag.task_graph();

        // Verify task with schema has output_schema
        let provision_node = graph.get_task("provision_db").unwrap();
        assert!(provision_node.output_schema.is_some());
        assert_eq!(provision_node.output_schema.as_ref().unwrap(), &schema);

        // Verify task without schema has None
        let cleanup_node = graph.get_task("cleanup").unwrap();
        assert!(cleanup_node.output_schema.is_none());

        // Verify serialization includes output_schema
        let yaml = serde_yaml::to_string(&graph).unwrap();
        assert!(yaml.contains("output_schema:"));
        assert!(yaml.contains("db_url"));
        assert!(yaml.contains("port"));
        assert!(yaml.contains("tags"));
        assert!(yaml.contains("config"));

        // Verify roundtrip preserves schema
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
                    rollback_task: Some("rollback".to_string()),
                    is_idempotent: false,
                    is_rollback: false,
                    always_rerun: false,
                    rollback_on_retry: false,
                    output_schema: None,
                },
                TaskNode {
                    name: "rollback".to_string(),
                    depends_on: vec![],
                    rollback_task: None,
                    is_idempotent: true,
                    is_rollback: true,
                    always_rerun: false,
                    rollback_on_retry: false,
                    output_schema: None,
                },
            ],
        };

        assert!(!graph.is_empty());
        assert_eq!(graph.task_count(), 2);
        assert!(graph.get_task("forward").is_some());
        assert!(graph.get_task("nonexistent").is_none());
        // forward_tasks() returns tasks that have rollback_task set
        assert_eq!(graph.forward_tasks().len(), 1);
        // idempotent_tasks() returns tasks that are idempotent
        assert_eq!(graph.idempotent_tasks().len(), 1);
    }
}
