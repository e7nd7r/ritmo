//! DAG (Directed Acyclic Graph) data structures.
//!
//! This module provides the core `Dag` and `Task` types used by the executor.

use std::collections::{HashMap, HashSet};

use futures::future::BoxFuture;

use crate::{EventSender, RetryConfig, TaskId, TaskResult};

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
}
