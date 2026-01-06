//! Orchestration logic for the Scheduler.
//!
//! This module contains the coordination and state management logic for DAG execution:
//! - Dependency resolution (determining which tasks are ready to run)
//! - State transitions (marking tasks as running/completed/failed)
//! - Retry and rollback coordination (DAG-level failure handling)
//!
//! Note: This module does NOT execute tasks - it only coordinates *what* should run.
//! Actual task execution is handled by Executor implementations (threads, k8s, etc.).

mod initialization;
mod resolution;
mod state_updates;
mod validation;

// Input assembly, retry, and rollback modules
mod input;
mod retry;
mod rollback;

// Re-export from initialization
pub use initialization::{
    initialize_execution, initialize_execution_with_id, load_task_states,
    DAG_EXECUTIONS_COLLECTION, TASK_ATTEMPTS_COLLECTION, TASK_STATES_COLLECTION,
};

// Re-export from resolution
pub use resolution::{check_execution_status, find_ready_tasks};

// Re-export from state_updates
pub use state_updates::{
    mark_task_failed, mark_task_scheduled, update_execution_progress, update_execution_status,
    update_task_state,
};

// Re-export from validation
pub use validation::{get_schema_mismatch_tasks, validate_compatibility};

// Re-export from input (task input assembly - DES-007)
pub use input::{assemble_task_input, get_input_schema_mismatch_tasks, validate_input_schemas};

// Re-export from rollback (task-level and DAG-level rollback)
pub use rollback::{
    build_rollback_dag, find_rollback_task_for, handle_dag_failure, is_dag_safely_retryable,
    needs_rollback_before_retry, FailureAction,
};

// Re-export from retry (DAG-level retry)
pub use retry::{prepare_for_retry, reset_for_retry};
