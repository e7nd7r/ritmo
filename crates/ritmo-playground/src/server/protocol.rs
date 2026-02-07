//! Protocol layer between orchestrator and gRPC types.

use pergamini_orchestrator::{Dag, DagExecution, Event as OrchestratorEvent, TaskState};
use uuid::Uuid;

use super::proto::*;

/// Convert an execution and task states to a StatusResponse.
pub fn execution_to_status_response(
    execution: &DagExecution,
    task_states: &[TaskState],
    dag: Option<&Dag>,
) -> StatusResponse {
    let tasks: Vec<TaskStatus> = task_states
        .iter()
        .map(|ts| task_state_to_proto(ts, dag))
        .collect();

    let graph = dag.map(dag_to_graph);

    StatusResponse {
        execution_id: execution.id.to_string(),
        dag_name: execution.dag_name.clone(),
        dag_version: execution.dag_version.clone(),
        status: execution.status.to_string(),
        reason: None, // DagExecution doesn't have error field in current version
        started_at: execution.created_at.to_rfc3339(),
        completed_at: execution.completed_at.map(|t| t.to_rfc3339()),
        duration_ms: execution
            .completed_at
            .map(|completed| (completed - execution.created_at).num_milliseconds() as u64),
        graph,
        tasks,
    }
}

/// Convert a TaskState to proto TaskStatus.
fn task_state_to_proto(state: &TaskState, dag: Option<&Dag>) -> TaskStatus {
    // Find dependencies from DAG definition
    let dependencies = dag
        .and_then(|d| d.tasks.get(&state.task_id))
        .map(|task| {
            task.depends_on
                .iter()
                .filter_map(|id| dag.and_then(|d| d.tasks.get(id)).map(|t| t.name.clone()))
                .collect()
        })
        .unwrap_or_default();

    TaskStatus {
        task_execution_id: state.id.to_string(),
        name: state.task_name.clone(),
        status: state.status.to_string(),
        reason: None,
        error: state.error.clone(),
        error_type: None,
        duration_ms: state.completed_at.and_then(|completed| {
            state
                .started_at
                .map(|started| (completed - started).num_milliseconds() as u64)
        }),
        attempt: Some(state.current_attempt),
        max_attempts: Some(state.max_attempts),
        started_at: state.started_at.map(|t| t.to_rfc3339()),
        completed_at: state.completed_at.map(|t| t.to_rfc3339()),
        dependencies,
        output_schema: None,
    }
}

/// Convert a DAG to a DagGraph for visualization.
fn dag_to_graph(dag: &Dag) -> DagGraph {
    let nodes: Vec<TaskNode> = dag
        .tasks
        .values()
        .map(|task| TaskNode {
            name: task.name.clone(),
            is_rollback: task.rollback_task.is_some(), // If it has a rollback_task, it's a forward task
            rollback_for: task.rollback_task.clone(),
        })
        .collect();

    let edges: Vec<TaskEdge> = dag
        .tasks
        .values()
        .flat_map(|task| {
            task.depends_on.iter().filter_map(|dep_id| {
                dag.tasks.get(dep_id).map(|dep| TaskEdge {
                    from_task: dep.name.clone(),
                    to_task: task.name.clone(),
                })
            })
        })
        .collect();

    DagGraph { nodes, edges }
}

/// Convert an orchestrator event to a proto Event, filtering by execution ID.
///
/// Returns `None` if the event doesn't match the target execution ID.
pub fn event_to_proto(event: &OrchestratorEvent, target_execution_id: Uuid) -> Option<Event> {
    match event {
        OrchestratorEvent::DagStarted {
            execution_id,
            dag_name,
            timestamp,
            ..
        } if *execution_id == target_execution_id => Some(Event {
            event_type: "dag_started".to_string(),
            execution_id: execution_id.to_string(),
            task_name: None,
            timestamp: timestamp.to_rfc3339(),
            data: serde_json::json!({ "dag_name": dag_name }).to_string(),
        }),

        OrchestratorEvent::DagCompleted {
            execution_id,
            dag_name,
            tasks_completed,
            timestamp,
            ..
        } if *execution_id == target_execution_id => Some(Event {
            event_type: "dag_completed".to_string(),
            execution_id: execution_id.to_string(),
            task_name: None,
            timestamp: timestamp.to_rfc3339(),
            data: serde_json::json!({
                "dag_name": dag_name,
                "tasks_completed": tasks_completed,
            })
            .to_string(),
        }),

        OrchestratorEvent::DagFailed {
            execution_id,
            dag_name,
            failed_tasks,
            timestamp,
            ..
        } if *execution_id == target_execution_id => Some(Event {
            event_type: "dag_failed".to_string(),
            execution_id: execution_id.to_string(),
            task_name: None,
            timestamp: timestamp.to_rfc3339(),
            data: serde_json::json!({
                "dag_name": dag_name,
                "failed_tasks": failed_tasks,
            })
            .to_string(),
        }),

        OrchestratorEvent::DagCancelled {
            execution_id,
            dag_name,
            timestamp,
            ..
        } if *execution_id == target_execution_id => Some(Event {
            event_type: "dag_cancelled".to_string(),
            execution_id: execution_id.to_string(),
            task_name: None,
            timestamp: timestamp.to_rfc3339(),
            data: serde_json::json!({ "dag_name": dag_name }).to_string(),
        }),

        OrchestratorEvent::TaskStarted {
            execution_id,
            task_name,
            timestamp,
            ..
        } if *execution_id == target_execution_id => Some(Event {
            event_type: "task_started".to_string(),
            execution_id: execution_id.to_string(),
            task_name: Some(task_name.clone()),
            timestamp: timestamp.to_rfc3339(),
            data: "{}".to_string(),
        }),

        OrchestratorEvent::TaskCompleted {
            execution_id,
            task_name,
            timestamp,
            ..
        } if *execution_id == target_execution_id => Some(Event {
            event_type: "task_completed".to_string(),
            execution_id: execution_id.to_string(),
            task_name: Some(task_name.clone()),
            timestamp: timestamp.to_rfc3339(),
            data: "{}".to_string(),
        }),

        OrchestratorEvent::TaskFailed {
            execution_id,
            task_name,
            error,
            timestamp,
            ..
        } if *execution_id == target_execution_id => Some(Event {
            event_type: "task_failed".to_string(),
            execution_id: execution_id.to_string(),
            task_name: Some(task_name.clone()),
            timestamp: timestamp.to_rfc3339(),
            data: serde_json::json!({ "error": error }).to_string(),
        }),

        OrchestratorEvent::TaskMessage {
            execution_id,
            task_name,
            message_type,
            payload,
            timestamp,
            ..
        } if *execution_id == target_execution_id => Some(Event {
            event_type: "task_message".to_string(),
            execution_id: execution_id.to_string(),
            task_name: Some(task_name.clone()),
            timestamp: timestamp.to_rfc3339(),
            data: serde_json::json!({
                "message_type": message_type,
                "payload": payload,
            })
            .to_string(),
        }),

        // Event doesn't match or is internal
        _ => None,
    }
}
