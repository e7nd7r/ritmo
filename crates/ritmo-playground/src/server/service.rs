//! gRPC service implementation for the Orchestrator.

use std::pin::Pin;
use std::sync::Arc;

use futures::Stream;
use tokio::sync::{mpsc, Mutex};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::{error, info};
use uuid::Uuid;

use pergamini_orchestrator::Event as OrchestratorEvent;

use super::proto::*;
use super::protocol;
use crate::context::OrchestratorHandle;

/// gRPC service implementation.
pub struct OrchestratorService {
    /// The orchestrator handle.
    orchestrator: OrchestratorHandle,
    /// Receiver for orchestrator events (for streaming).
    /// Wrapped in Mutex because we need to take ownership for streaming.
    event_rx: Arc<Mutex<Option<mpsc::Receiver<OrchestratorEvent>>>>,
}

impl OrchestratorService {
    /// Create a new service instance.
    pub fn new(
        orchestrator: OrchestratorHandle,
        event_rx: mpsc::Receiver<OrchestratorEvent>,
    ) -> Self {
        Self {
            orchestrator,
            event_rx: Arc::new(Mutex::new(Some(event_rx))),
        }
    }
}

#[tonic::async_trait]
impl orchestrator_server::Orchestrator for OrchestratorService {
    /// Schedule a DAG for execution.
    async fn schedule_dag(
        &self,
        request: Request<ScheduleRequest>,
    ) -> Result<Response<ScheduleResponse>, Status> {
        let req = request.into_inner();
        info!(dag = %req.dag_name, "ScheduleDAG request");

        // Parse payload
        let payload: serde_json::Value = if req.payload.is_empty() {
            serde_json::json!({})
        } else {
            serde_json::from_str(&req.payload)
                .map_err(|e| Status::invalid_argument(format!("Invalid JSON payload: {}", e)))?
        };

        // Schedule the DAG
        let execution_id = self
            .orchestrator
            .schedule(&req.dag_name, payload)
            .await
            .map_err(|e| Status::internal(format!("Failed to schedule DAG: {}", e)))?;

        info!(dag = %req.dag_name, execution_id = %execution_id, "DAG scheduled");

        Ok(Response::new(ScheduleResponse {
            execution_id: execution_id.to_string(),
        }))
    }

    /// Get execution status.
    async fn get_status(
        &self,
        request: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        let req = request.into_inner();
        let execution_id = Uuid::parse_str(&req.execution_id)
            .map_err(|_| Status::invalid_argument("Invalid UUID format"))?;

        let execution = self
            .orchestrator
            .status(execution_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to get status: {}", e)))?
            .ok_or_else(|| Status::not_found("Execution not found"))?;

        let task_states = self
            .orchestrator
            .task_states(execution_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to get task states: {}", e)))?;

        // Get DAG definition for graph structure
        let dag = self
            .orchestrator
            .list_dags()
            .into_iter()
            .find(|d| d.name == execution.dag_name);

        let response =
            protocol::execution_to_status_response(&execution, &task_states, dag.as_ref());

        Ok(Response::new(response))
    }

    /// Cancel a running execution.
    async fn cancel_execution(
        &self,
        request: Request<CancelRequest>,
    ) -> Result<Response<CancelResponse>, Status> {
        let req = request.into_inner();
        let execution_id = Uuid::parse_str(&req.execution_id)
            .map_err(|_| Status::invalid_argument("Invalid UUID format"))?;

        info!(execution_id = %execution_id, "CancelExecution request");

        match self.orchestrator.cancel(execution_id).await {
            Ok(()) => {
                info!(execution_id = %execution_id, "Execution cancelled");
                Ok(Response::new(CancelResponse {
                    success: true,
                    message: None,
                }))
            }
            Err(e) => {
                error!(execution_id = %execution_id, error = %e, "Failed to cancel");
                Ok(Response::new(CancelResponse {
                    success: false,
                    message: Some(e.to_string()),
                }))
            }
        }
    }

    /// Resume a failed execution.
    async fn resume_execution(
        &self,
        request: Request<ResumeRequest>,
    ) -> Result<Response<ResumeResponse>, Status> {
        let req = request.into_inner();
        let execution_id = Uuid::parse_str(&req.execution_id)
            .map_err(|_| Status::invalid_argument("Invalid UUID format"))?;

        info!(execution_id = %execution_id, "ResumeExecution request");

        match self.orchestrator.resume(execution_id).await {
            Ok(_) => {
                info!(execution_id = %execution_id, "Execution resumed");
                Ok(Response::new(ResumeResponse {
                    success: true,
                    message: None,
                }))
            }
            Err(e) => {
                error!(execution_id = %execution_id, error = %e, "Failed to resume");
                Ok(Response::new(ResumeResponse {
                    success: false,
                    message: Some(e.to_string()),
                }))
            }
        }
    }

    /// Stream execution events.
    type StreamEventsStream = Pin<Box<dyn Stream<Item = Result<Event, Status>> + Send>>;

    async fn stream_events(
        &self,
        request: Request<StreamRequest>,
    ) -> Result<Response<Self::StreamEventsStream>, Status> {
        let req = request.into_inner();
        let target_execution_id = Uuid::parse_str(&req.execution_id)
            .map_err(|_| Status::invalid_argument("Invalid UUID format"))?;

        info!(execution_id = %target_execution_id, "StreamEvents request");

        // Take the event receiver (only one stream at a time)
        let event_rx = {
            let mut guard = self.event_rx.lock().await;
            guard.take()
        };

        let event_rx = event_rx.ok_or_else(|| {
            Status::resource_exhausted("Event stream already in use by another client")
        })?;

        // Create a channel for filtered events
        let (tx, rx) = mpsc::channel(64);

        // Spawn a task to filter and forward events
        let event_rx_arc: Arc<Mutex<Option<mpsc::Receiver<OrchestratorEvent>>>> =
            Arc::clone(&self.event_rx);
        tokio::spawn(async move {
            let mut event_rx = event_rx;
            while let Some(event) = event_rx.recv().await {
                // Filter events for this execution
                if let Some(proto_event) = protocol::event_to_proto(&event, target_execution_id) {
                    if tx.send(Ok(proto_event)).await.is_err() {
                        // Client disconnected
                        break;
                    }
                }
            }
            // Return the receiver when done
            *event_rx_arc.lock().await = Some(event_rx);
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    /// List available DAGs.
    async fn list_da_gs(
        &self,
        _request: Request<ListDaGsRequest>,
    ) -> Result<Response<ListDaGsResponse>, Status> {
        let dags = self.orchestrator.list_dags();

        let dag_infos: Vec<DagInfo> = dags
            .iter()
            .map(|dag| DagInfo {
                name: dag.name.clone(),
                version: dag.version.to_string(),
                task_count: dag.tasks.len() as u32,
                description: String::new(),
            })
            .collect();

        Ok(Response::new(ListDaGsResponse { dags: dag_infos }))
    }
}
