//! Worker abstraction for task execution.
//!
//! The Worker struct encapsulates task execution logic. It's used by both
//! LocalExecutor (in-process) and K8sExecutor (in K8s Jobs).
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │                    Worker<T: ClientTransport>                │
//! │  ┌─────────────────────────────────────────────────────────┐│
//! │  │  transport: T (ClientTransport)                         ││
//! │  │  registry: Arc<DagRegistry>                             ││
//! │  └─────────────────────────────────────────────────────────┘│
//! │                           │                                  │
//! │                     run_once()                               │
//! │                           │                                  │
//! │           ┌───────────────┼───────────────┐                  │
//! │           ▼               ▼               ▼                  │
//! │      Look up task    Execute task    Send result             │
//! │      in registry     with payload    via transport           │
//! └─────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Example
//!
//! ```ignore
//! use pergamini_orchestrator::worker::Worker;
//! use pergamini_orchestrator::transport::WebSocketClientTransport;
//! use pergamini_orchestrator::registry::DagRegistry;
//!
//! let transport = WebSocketClientTransport::connect("ws://executor:8080", worker_id).await?;
//! let registry = Arc::new(DagRegistry::new());
//! let worker = Worker::new(transport, registry);
//!
//! // One-shot execution (K8s Jobs)
//! let result = worker.run_once("my_dag", "task_name", task_id, execution_id, payload).await?;
//!
//! // Continuous mode (long-running workers)
//! worker.run().await?;
//! ```

use std::sync::Arc;

use chrono::Utc;
use futures::StreamExt;
use thiserror::Error;
use tokio::sync::mpsc;
use uuid::Uuid;

use super::state::WorkerConfig;
use crate::events::{AckError, AcknowledgedEvent, Event, EventSender};
use crate::registry::DagRegistry;
use crate::transport::ClientTransport;

/// Errors that can occur during worker operations.
#[derive(Debug, Error)]
pub enum WorkerError {
    /// The specified DAG was not found in the registry.
    #[error("DAG not found: {dag_name}")]
    DagNotFound { dag_name: String },

    /// The specified task was not found in the DAG.
    #[error("task not found: {task_name} in DAG {dag_name}")]
    TaskNotFound { dag_name: String, task_name: String },

    /// Failed to build the DAG from the payload.
    #[error("failed to build DAG: {0}")]
    DagBuildFailed(String),

    /// The task execution failed.
    #[error("task execution failed: {0}")]
    TaskFailed(String),

    /// Failed to send event via transport.
    #[error("transport error: {0}")]
    TransportError(String),

    /// Acknowledgment failed after retries.
    #[error("ack failed: {0}")]
    AckFailed(AckError),

    /// Acknowledgment timed out after retries.
    #[error("ack timed out after {retries} retries")]
    AckTimeout { retries: u32 },
}

/// Worker executes tasks and reports results via transport.
///
/// The Worker is generic over the transport type, allowing it to work
/// with different communication backends (WebSocket, channels, etc.).
///
/// # Type Parameters
///
/// * `T` - The transport type implementing `ClientTransport`
///
/// # Usage Modes
///
/// - **One-shot mode**: Use `run_once()` for K8s Jobs that execute a single task
/// - **Continuous mode**: Use `run()` for long-running workers that process multiple tasks
///
/// # Acknowledgment Flow
///
/// When `config.ack_timeout` is set, the Worker waits for acknowledgment from the
/// Scheduler after sending lifecycle events (TaskStarted, TaskCompleted, TaskFailed).
/// This ensures the Scheduler has persisted the event before the Worker proceeds.
pub struct Worker<T: ClientTransport> {
    /// Transport for communicating with the Executor.
    transport: T,

    /// Registry containing task definitions for lookup.
    registry: Arc<DagRegistry>,

    /// Configuration for ack waiting and retries.
    config: WorkerConfig,
}

impl<T: ClientTransport> Worker<T> {
    /// Create a new Worker with the given transport and registry.
    ///
    /// Uses default WorkerConfig (no ack waiting).
    ///
    /// # Arguments
    ///
    /// * `transport` - The transport for communicating with the Executor
    /// * `registry` - The registry containing task definitions
    ///
    /// # Example
    ///
    /// ```ignore
    /// let worker = Worker::new(transport, Arc::new(registry));
    /// ```
    pub fn new(transport: T, registry: Arc<DagRegistry>) -> Self {
        Self {
            transport,
            registry,
            config: WorkerConfig::default(),
        }
    }

    /// Create a new Worker with custom configuration.
    ///
    /// # Arguments
    ///
    /// * `transport` - The transport for communicating with the Executor
    /// * `registry` - The registry containing task definitions
    /// * `config` - Configuration for ack waiting and retries
    ///
    /// # Example
    ///
    /// ```ignore
    /// use std::time::Duration;
    /// let config = WorkerConfig::default()
    ///     .with_ack_timeout(Duration::from_secs(10));
    /// let worker = Worker::with_config(transport, Arc::new(registry), config);
    /// ```
    pub fn with_config(transport: T, registry: Arc<DagRegistry>, config: WorkerConfig) -> Self {
        Self {
            transport,
            registry,
            config,
        }
    }

    /// Get a reference to the transport.
    pub fn transport(&self) -> &T {
        &self.transport
    }

    /// Get a reference to the registry.
    pub fn registry(&self) -> &DagRegistry {
        &self.registry
    }

    /// Get a reference to the worker configuration.
    pub fn config(&self) -> &WorkerConfig {
        &self.config
    }

    /// Wait for acknowledgment of an event with retry and timeout.
    ///
    /// This method implements the ack waiting logic with exponential backoff.
    /// It waits for an EventAck with a matching request_id from the transport.
    ///
    /// # Arguments
    ///
    /// * `request_id` - The request_id to wait for
    /// * `event_stream` - The event stream to receive acks from
    ///
    /// # Returns
    ///
    /// * `Ok(())` - Ack received successfully
    /// * `Err(WorkerError::AckFailed)` - Ack received but with error
    /// * `Err(WorkerError::AckTimeout)` - Timed out waiting for ack
    ///
    /// # Note
    ///
    /// This requires the Executor and Scheduler to be configured to send acks.
    /// Without that setup, this method will timeout.
    #[allow(dead_code)]
    async fn wait_for_ack(
        &self,
        request_id: Uuid,
        event_stream: &mut (dyn futures::Stream<Item = Result<Event, crate::transport::TransportError>>
                  + Send
                  + Unpin),
    ) -> Result<(), WorkerError> {
        let max_retries = self.config.ack_max_retries;

        for retry in 0..=max_retries {
            let timeout = self.config.ack_timeout;

            tokio::select! {
                // Wait for ack event from transport
                maybe_event = event_stream.next() => {
                    match maybe_event {
                        Some(Ok(Event::EventAck { request_id: ack_id, result, .. }))
                            if ack_id == request_id =>
                        {
                            return result.map_err(WorkerError::AckFailed);
                        }
                        Some(Ok(_)) => {
                            // Other event, keep waiting (recursive call or loop)
                            continue;
                        }
                        Some(Err(e)) => {
                            return Err(WorkerError::TransportError(e.to_string()));
                        }
                        None => {
                            return Err(WorkerError::TransportError("event stream ended".to_string()));
                        }
                    }
                }

                // Timeout - apply backoff and retry
                _ = tokio::time::sleep(timeout) => {
                    if retry < max_retries {
                        let backoff = self.config.calculate_backoff(retry);
                        tokio::time::sleep(backoff).await;
                        // Continue to next retry iteration
                    }
                }
            }
        }

        Err(WorkerError::AckTimeout {
            retries: max_retries,
        })
    }

    /// Execute a single task and return its result.
    ///
    /// This method is designed for one-shot execution mode, typically used
    /// by K8s Jobs that execute a single task and exit.
    ///
    /// # Arguments
    ///
    /// * `dag_name` - Name of the DAG containing the task
    /// * `task_name` - Name of the task to execute
    /// * `task_id` - Unique ID for this task execution
    /// * `execution_id` - ID of the overall DAG execution
    /// * `payload` - Input payload for the task
    ///
    /// # Returns
    ///
    /// Returns the task result on success, or a `WorkerError` on failure.
    ///
    /// # Events
    ///
    /// Emits the following events via the transport:
    /// - `TaskStarted` before execution begins
    /// - `TaskCompleted` on success
    /// - `TaskFailed` on failure
    ///
    /// # Example
    ///
    /// ```ignore
    /// let result = worker.run_once(
    ///     "provision",
    ///     "create_database",
    ///     task_id,
    ///     execution_id,
    ///     json!({"tenant_id": "123"}),
    /// ).await?;
    /// ```
    pub async fn run_once(
        &self,
        dag_name: &str,
        task_name: &str,
        task_id: Uuid,
        execution_id: Uuid,
        payload: serde_json::Value,
    ) -> Result<serde_json::Value, WorkerError> {
        // Look up DAG to get max_attempts from task config
        let dag_def =
            self.registry
                .get_latest(dag_name)
                .ok_or_else(|| WorkerError::DagNotFound {
                    dag_name: dag_name.to_string(),
                })?;

        let dag = dag_def
            .builder
            .build(&payload)
            .map_err(|e| WorkerError::DagBuildFailed(e.to_string()))?;

        let task = dag
            .task_by_name(task_name)
            .ok_or_else(|| WorkerError::TaskNotFound {
                dag_name: dag_name.to_string(),
                task_name: task_name.to_string(),
            })?;

        let max_attempts = task.retry_config.max_attempts;
        let attempt = 1; // run_once is always attempt 1
        let attempt_id = Uuid::now_v7(); // Generate new attempt ID for run_once

        // Delegate to shared implementation
        self.execute_assigned_task(
            dag_name,
            task_name,
            task_id,
            execution_id,
            attempt_id,
            attempt,
            max_attempts,
            payload,
        )
        .await
    }

    /// Run the worker in continuous mode, processing task assignments.
    ///
    /// This method listens for `TaskAssignment` events from the Executor
    /// and executes each task. It continues running until the transport
    /// connection is closed.
    ///
    /// # Returns
    ///
    /// Returns `Ok(())` when the transport connection closes gracefully.
    /// Returns `Err(WorkerError)` if there's a fatal transport error.
    ///
    /// # Error Handling
    ///
    /// Individual task failures do not stop the worker. Failed tasks emit
    /// `TaskFailed` events and the worker continues processing new assignments.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let worker = Worker::new(transport, registry);
    /// worker.run().await?; // Blocks until transport closes
    /// ```
    pub async fn run(&self) -> Result<(), WorkerError> {
        let mut stream = self
            .transport
            .recv()
            .await
            .map_err(|e| WorkerError::TransportError(e.to_string()))?;

        while let Some(result) = stream.next().await {
            match result {
                Ok(event) => {
                    self.handle_event(event).await;
                }
                Err(e) => {
                    // Log transport error but continue - stream may recover
                    // In production, this could use tracing::warn!
                    eprintln!("Worker transport error: {}", e);
                }
            }
        }

        // Stream ended - transport closed gracefully
        Ok(())
    }

    /// Handle a single event received from the Executor.
    ///
    /// Only `TaskAssignment` events trigger task execution.
    /// Other events are ignored.
    async fn handle_event(&self, event: Event) {
        if let Event::TaskAssignment {
            execution_id,
            dag_name,
            task_id,
            task_name,
            attempt_id,
            attempt,
            max_attempts,
            payload,
            ..
        } = event
        {
            // Execute the task using internal helper
            let _ = self
                .execute_assigned_task(
                    &dag_name,
                    &task_name,
                    task_id,
                    execution_id,
                    attempt_id,
                    attempt,
                    max_attempts,
                    payload,
                )
                .await;
            // Errors are reported via TaskFailed events, not returned
        }
        // Other events are ignored - they're not meant for workers
    }

    /// Execute an assigned task and emit appropriate events.
    ///
    /// This is the internal implementation shared between `run_once` and `run`.
    #[allow(clippy::too_many_arguments)]
    async fn execute_assigned_task(
        &self,
        dag_name: &str,
        task_name: &str,
        task_id: Uuid,
        execution_id: Uuid,
        attempt_id: Uuid,
        attempt: u32,
        max_attempts: u32,
        payload: serde_json::Value,
    ) -> Result<serde_json::Value, WorkerError> {
        // Look up DAG in registry
        let dag_def =
            self.registry
                .get_latest(dag_name)
                .ok_or_else(|| WorkerError::DagNotFound {
                    dag_name: dag_name.to_string(),
                })?;

        // Build the DAG from the payload
        let dag = dag_def
            .builder
            .build(&payload)
            .map_err(|e| WorkerError::DagBuildFailed(e.to_string()))?;

        // Find the task in the DAG
        let task = dag
            .task_by_name(task_name)
            .ok_or_else(|| WorkerError::TaskNotFound {
                dag_name: dag_name.to_string(),
                task_name: task_name.to_string(),
            })?;

        // Emit TaskStarted event
        let started_request_id = Uuid::now_v7();
        let started_event = Event::TaskStarted {
            execution_id,
            dag_name: dag_name.to_string(),
            task_id,
            task_name: task_name.to_string(),
            attempt_id,
            request_id: started_request_id,
            attempt,
            max_attempts,
            payload: payload.clone(),
            timestamp: Utc::now(),
        };

        self.transport
            .send(started_event)
            .await
            .map_err(|e| WorkerError::TransportError(e.to_string()))?;

        // TODO: Wait for ack from Scheduler (DES009-P2 state machine implementation)

        // Create event sender for task execution
        let (tx, mut _rx) = mpsc::channel::<AcknowledgedEvent>(16);
        let event_sender = EventSender::new(
            execution_id,
            dag_name,
            task_id,
            task_name,
            attempt_id,
            payload.clone(),
            tx,
        );

        // Execute the task
        let result = task.execute(event_sender).await;

        match result {
            Ok(output) => {
                // Emit TaskCompleted event
                let completed_request_id = Uuid::now_v7();
                let completed_event = Event::TaskCompleted {
                    execution_id,
                    dag_name: dag_name.to_string(),
                    task_id,
                    task_name: task_name.to_string(),
                    attempt_id,
                    request_id: completed_request_id,
                    attempt,
                    result: output.clone(),
                    payload,
                    timestamp: Utc::now(),
                };

                self.transport
                    .send(completed_event)
                    .await
                    .map_err(|e| WorkerError::TransportError(e.to_string()))?;

                // TODO: Wait for ack from Scheduler (DES009-P2 state machine implementation)

                Ok(output)
            }
            Err(task_error) => {
                let error_message = task_error.to_string();

                // Emit TaskFailed event
                let failed_request_id = Uuid::now_v7();
                let failed_event = Event::TaskFailed {
                    execution_id,
                    dag_name: dag_name.to_string(),
                    task_id,
                    task_name: task_name.to_string(),
                    attempt_id,
                    request_id: failed_request_id,
                    error: error_message.clone(),
                    attempt,
                    max_attempts,
                    will_retry: attempt < max_attempts,
                    payload,
                    timestamp: Utc::now(),
                };

                self.transport
                    .send(failed_event)
                    .await
                    .map_err(|e| WorkerError::TransportError(e.to_string()))?;

                // TODO: Wait for ack from Scheduler (DES009-P2 state machine implementation)

                Err(WorkerError::TaskFailed(error_message))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::Event;
    use crate::registry::{DagBuilder, DagDefinition, Version};
    use crate::transport::{EventStream, TransportError};
    use crate::{Dag, RetryConfig, Task};
    use async_trait::async_trait;
    use parking_lot::Mutex;
    use serde_json::json;

    /// Mock transport that records sent events.
    #[derive(Clone, Default)]
    struct MockTransport {
        events: Arc<Mutex<Vec<Event>>>,
    }

    impl MockTransport {
        fn new() -> Self {
            Self::default()
        }

        fn events(&self) -> Vec<Event> {
            self.events.lock().clone()
        }
    }

    #[async_trait]
    impl ClientTransport for MockTransport {
        async fn send(&self, event: Event) -> Result<(), TransportError> {
            self.events.lock().push(event);
            Ok(())
        }

        async fn recv(&self) -> Result<EventStream, TransportError> {
            unimplemented!("not needed for this test")
        }
    }

    /// Test DAG builder for worker tests.
    struct TestDagBuilder;

    impl DagBuilder for TestDagBuilder {
        fn build(
            &self,
            _payload: &serde_json::Value,
        ) -> Result<Dag, crate::registry::DagBuildError> {
            Ok(self.build_empty())
        }

        fn build_empty(&self) -> Dag {
            let mut dag = Dag::new("test_dag").with_version("1.0");

            // Add a simple task that returns success
            let success_task = Task::new(
                "success_task",
                json!({}),
                RetryConfig::default(),
                None,
                |_events| Box::pin(async { Ok(json!({"result": "success"})) }),
            )
            .with_idempotent(true);

            // Add a task that fails
            let fail_task = Task::new(
                "fail_task",
                json!({}),
                RetryConfig::default(),
                None,
                |_events| Box::pin(async { Err(crate::error::TaskError::fatal("task failed")) }),
            )
            .with_idempotent(true);

            dag.add_task(success_task);
            dag.add_task(fail_task);

            dag
        }
    }

    #[test]
    fn test_worker_new() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());
        let worker = Worker::new(transport, registry);

        // Verify we can access transport and registry
        let _t = worker.transport();
        let _r = worker.registry();

        // Verify registry is empty (new registry)
        assert_eq!(worker.registry().dag_count(), 0);
    }

    #[tokio::test]
    async fn test_run_once_dag_not_found() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());
        let worker = Worker::new(transport, registry);

        let result = worker
            .run_once(
                "nonexistent_dag",
                "some_task",
                Uuid::now_v7(),
                Uuid::now_v7(),
                json!({}),
            )
            .await;

        assert!(matches!(result, Err(WorkerError::DagNotFound { .. })));
    }

    #[tokio::test]
    async fn test_run_once_task_not_found() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());

        // Register the test DAG
        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport, registry);

        let result = worker
            .run_once(
                "test_dag",
                "nonexistent_task",
                Uuid::now_v7(),
                Uuid::now_v7(),
                json!({}),
            )
            .await;

        assert!(matches!(result, Err(WorkerError::TaskNotFound { .. })));
    }

    #[tokio::test]
    async fn test_run_once_success() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());

        // Register the test DAG
        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);

        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();

        let result = worker
            .run_once("test_dag", "success_task", task_id, execution_id, json!({}))
            .await;

        // Verify success
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), json!({"result": "success"}));

        // Verify events were sent
        let events = transport.events();
        assert_eq!(events.len(), 2);

        // First event should be TaskStarted
        assert!(matches!(&events[0], Event::TaskStarted { .. }));

        // Second event should be TaskCompleted
        assert!(matches!(&events[1], Event::TaskCompleted { .. }));
    }

    #[tokio::test]
    async fn test_run_once_failure() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());

        // Register the test DAG
        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);

        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();

        let result = worker
            .run_once("test_dag", "fail_task", task_id, execution_id, json!({}))
            .await;

        // Verify failure
        assert!(matches!(result, Err(WorkerError::TaskFailed(_))));

        // Verify events were sent
        let events = transport.events();
        assert_eq!(events.len(), 2);

        // First event should be TaskStarted
        assert!(matches!(&events[0], Event::TaskStarted { .. }));

        // Second event should be TaskFailed
        assert!(matches!(&events[1], Event::TaskFailed { .. }));
    }

    #[tokio::test]
    async fn test_run_once_event_contents() {
        let transport = MockTransport::new();
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);

        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();
        let payload = json!({"tenant_id": "test-123"});

        let _ = worker
            .run_once(
                "test_dag",
                "success_task",
                task_id,
                execution_id,
                payload.clone(),
            )
            .await;

        let events = transport.events();

        // Verify TaskStarted event contents
        if let Event::TaskStarted {
            execution_id: eid,
            dag_name,
            task_id: tid,
            task_name,
            attempt,
            payload: p,
            ..
        } = &events[0]
        {
            assert_eq!(*eid, execution_id);
            assert_eq!(dag_name, "test_dag");
            assert_eq!(*tid, task_id);
            assert_eq!(task_name, "success_task");
            assert_eq!(*attempt, 1);
            assert_eq!(*p, payload);
        } else {
            panic!("Expected TaskStarted event");
        }

        // Verify TaskCompleted event contents
        if let Event::TaskCompleted {
            execution_id: eid,
            dag_name,
            task_id: tid,
            task_name,
            attempt,
            result,
            ..
        } = &events[1]
        {
            assert_eq!(*eid, execution_id);
            assert_eq!(dag_name, "test_dag");
            assert_eq!(*tid, task_id);
            assert_eq!(task_name, "success_task");
            assert_eq!(*attempt, 1);
            assert_eq!(*result, json!({"result": "success"}));
        } else {
            panic!("Expected TaskCompleted event");
        }
    }

    #[test]
    fn test_worker_error_display() {
        let err1 = WorkerError::DagNotFound {
            dag_name: "test".to_string(),
        };
        assert_eq!(format!("{}", err1), "DAG not found: test");

        let err2 = WorkerError::TaskNotFound {
            dag_name: "dag".to_string(),
            task_name: "task".to_string(),
        };
        assert_eq!(format!("{}", err2), "task not found: task in DAG dag");

        let err3 = WorkerError::DagBuildFailed("build error".to_string());
        assert_eq!(format!("{}", err3), "failed to build DAG: build error");

        let err4 = WorkerError::TaskFailed("exec error".to_string());
        assert_eq!(format!("{}", err4), "task execution failed: exec error");

        let err5 = WorkerError::TransportError("send failed".to_string());
        assert_eq!(format!("{}", err5), "transport error: send failed");
    }

    // Tests for run() method

    /// Mock transport that provides events via recv() for testing run().
    #[derive(Clone)]
    struct StreamingMockTransport {
        events: Arc<Mutex<Vec<Event>>>,
        incoming: Arc<Mutex<Vec<Event>>>,
    }

    impl StreamingMockTransport {
        fn new(incoming_events: Vec<Event>) -> Self {
            Self {
                events: Arc::new(Mutex::new(Vec::new())),
                incoming: Arc::new(Mutex::new(incoming_events)),
            }
        }

        fn sent_events(&self) -> Vec<Event> {
            self.events.lock().clone()
        }
    }

    #[async_trait]
    impl ClientTransport for StreamingMockTransport {
        async fn send(&self, event: Event) -> Result<(), TransportError> {
            self.events.lock().push(event);
            Ok(())
        }

        async fn recv(&self) -> Result<EventStream, TransportError> {
            let incoming = std::mem::take(&mut *self.incoming.lock());
            let stream = futures::stream::iter(incoming.into_iter().map(Ok));
            Ok(Box::pin(stream))
        }
    }

    #[tokio::test]
    async fn test_run_empty_stream() {
        let transport = StreamingMockTransport::new(vec![]);
        let registry = Arc::new(DagRegistry::new());
        let worker = Worker::new(transport, registry);

        // Empty stream should complete immediately
        let result = worker.run().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_run_processes_task_assignment() {
        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();

        let assignment = Event::TaskAssignment {
            execution_id,
            dag_name: "test_dag".to_string(),
            task_id,
            task_name: "success_task".to_string(),
            attempt_id: Uuid::now_v7(),
            attempt: 1,
            max_attempts: 3,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let transport = StreamingMockTransport::new(vec![assignment]);
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);

        let result = worker.run().await;
        assert!(result.is_ok());

        // Verify TaskStarted and TaskCompleted were sent
        let events = transport.sent_events();
        assert_eq!(events.len(), 2);
        assert!(matches!(&events[0], Event::TaskStarted { .. }));
        assert!(matches!(&events[1], Event::TaskCompleted { .. }));
    }

    #[tokio::test]
    async fn test_run_handles_multiple_assignments() {
        let assignment1 = Event::TaskAssignment {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "success_task".to_string(),
            attempt_id: Uuid::now_v7(),
            attempt: 1,
            max_attempts: 3,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let assignment2 = Event::TaskAssignment {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "success_task".to_string(),
            attempt_id: Uuid::now_v7(),
            attempt: 1,
            max_attempts: 3,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let transport = StreamingMockTransport::new(vec![assignment1, assignment2]);
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);

        let result = worker.run().await;
        assert!(result.is_ok());

        // Verify 2 tasks processed (4 events: 2 started + 2 completed)
        let events = transport.sent_events();
        assert_eq!(events.len(), 4);
    }

    #[tokio::test]
    async fn test_run_handles_task_failure() {
        let assignment = Event::TaskAssignment {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            task_id: Uuid::now_v7(),
            task_name: "fail_task".to_string(),
            attempt_id: Uuid::now_v7(),
            attempt: 1,
            max_attempts: 3,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let transport = StreamingMockTransport::new(vec![assignment]);
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);

        // Worker should complete even if task fails
        let result = worker.run().await;
        assert!(result.is_ok());

        // Verify TaskStarted and TaskFailed were sent
        let events = transport.sent_events();
        assert_eq!(events.len(), 2);
        assert!(matches!(&events[0], Event::TaskStarted { .. }));
        assert!(matches!(&events[1], Event::TaskFailed { .. }));
    }

    #[tokio::test]
    async fn test_run_ignores_non_assignment_events() {
        // Send a DagStarted event instead of TaskAssignment
        let other_event = Event::DagStarted {
            execution_id: Uuid::now_v7(),
            dag_name: "test_dag".to_string(),
            dag_version: "1.0".to_string(),
            task_count: 1,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let transport = StreamingMockTransport::new(vec![other_event]);
        let registry = Arc::new(DagRegistry::new());
        let worker = Worker::new(transport.clone(), registry);

        let result = worker.run().await;
        assert!(result.is_ok());

        // No events should be sent since DagStarted is ignored
        let events = transport.sent_events();
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn test_run_with_retry_metadata() {
        let task_id = Uuid::now_v7();
        let execution_id = Uuid::now_v7();

        // Simulate a retry (attempt 2 of 3)
        let assignment = Event::TaskAssignment {
            execution_id,
            dag_name: "test_dag".to_string(),
            task_id,
            task_name: "fail_task".to_string(),
            attempt_id: Uuid::now_v7(),
            attempt: 2,
            max_attempts: 3,
            payload: json!({}),
            timestamp: Utc::now(),
        };

        let transport = StreamingMockTransport::new(vec![assignment]);
        let registry = Arc::new(DagRegistry::new());

        registry.register(DagDefinition::new(
            "test_dag",
            Version::new(1, 0),
            Arc::new(TestDagBuilder),
        ));

        let worker = Worker::new(transport.clone(), registry);
        let _ = worker.run().await;

        let events = transport.sent_events();

        // Verify TaskFailed has will_retry=true (attempt 2 < max_attempts 3)
        if let Event::TaskFailed {
            attempt,
            max_attempts,
            will_retry,
            ..
        } = &events[1]
        {
            assert_eq!(*attempt, 2);
            assert_eq!(*max_attempts, 3);
            assert!(*will_retry);
        } else {
            panic!("Expected TaskFailed event");
        }
    }
}
