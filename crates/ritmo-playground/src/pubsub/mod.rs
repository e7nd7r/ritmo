//! NATS pub/sub mode for the orchestrator playground.
//!
//! Runs the orchestrator as a background service that:
//! - Listens for DAG trigger messages on NATS subjects (`triggers.<dag_name>`)
//! - Publishes orchestrator events back to NATS (`events.*`)
//!
//! Uses a single `tokio::select!` loop to handle both directions.

use std::future::IntoFuture;
use std::net::SocketAddr;

use axum::extract::State;
use axum::routing::get;
use axum::Router;
use color_eyre::eyre::{Result, WrapErr};
use futures::StreamExt;
use metrics_exporter_prometheus::PrometheusHandle;
use pergamini_orchestrator::Event;
use tracing::{error, info, warn};

use crate::config::{PlaygroundConfig, StorageConfig};
use crate::context::OrchestratorHandle;
use crate::dags::state::{FakeDatabase, PlaygroundWorkerState};
use crate::observability::{self, LogFormat, ObservabilityConfig};
use pergamini_orchestrator::{LocalExecutorConfig, OrchestratorBuilder, PostgresConfig};

/// Configuration for the pub/sub service.
pub struct PubsubConfig {
    /// NATS broker URL.
    pub broker_url: String,
    /// Subject pattern for incoming triggers (e.g., "triggers.>").
    pub trigger_subject: String,
    /// Subject prefix for outgoing events (e.g., "events").
    pub event_prefix: String,
    /// HTTP port for health/metrics endpoint.
    pub http_port: u16,
    /// OTLP endpoint for trace export (optional).
    pub otlp_endpoint: Option<String>,
    /// Log output format.
    pub log_format: LogFormat,
    /// Playground config for building the orchestrator.
    pub playground: PlaygroundConfig,
}

/// Run the pub/sub service.
///
/// Connects to NATS, builds the orchestrator with a message channel,
/// and runs the select loop until CTRL-C.
pub async fn run(config: PubsubConfig) -> Result<()> {
    // Initialize tracing + metrics
    let prometheus_handle = observability::init_observability(&ObservabilityConfig {
        otlp_endpoint: config.otlp_endpoint.clone(),
        log_format: config.log_format,
    });

    // Start lightweight HTTP server for health/metrics
    let http_addr: SocketAddr = format!("0.0.0.0:{}", config.http_port)
        .parse()
        .wrap_err("Invalid HTTP address")?;

    let http_app = Router::new()
        .route("/health", get(health_handler))
        .route("/metrics", get(metrics_handler))
        .with_state(prometheus_handle);

    let http_listener = tokio::net::TcpListener::bind(http_addr)
        .await
        .wrap_err("Failed to bind HTTP listener")?;

    tokio::spawn(axum::serve(http_listener, http_app).into_future());
    info!("HTTP server listening on {}", http_addr);

    // Connect to NATS
    info!(broker = %config.broker_url, "Connecting to NATS");
    let nats = async_nats::connect(&config.broker_url).await?;
    info!("Connected to NATS");

    // Subscribe to trigger subjects
    let mut trigger_sub = nats.subscribe(config.trigger_subject.clone()).await?;
    info!(subject = %config.trigger_subject, "Subscribed to triggers");

    // Build orchestrator with event channel
    let executor_config =
        LocalExecutorConfig::default().with_max_concurrency(config.playground.max_parallelism);

    let worker_state = PlaygroundWorkerState {
        db: FakeDatabase {
            url: "postgres://fake:fake@localhost/fake".into(),
        },
    };

    let orchestrator = match &config.playground.storage {
        StorageConfig::InMemory => {
            let o = OrchestratorBuilder::new()
                .with_worker_state(worker_state)
                .with_memory()
                .with_message_channel(256)
                .with_local_executor(executor_config)
                .await
                .wrap_err("Failed to create executor")?
                .build();
            OrchestratorHandle::InMemory(o)
        }
        StorageConfig::Postgres { url } => {
            let o = OrchestratorBuilder::new()
                .with_worker_state(worker_state)
                .with_postgres(PostgresConfig::new(url.clone()))
                .await
                .wrap_err("Failed to connect to postgres")?
                .with_message_channel(256)
                .with_local_executor(executor_config)
                .await
                .wrap_err("Failed to create executor")?
                .build();
            OrchestratorHandle::Postgres(o)
        }
    };

    // Take the event receiver from the orchestrator
    let mut event_rx = orchestrator
        .take_event_rx()
        .expect("event channel was configured but receiver is missing");

    // Start the orchestrator tick loop
    orchestrator.start();
    info!("Orchestrator started");

    // Main select loop
    loop {
        tokio::select! {
            // Incoming NATS message → schedule DAG
            Some(msg) = trigger_sub.next() => {
                handle_trigger(&orchestrator, &msg).await;
            }

            // Outgoing orchestrator event → publish to NATS
            Some(event) = event_rx.recv() => {
                publish_event(&nats, &config.event_prefix, &event).await;
            }

            // Shutdown on CTRL-C
            _ = tokio::signal::ctrl_c() => {
                info!("Received CTRL-C, shutting down...");
                break;
            }
        }
    }

    // Graceful shutdown
    orchestrator.shutdown().await;
    info!("Orchestrator shut down");

    Ok(())
}

/// Handle an incoming NATS trigger message.
///
/// Extracts the DAG name from the subject suffix (e.g., `triggers.order_workflow` → `"order_workflow"`)
/// and schedules the DAG with the message payload as JSON.
async fn handle_trigger(orchestrator: &OrchestratorHandle, msg: &async_nats::Message) {
    // Extract DAG name from subject: "triggers.my_dag" → "my_dag"
    let dag_name = match msg.subject.strip_prefix("triggers.") {
        Some(name) if !name.is_empty() => name,
        _ => {
            warn!(subject = %msg.subject, "Ignoring message with unrecognized subject");
            return;
        }
    };

    // Parse payload (empty → {})
    let payload: serde_json::Value = if msg.payload.is_empty() {
        serde_json::json!({})
    } else {
        match serde_json::from_slice(&msg.payload) {
            Ok(v) => v,
            Err(e) => {
                warn!(
                    subject = %msg.subject,
                    error = %e,
                    "Ignoring message with invalid JSON payload"
                );
                return;
            }
        }
    };

    // Schedule the DAG
    match orchestrator.schedule(dag_name, payload).await {
        Ok(execution_id) => {
            info!(
                dag = dag_name,
                execution_id = %execution_id,
                "Scheduled DAG from NATS trigger"
            );
        }
        Err(e) => {
            error!(
                dag = dag_name,
                error = %e,
                "Failed to schedule DAG from NATS trigger"
            );
        }
    }
}

/// Publish an orchestrator event to NATS.
async fn publish_event(nats: &async_nats::Client, prefix: &str, event: &Event) {
    let (subject_suffix, payload) = match event {
        Event::DagStarted {
            dag_name,
            execution_id,
            ..
        } => (
            format!("dag.started.{}", dag_name),
            serde_json::json!({
                "execution_id": execution_id.to_string(),
                "dag_name": dag_name,
            }),
        ),
        Event::DagCompleted {
            dag_name,
            execution_id,
            tasks_completed,
            ..
        } => (
            format!("dag.completed.{}", dag_name),
            serde_json::json!({
                "execution_id": execution_id.to_string(),
                "dag_name": dag_name,
                "tasks_completed": tasks_completed,
            }),
        ),
        Event::DagFailed {
            dag_name,
            execution_id,
            failed_tasks,
            ..
        } => (
            format!("dag.failed.{}", dag_name),
            serde_json::json!({
                "execution_id": execution_id.to_string(),
                "dag_name": dag_name,
                "failed_tasks": failed_tasks,
            }),
        ),
        Event::DagCancelled {
            dag_name,
            execution_id,
            ..
        } => (
            format!("dag.cancelled.{}", dag_name),
            serde_json::json!({
                "execution_id": execution_id.to_string(),
                "dag_name": dag_name,
            }),
        ),
        Event::TaskCompleted {
            dag_name,
            execution_id,
            task_name,
            ..
        } => (
            format!("task.completed.{}.{}", dag_name, task_name),
            serde_json::json!({
                "execution_id": execution_id.to_string(),
                "dag_name": dag_name,
                "task_name": task_name,
            }),
        ),
        Event::TaskFailed {
            dag_name,
            execution_id,
            task_name,
            error,
            ..
        } => (
            format!("task.failed.{}.{}", dag_name, task_name),
            serde_json::json!({
                "execution_id": execution_id.to_string(),
                "dag_name": dag_name,
                "task_name": task_name,
                "error": error,
            }),
        ),
        Event::TaskMessage {
            dag_name,
            task_name,
            message_type,
            payload,
            ..
        } => (
            format!("task.message.{}.{}", dag_name, task_name),
            serde_json::json!({
                "dag_name": dag_name,
                "task_name": task_name,
                "message_type": message_type,
                "payload": payload,
            }),
        ),
        // Skip internal events (TaskAssignment, TaskCancel, EventAck, TaskStarted, etc.)
        _ => return,
    };

    let subject = format!("{}.{}", prefix, subject_suffix);
    let bytes = serde_json::to_vec(&payload).unwrap_or_default();

    if let Err(e) = nats.publish(subject.clone(), bytes.into()).await {
        warn!(subject = %subject, error = %e, "Failed to publish event to NATS");
    }
}

/// Health check endpoint
async fn health_handler() -> &'static str {
    "OK"
}

/// Prometheus metrics endpoint
async fn metrics_handler(State(handle): State<PrometheusHandle>) -> String {
    handle.render()
}
