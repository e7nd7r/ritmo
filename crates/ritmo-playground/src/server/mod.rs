//! gRPC Server Mode for the Orchestrator Playground.
//!
//! Runs a long-lived gRPC server that accepts orchestration commands.

mod protocol;
mod service;

use std::net::SocketAddr;

use axum::extract::State;
use axum::routing::get;
use axum::Router;
use color_eyre::eyre::{Result, WrapErr};
use metrics_exporter_prometheus::PrometheusHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tracing::info;

use crate::config::{PlaygroundConfig, StorageConfig};
use crate::context::OrchestratorHandle;
use crate::dags::state::{FakeDatabase, PlaygroundWorkerState};
use crate::observability::{self, LogFormat, ObservabilityConfig};

use pergamini_orchestrator::{LocalExecutorConfig, OrchestratorBuilder, PostgresConfig};
use service::OrchestratorService;

/// Include the generated proto code
pub mod proto {
    tonic::include_proto!("playground");
}

/// Server configuration
pub struct ServerConfig {
    pub grpc_port: u16,
    pub http_port: u16,
    pub host: String,
    pub otlp_endpoint: Option<String>,
    pub log_format: LogFormat,
    pub playground: PlaygroundConfig,
}

/// Run the gRPC server with HTTP health endpoint.
pub async fn run(config: ServerConfig) -> Result<()> {
    // Initialize tracing + metrics
    let prometheus_handle = observability::init_observability(&ObservabilityConfig {
        otlp_endpoint: config.otlp_endpoint.clone(),
        log_format: config.log_format,
    });

    // Shared cancellation token for all services
    let shutdown = CancellationToken::new();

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
    let event_rx = orchestrator
        .take_event_rx()
        .expect("event channel was configured but receiver is missing");

    // Create gRPC service with event channel for streaming
    let orchestrator_service = OrchestratorService::new(orchestrator.clone(), event_rx);

    // Build gRPC server
    let grpc_addr: SocketAddr = format!("{}:{}", config.host, config.grpc_port)
        .parse()
        .wrap_err("Invalid gRPC address")?;

    let grpc_server = Server::builder()
        .add_service(proto::orchestrator_server::OrchestratorServer::new(
            orchestrator_service,
        ))
        .serve_with_shutdown(grpc_addr, shutdown.clone().cancelled_owned());

    // Build HTTP server for health/metrics
    let http_addr: SocketAddr = format!("{}:{}", config.host, config.http_port)
        .parse()
        .wrap_err("Invalid HTTP address")?;

    let http_app = Router::new()
        .route("/health", get(health_handler))
        .route("/ready", get(ready_handler))
        .route("/metrics", get(metrics_handler))
        .with_state(prometheus_handle);

    let http_listener = tokio::net::TcpListener::bind(http_addr)
        .await
        .wrap_err("Failed to bind HTTP listener")?;

    let http_server = axum::serve(http_listener, http_app)
        .with_graceful_shutdown(shutdown.clone().cancelled_owned());

    info!("gRPC server listening on {}", grpc_addr);
    info!("HTTP server listening on {}", http_addr);
    info!("Press Ctrl+C to stop");

    // Spawn Ctrl+C handler
    let shutdown_trigger = shutdown.clone();
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        info!("Received Ctrl+C, shutting down...");
        shutdown_trigger.cancel();
    });

    // Run all services concurrently with shared shutdown signal
    let (grpc_result, http_result, _) = tokio::join!(
        grpc_server,
        http_server,
        orchestrator.with_graceful_shutdown(shutdown.cancelled_owned()),
    );

    if let Err(e) = grpc_result {
        tracing::warn!("gRPC server error: {}", e);
    }
    if let Err(e) = http_result {
        tracing::warn!("HTTP server error: {}", e);
    }

    info!("Server stopped");
    Ok(())
}

/// Health check endpoint
async fn health_handler() -> &'static str {
    "OK"
}

/// Readiness check endpoint
async fn ready_handler() -> &'static str {
    "READY"
}

/// Prometheus metrics endpoint
async fn metrics_handler(State(handle): State<PrometheusHandle>) -> String {
    handle.render()
}
