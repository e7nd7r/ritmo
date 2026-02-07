//! Shared observability initialization for the playground.
//!
//! Configures a layered tracing-subscriber with:
//! - `EnvFilter` for log-level control (via `RUST_LOG`)
//! - `fmt` layer (pretty or JSON format)
//! - Optional OTLP layer for distributed tracing export
//!
//! Also installs a Prometheus metrics recorder and returns a handle
//! for serving the `/metrics` HTTP endpoint.

use clap::ValueEnum;
use metrics_exporter_prometheus::PrometheusHandle;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

/// Log output format.
#[derive(ValueEnum, Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    /// Human-readable colored output (default).
    #[default]
    Pretty,
    /// Structured JSON output for log aggregation.
    Json,
}

/// Configuration for observability initialization.
pub struct ObservabilityConfig {
    /// OTLP gRPC endpoint (e.g., `http://localhost:4317`).
    /// When `None`, OTLP export is disabled.
    pub otlp_endpoint: Option<String>,
    /// Log output format.
    pub log_format: LogFormat,
}

/// Initialize tracing subscriber and Prometheus metrics recorder.
///
/// Returns a `PrometheusHandle` that can be used to serve `/metrics`.
/// The recorder is always installed so library-level `metrics` calls are captured.
pub fn init_observability(config: &ObservabilityConfig) -> PrometheusHandle {
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,pergamini_orchestrator=debug"));

    match (&config.otlp_endpoint, config.log_format) {
        (Some(endpoint), LogFormat::Pretty) => {
            let fmt_layer = tracing_subscriber::fmt::layer().with_target(false);
            let otel_layer = build_otel_layer(endpoint);
            tracing_subscriber::registry()
                .with(env_filter)
                .with(fmt_layer)
                .with(otel_layer)
                .init();
        }
        (Some(endpoint), LogFormat::Json) => {
            let fmt_layer = tracing_subscriber::fmt::layer().with_target(false).json();
            let otel_layer = build_otel_layer(endpoint);
            tracing_subscriber::registry()
                .with(env_filter)
                .with(fmt_layer)
                .with(otel_layer)
                .init();
        }
        (None, LogFormat::Pretty) => {
            let fmt_layer = tracing_subscriber::fmt::layer().with_target(false);
            tracing_subscriber::registry()
                .with(env_filter)
                .with(fmt_layer)
                .init();
        }
        (None, LogFormat::Json) => {
            let fmt_layer = tracing_subscriber::fmt::layer().with_target(false).json();
            tracing_subscriber::registry()
                .with(env_filter)
                .with(fmt_layer)
                .init();
        }
    }

    // Install Prometheus metrics recorder (always active)
    metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
        .expect("failed to install Prometheus recorder")
}

/// Build an OpenTelemetry tracing layer that exports spans via OTLP/gRPC.
fn build_otel_layer<S>(
    endpoint: &str,
) -> tracing_opentelemetry::OpenTelemetryLayer<S, opentelemetry_sdk::trace::Tracer>
where
    S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
{
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry::KeyValue;
    use opentelemetry_otlp::SpanExporter;
    use opentelemetry_otlp::WithExportConfig;
    use opentelemetry_sdk::trace::TracerProvider;
    use opentelemetry_sdk::Resource;

    let exporter = SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .expect("failed to create OTLP span exporter");

    let provider = TracerProvider::builder()
        .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
        .with_resource(Resource::new(vec![KeyValue::new(
            "service.name",
            "orchestrator-playground",
        )]))
        .build();

    let tracer = provider.tracer("orchestrator-playground");
    opentelemetry::global::set_tracer_provider(provider);

    tracing_opentelemetry::layer().with_tracer(tracer)
}
