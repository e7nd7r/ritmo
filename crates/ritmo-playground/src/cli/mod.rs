// These comments are also the text of `--help`, where `<peak>` is a placeholder and not HTML.
#![allow(rustdoc::invalid_html_tags)]

pub mod handlers;
pub mod views;

// Re-export OutputFormat for use in main.rs
pub use crate::render::OutputFormat;

use clap::{Parser, Subcommand, ValueEnum};

// Re-export LogFormat for use by server/pubsub modules
pub use crate::observability::LogFormat;

/// Orchestrator Playground CLI
///
/// A CLI tool for testing the orchestrator before building the console service.
/// Supports multiple operational modes: CLI (one-shot), Server (gRPC), Pub/Sub (NATS).
#[derive(Parser, Debug)]
#[command(name = "ritmo-playground")]
#[command(version, about, long_about = None)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,

    /// Enable verbose output
    #[arg(short, long, global = true)]
    pub verbose: bool,

    /// Output format (human, table, json)
    #[arg(short, long, global = true, default_value = "human")]
    pub output: OutputFormat,

    /// Disable colored output
    #[arg(long, global = true)]
    pub no_color: bool,

    /// Database URL (default: from DATABASE_URL env)
    #[arg(long, global = true, env = "DATABASE_URL")]
    pub db: Option<String>,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    // ─────────────────────────────────────────────────────────────────────────────
    // DAEMON COMMANDS
    // ─────────────────────────────────────────────────────────────────────────────
    /// Start gRPC server (Server mode)
    Server {
        /// gRPC port
        #[arg(long, default_value = "50051")]
        port: u16,

        /// HTTP port for health/metrics
        #[arg(long, default_value = "8080")]
        http_port: u16,

        /// Bind address
        #[arg(long, default_value = "0.0.0.0")]
        host: String,

        /// OpenTelemetry OTLP endpoint (e.g., http://localhost:4317)
        #[arg(long)]
        otlp_endpoint: Option<String>,

        /// Log output format
        #[arg(long, default_value = "pretty")]
        log_format: LogFormat,
    },

    /// Start pub/sub listener (Pub/Sub mode)
    Pubsub {
        /// Broker URL
        #[arg(long, default_value = "nats://localhost:4222")]
        broker: String,

        /// Subject for incoming triggers
        #[arg(long, default_value = "triggers.>")]
        trigger_subject: String,

        /// Subject prefix for outgoing events
        #[arg(long, default_value = "events")]
        event_subject: String,

        /// HTTP port for health/metrics
        #[arg(long, default_value = "8080")]
        http_port: u16,

        /// OpenTelemetry OTLP endpoint (e.g., http://localhost:4317)
        #[arg(long)]
        otlp_endpoint: Option<String>,

        /// Log output format
        #[arg(long, default_value = "pretty")]
        log_format: LogFormat,
    },

    // ─────────────────────────────────────────────────────────────────────────────
    // CLIENT COMMANDS
    // ─────────────────────────────────────────────────────────────────────────────
    /// List available test DAGs
    List {
        #[command(flatten)]
        mode: ExecutionModeArgs,
    },

    /// Run a DAG and watch progress
    Run {
        /// DAG name to run
        dag: String,

        /// JSON payload for the DAG
        #[arg(long)]
        payload: Option<String>,

        #[command(flatten)]
        mode: ExecutionModeArgs,
    },

    /// Show execution status
    Status {
        /// Execution ID to check
        run_id: String,

        #[command(flatten)]
        mode: ExecutionModeArgs,
    },

    /// Resume a failed execution
    Resume {
        /// Execution ID to resume
        run_id: String,

        #[command(flatten)]
        mode: ExecutionModeArgs,
    },

    /// Cancel a running execution
    Cancel {
        /// Execution ID to cancel
        run_id: String,

        #[command(flatten)]
        mode: ExecutionModeArgs,
    },

    /// Show recent executions
    History {
        /// Maximum number of entries to show
        #[arg(long, default_value = "10")]
        limit: usize,

        /// Filter by DAG name
        #[arg(long)]
        dag: Option<String>,

        /// Filter by status (pending, running, completed, failed, timed_out, cancelled)
        #[arg(long)]
        status: Option<String>,

        #[command(flatten)]
        mode: ExecutionModeArgs,
    },

    /// Fire a trigger manually
    Trigger {
        /// Trigger name
        name: String,

        /// Trigger payload
        #[arg(long)]
        payload: Option<String>,

        #[command(flatten)]
        mode: ExecutionModeArgs,
    },

    // ─────────────────────────────────────────────────────────────────────────────
    // TEST SUITE COMMANDS
    // ─────────────────────────────────────────────────────────────────────────────
    /// Run test suite scenarios
    Test {
        /// Test suite to run
        suite: TestSuite,

        #[command(flatten)]
        mode: ExecutionModeArgs,
    },

    // ─────────────────────────────────────────────────────────────────────────────
    // BENCH COMMAND
    // ─────────────────────────────────────────────────────────────────────────────
    /// Run load-generation bench against a gRPC server
    Bench {
        /// DAG name(s) — each submission picks one at random
        #[arg(required_unless_present = "inputs")]
        dags: Vec<String>,

        /// Base submission rate in DAGs/minute
        #[arg(long, default_value = "10")]
        rate: f64,

        /// Bench duration (e.g. 1m, 5m, 30m)
        #[arg(long, default_value = "1m")]
        duration: String,

        /// Scale function: constant | linear:<peak> | exp:<peak>
        #[arg(long, default_value = "constant")]
        scale: String,

        /// Noise function: none | sine:<amp>:<period> | sawtooth:<amp>:<period> | spike:<mult>:<period> | random:<amp>
        #[arg(long, default_value = "none")]
        noise: String,

        /// Burst mode: submit N DAGs ASAP, then wait for completion
        #[arg(long)]
        burst: Option<u64>,

        /// Server host
        #[arg(long, default_value = "localhost")]
        host: String,

        /// Server gRPC port
        #[arg(long, default_value = "50051")]
        port: u16,

        /// Concurrent gRPC dispatcher tasks (default: num CPUs)
        #[arg(long)]
        max_parallelism: Option<usize>,

        /// JSONL file with {dag, data} entries (overrides positional DAGs)
        #[arg(long)]
        inputs: Option<String>,

        /// Print live stats to stderr
        #[arg(long)]
        live: bool,

        /// Print summary report at end
        #[arg(long, default_value = "true")]
        summary: bool,

        /// Output summary as JSON
        #[arg(long)]
        json: bool,
    },

    // ─────────────────────────────────────────────────────────────────────────────
    // STRESS/CHAOS COMMANDS
    // ─────────────────────────────────────────────────────────────────────────────
    /// Run stress test (high load)
    Stress {
        /// Stress test scenario
        scenario: String,

        #[command(flatten)]
        mode: ExecutionModeArgs,
    },

    /// Run chaos test (inject failures)
    Chaos {
        /// Chaos test scenario
        scenario: String,

        #[command(flatten)]
        mode: ExecutionModeArgs,
    },
}

/// Execution mode arguments (shared by client commands)
#[derive(Parser, Debug, Clone)]
pub struct ExecutionModeArgs {
    /// Execution mode
    #[arg(long, default_value = "local")]
    pub mode: ExecutionMode,

    /// Server host (for server mode)
    #[arg(long, default_value = "localhost")]
    pub host: String,

    /// Server port (for server mode)
    #[arg(long, default_value = "50051")]
    pub port: u16,
}

/// Execution mode for client commands
#[derive(ValueEnum, Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ExecutionMode {
    /// Execute locally - runs scheduler in-process
    #[default]
    Local,
    /// Execute via gRPC server
    Server,
}

/// Test suite options
#[derive(ValueEnum, Debug, Clone, Copy)]
pub enum TestSuite {
    /// Run basic execution scenarios (5 tests)
    Basic,
    /// Run failure/recovery scenarios (13 tests)
    Recovery,
    /// Run concurrency scenarios (6 tests)
    Concurrency,
    /// Run trigger/dispatcher scenarios (7 tests)
    Triggers,
    /// Run event/messaging scenarios (7 tests)
    Events,
    /// Run DAG versioning scenarios (11 tests)
    Versioning,
    /// Run storage/persistence scenarios (6 tests)
    Storage,
    /// Run executor/worker scenarios (6 tests)
    Executor,
    /// Run API ergonomics scenarios (8 tests, interactive)
    Ergonomics,
    /// Run all test scenarios (~85 tests)
    All,
}

impl std::fmt::Display for TestSuite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TestSuite::Basic => write!(f, "basic"),
            TestSuite::Recovery => write!(f, "recovery"),
            TestSuite::Concurrency => write!(f, "concurrency"),
            TestSuite::Triggers => write!(f, "triggers"),
            TestSuite::Events => write!(f, "events"),
            TestSuite::Versioning => write!(f, "versioning"),
            TestSuite::Storage => write!(f, "storage"),
            TestSuite::Executor => write!(f, "executor"),
            TestSuite::Ergonomics => write!(f, "ergonomics"),
            TestSuite::All => write!(f, "all"),
        }
    }
}
