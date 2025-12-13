mod cli;
mod display;
mod runner;

use clap::Parser;
use cli::{Cli, Commands, ExecutionMode};
use color_eyre::Result;

#[tokio::main]
async fn main() -> Result<()> {
    color_eyre::install()?;

    let cli = Cli::parse();

    if cli.verbose {
        eprintln!("Verbose mode enabled");
    }

    match cli.command {
        // Daemon commands
        Commands::Server {
            port,
            http_port,
            host,
        } => {
            println!("Starting gRPC server on {}:{}", host, port);
            println!("HTTP server (health/metrics) on {}:{}", host, http_port);
            todo!("Server mode not yet implemented")
        }

        Commands::Pubsub {
            broker,
            trigger_subject,
            event_subject,
        } => {
            println!("Connecting to NATS broker: {}", broker);
            println!("Subscribing to triggers: {}", trigger_subject);
            println!("Publishing events to: {}", event_subject);
            todo!("Pub/Sub mode not yet implemented")
        }

        // Client commands
        Commands::List { mode } => {
            print_mode(&mode);
            todo!("List command not yet implemented")
        }

        Commands::Run { dag, payload, mode } => {
            print_mode(&mode);
            println!("Running DAG: {}", dag);
            if let Some(p) = &payload {
                println!("Payload: {}", p);
            }
            todo!("Run command not yet implemented")
        }

        Commands::Status { run_id, mode } => {
            print_mode(&mode);
            println!("Checking status for: {}", run_id);
            todo!("Status command not yet implemented")
        }

        Commands::Resume { run_id, mode } => {
            print_mode(&mode);
            println!("Resuming execution: {}", run_id);
            todo!("Resume command not yet implemented")
        }

        Commands::Cancel { run_id, mode } => {
            print_mode(&mode);
            println!("Cancelling execution: {}", run_id);
            todo!("Cancel command not yet implemented")
        }

        Commands::History { limit, mode } => {
            print_mode(&mode);
            println!("Showing last {} executions", limit);
            todo!("History command not yet implemented")
        }

        Commands::Trigger {
            name,
            payload,
            mode,
        } => {
            print_mode(&mode);
            println!("Firing trigger: {}", name);
            if let Some(p) = &payload {
                println!("Payload: {}", p);
            }
            todo!("Trigger command not yet implemented")
        }

        // Test suite commands
        Commands::Test { suite, mode } => {
            print_mode(&mode);
            println!("Running test suite: {}", suite);
            todo!("Test command not yet implemented")
        }

        // Stress/Chaos commands
        Commands::Stress { scenario, mode } => {
            print_mode(&mode);
            println!("Running stress test: {}", scenario);
            todo!("Stress command not yet implemented")
        }

        Commands::Chaos { scenario, mode } => {
            print_mode(&mode);
            println!("Running chaos test: {}", scenario);
            todo!("Chaos command not yet implemented")
        }
    }
}

fn print_mode(mode: &cli::ExecutionModeArgs) {
    match mode.mode {
        ExecutionMode::Local => {
            eprintln!("Mode: local (in-process scheduler)");
        }
        ExecutionMode::Server => {
            eprintln!("Mode: server ({}:{})", mode.host, mode.port);
        }
    }
}
