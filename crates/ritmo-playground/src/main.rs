mod cli;
mod config;
mod context;
mod dags;
mod display;
mod pubsub;
mod render;

use clap::Parser;
use cli::{Cli, Commands, ExecutionMode};
use color_eyre::Result;
use config::PlaygroundConfig;
use context::AppContext;

#[tokio::main]
async fn main() -> Result<()> {
    color_eyre::install()?;

    let cli = Cli::parse();

    if cli.verbose {
        eprintln!("Verbose mode enabled");
    }

    match cli.command {
        // Daemon commands (don't need AppContext)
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
            let config = pubsub::PubsubConfig {
                broker_url: broker,
                trigger_subject,
                event_prefix: event_subject,
                playground: PlaygroundConfig::from_db(cli.db.clone()),
            };
            pubsub::run(config).await?;
        }

        // Client commands
        Commands::List { ref mode } => {
            print_mode(mode);
            let ctx = build_context(mode, cli.db.clone()).await;
            cli::handlers::list::execute(&ctx, &cli);
        }

        Commands::Run {
            ref dag,
            ref payload,
            ref mode,
        } => {
            print_mode(mode);
            let ctx = build_context(mode, cli.db.clone()).await;
            cli::handlers::run::execute(&ctx, &cli, dag, payload.as_deref()).await;
        }

        Commands::Status {
            ref run_id,
            ref mode,
        } => {
            print_mode(mode);
            let ctx = build_context(mode, cli.db.clone()).await;
            cli::handlers::status::execute(&ctx, &cli, run_id).await;
        }

        Commands::Resume {
            ref run_id,
            ref mode,
        } => {
            print_mode(mode);
            let ctx = build_context(mode, cli.db.clone()).await;
            cli::handlers::resume::execute(&ctx, &cli, run_id).await;
        }

        Commands::Cancel {
            ref run_id,
            ref mode,
        } => {
            print_mode(mode);
            let ctx = build_context(mode, cli.db.clone()).await;
            cli::handlers::cancel::execute(&ctx, &cli, run_id).await;
        }

        Commands::History {
            limit,
            ref dag,
            ref status,
            ref mode,
        } => {
            print_mode(mode);
            let ctx = build_context(mode, cli.db.clone()).await;
            cli::handlers::history::execute(&ctx, &cli, limit, dag.as_deref(), status.as_deref())
                .await;
        }

        Commands::Trigger {
            ref name,
            ref payload,
            ref mode,
        } => {
            print_mode(mode);
            let _ctx = build_context(mode, cli.db.clone()).await;
            println!("Firing trigger: {}", name);
            if let Some(p) = payload {
                println!("Payload: {}", p);
            }
            todo!("Trigger command not yet implemented")
        }

        // Test suite commands
        Commands::Test { suite, ref mode } => {
            print_mode(mode);
            let _ctx = build_context(mode, cli.db.clone()).await;
            println!("Running test suite: {}", suite);
            todo!("Test command not yet implemented")
        }

        // Stress/Chaos commands
        Commands::Stress {
            ref scenario,
            ref mode,
        } => {
            print_mode(mode);
            let _ctx = build_context(mode, cli.db.clone()).await;
            println!("Running stress test: {}", scenario);
            todo!("Stress command not yet implemented")
        }

        Commands::Chaos {
            ref scenario,
            ref mode,
        } => {
            print_mode(mode);
            let _ctx = build_context(mode, cli.db.clone()).await;
            println!("Running chaos test: {}", scenario);
            todo!("Chaos command not yet implemented")
        }
    }

    Ok(())
}

/// Build AppContext from execution mode and database URL.
async fn build_context(mode: &cli::ExecutionModeArgs, db: Option<String>) -> AppContext {
    if mode.mode == ExecutionMode::Server {
        eprintln!("Error: Server mode not yet implemented. Use --mode local");
        std::process::exit(1);
    }

    let config = PlaygroundConfig::from_db(db);
    match AppContext::from(config).await {
        Ok(ctx) => ctx,
        Err(e) => {
            eprintln!("Error: Failed to create context: {}", e);
            std::process::exit(1);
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
