mod bench;
mod cli;
mod config;
mod context;
mod dags;
mod display;
mod observability;
mod pubsub;
mod render;
mod server;

use clap::Parser;
use cli::{Cli, Commands, ExecutionMode};
use color_eyre::Result;
use config::{PlaygroundConfig, StorageConfig};
use context::OrchestratorHandle;
use dags::state::{FakeDatabase, PlaygroundWorkerState};
use pergamini_orchestrator::{LocalExecutorConfig, OrchestratorBuilder, PostgresConfig};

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
            otlp_endpoint,
            log_format,
        } => {
            let config = server::ServerConfig {
                grpc_port: port,
                http_port,
                host,
                otlp_endpoint,
                log_format,
                playground: PlaygroundConfig::from_db(cli.db.clone()),
            };
            server::run(config).await?;
        }

        Commands::Pubsub {
            broker,
            trigger_subject,
            event_subject,
            http_port,
            otlp_endpoint,
            log_format,
        } => {
            let config = pubsub::PubsubConfig {
                broker_url: broker,
                trigger_subject,
                event_prefix: event_subject,
                http_port,
                otlp_endpoint,
                log_format,
                playground: PlaygroundConfig::from_db(cli.db.clone()),
            };
            pubsub::run(config).await?;
        }

        // Client commands
        Commands::List { ref mode } => {
            print_mode(mode);
            let orchestrator = build_orchestrator(mode, cli.db.clone()).await;
            cli::handlers::list::execute(&orchestrator, &cli);
        }

        Commands::Run {
            ref dag,
            ref payload,
            ref mode,
        } => {
            print_mode(mode);
            let orchestrator = build_orchestrator(mode, cli.db.clone()).await;
            cli::handlers::run::execute(&orchestrator, &cli, dag, payload.as_deref()).await;
        }

        Commands::Status {
            ref run_id,
            ref mode,
        } => {
            print_mode(mode);
            let orchestrator = build_orchestrator(mode, cli.db.clone()).await;
            cli::handlers::status::execute(&orchestrator, &cli, run_id).await;
        }

        Commands::Resume {
            ref run_id,
            ref mode,
        } => {
            print_mode(mode);
            let orchestrator = build_orchestrator(mode, cli.db.clone()).await;
            cli::handlers::resume::execute(&orchestrator, &cli, run_id).await;
        }

        Commands::Cancel {
            ref run_id,
            ref mode,
        } => {
            print_mode(mode);
            let orchestrator = build_orchestrator(mode, cli.db.clone()).await;
            cli::handlers::cancel::execute(&orchestrator, &cli, run_id).await;
        }

        Commands::History {
            limit,
            ref dag,
            ref status,
            ref mode,
        } => {
            print_mode(mode);
            let orchestrator = build_orchestrator(mode, cli.db.clone()).await;
            cli::handlers::history::execute(
                &orchestrator,
                &cli,
                limit,
                dag.as_deref(),
                status.as_deref(),
            )
            .await;
        }

        Commands::Trigger {
            ref name,
            ref payload,
            ref mode,
        } => {
            print_mode(mode);
            let _orchestrator = build_orchestrator(mode, cli.db.clone()).await;
            println!("Firing trigger: {}", name);
            if let Some(p) = payload {
                println!("Payload: {}", p);
            }
            todo!("Trigger command not yet implemented")
        }

        // Bench command (pure gRPC client — no local orchestrator needed)
        Commands::Bench {
            dags,
            rate,
            duration,
            scale,
            noise,
            burst,
            host,
            port,
            max_parallelism,
            inputs,
            live,
            summary,
            json,
        } => {
            bench::execute(bench::BenchArgs {
                dags,
                rate,
                duration,
                scale,
                noise,
                burst,
                host,
                port,
                max_parallelism,
                inputs,
                live,
                summary,
                json,
            })
            .await?;
        }

        // Test suite commands
        Commands::Test { suite, ref mode } => {
            print_mode(mode);
            let _orchestrator = build_orchestrator(mode, cli.db.clone()).await;
            println!("Running test suite: {}", suite);
            todo!("Test command not yet implemented")
        }

        // Stress/Chaos commands
        Commands::Stress {
            ref scenario,
            ref mode,
        } => {
            print_mode(mode);
            let _orchestrator = build_orchestrator(mode, cli.db.clone()).await;
            println!("Running stress test: {}", scenario);
            todo!("Stress command not yet implemented")
        }

        Commands::Chaos {
            ref scenario,
            ref mode,
        } => {
            print_mode(mode);
            let _orchestrator = build_orchestrator(mode, cli.db.clone()).await;
            println!("Running chaos test: {}", scenario);
            todo!("Chaos command not yet implemented")
        }
    }

    Ok(())
}

/// Build OrchestratorHandle from execution mode and database URL.
async fn build_orchestrator(
    mode: &cli::ExecutionModeArgs,
    db: Option<String>,
) -> OrchestratorHandle {
    if mode.mode == ExecutionMode::Server {
        eprintln!("Error: Server mode not yet implemented. Use --mode local");
        std::process::exit(1);
    }

    let config = PlaygroundConfig::from_db(db);
    let executor_config =
        LocalExecutorConfig::default().with_max_concurrency(config.max_parallelism);

    let worker_state = PlaygroundWorkerState {
        db: FakeDatabase {
            url: "postgres://fake:fake@localhost/fake".into(),
        },
    };

    let result = match &config.storage {
        StorageConfig::InMemory => OrchestratorBuilder::new()
            .with_worker_state(worker_state)
            .with_memory()
            .with_local_executor(executor_config)
            .await
            .map(|b| OrchestratorHandle::InMemory(b.build())),
        StorageConfig::Postgres { url } => {
            match OrchestratorBuilder::new()
                .with_worker_state(worker_state)
                .with_postgres(PostgresConfig::new(url.clone()))
                .await
            {
                Ok(b) => b
                    .with_local_executor(executor_config)
                    .await
                    .map(|b| OrchestratorHandle::Postgres(b.build())),
                Err(e) => Err(e),
            }
        }
    };

    match result {
        Ok(orchestrator) => orchestrator,
        Err(e) => {
            eprintln!("Error: Failed to create orchestrator: {}", e);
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
