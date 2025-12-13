use clap::Parser;
use color_eyre::Result;

/// Orchestrator Playground CLI
///
/// A CLI tool for testing the orchestrator before building the console service.
#[derive(Parser, Debug)]
#[command(name = "orchestrator-playground")]
#[command(version, about, long_about = None)]
struct Cli {
    /// Enable verbose output
    #[arg(short, long)]
    verbose: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    color_eyre::install()?;

    let cli = Cli::parse();

    if cli.verbose {
        println!("Verbose mode enabled");
    }

    println!("Orchestrator Playground");

    Ok(())
}
