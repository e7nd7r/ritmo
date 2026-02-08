//! Bench command: load generator for the orchestrator playground.
//!
//! See DES-018 for full design specification.

pub mod inputs;
pub mod rate;
pub mod runner;
pub mod stats;

use std::path::Path;

use color_eyre::eyre::Result;

use inputs::InputSource;
use rate::{NoiseFunction, RateModel, ScaleFunction};

/// Configuration for a bench run, built from CLI args.
pub struct BenchConfig {
    pub host: String,
    pub port: u16,
    pub max_parallelism: Option<usize>,
    pub burst: Option<u64>,
    pub rate_model: Option<RateModel>,
    pub input_source: InputSource,
    pub live: bool,
    pub target_rate_desc: String,
}

/// Raw CLI arguments for the bench command.
pub struct BenchArgs {
    pub dags: Vec<String>,
    pub rate: f64,
    pub duration: String,
    pub scale: String,
    pub noise: String,
    pub burst: Option<u64>,
    pub host: String,
    pub port: u16,
    pub max_parallelism: Option<usize>,
    pub inputs: Option<String>,
    pub live: bool,
    pub summary: bool,
    pub json: bool,
}

/// Build a BenchConfig from CLI arguments and run the bench.
pub async fn execute(args: BenchArgs) -> Result<()> {
    // Build input source
    let input_source = if let Some(ref path) = args.inputs {
        InputSource::from_file(Path::new(path))?
    } else {
        if args.dags.is_empty() {
            return Err(color_eyre::eyre::eyre!(
                "at least one DAG name is required (or use --inputs)"
            ));
        }
        InputSource::faker(args.dags.clone())
    };

    // Build rate model (only for non-burst mode)
    let (rate_model, target_rate_desc) = if let Some(n) = args.burst {
        (None, format!("burst {n}"))
    } else {
        let duration_secs = rate::parse_duration_secs(&args.duration)
            .map_err(|e| color_eyre::eyre::eyre!("invalid --duration: {e}"))?;
        let scale: ScaleFunction = args
            .scale
            .parse()
            .map_err(|e: String| color_eyre::eyre::eyre!("invalid --scale: {e}"))?;
        let noise: NoiseFunction = args
            .noise
            .parse()
            .map_err(|e: String| color_eyre::eyre::eyre!("invalid --noise: {e}"))?;

        let desc = format!("{}/min × {} + {}", args.rate, args.scale, args.noise);

        let model = RateModel {
            base_rate: args.rate,
            scale,
            noise,
            duration_secs,
        };
        (Some(model), desc)
    };

    let config = BenchConfig {
        host: args.host,
        port: args.port,
        max_parallelism: args.max_parallelism,
        burst: args.burst,
        rate_model,
        input_source,
        live: args.live,
        target_rate_desc,
    };

    // Print config summary
    let dag_names = if let Some(ref path) = args.inputs {
        format!("from {path}")
    } else {
        args.dags.join(", ")
    };

    let config_desc = if let Some(n) = args.burst {
        format!(
            "DAGs: {dag_names}  |  Burst: {n}  |  Server: :{}",
            args.port
        )
    } else {
        format!(
            "DAGs: {dag_names}  |  Duration: {}  |  Rate: {}/min  |  Server: :{}\nScale: {}  |  Noise: {}",
            args.duration, args.rate, args.port, args.scale, args.noise
        )
    };

    eprintln!("Starting bench: {}", config_desc.replace('\n', " | "));

    // Run the pipeline
    let final_stats = runner::run(config).await?;

    // Print results
    if args.json {
        stats::print_json_summary(&final_stats);
    } else if args.summary {
        stats::print_summary(&final_stats, &config_desc);
    }

    Ok(())
}
