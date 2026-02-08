//! 3-stage concurrent pipeline: Rate Generator → Dispatcher Pool → Stats Collector.

use std::sync::Arc;
use std::time::{Duration, Instant};

use color_eyre::eyre::{Result, WrapErr};
use tokio::sync::mpsc;
use tonic::transport::Channel;
use tracing::{info, warn};

use super::inputs::{InputSource, Submission};
use super::rate::RateModel;
use super::stats::{BenchStats, CompletionEvent, CompletionStatus};
use super::BenchConfig;

/// gRPC client type alias.
type GrpcClient = crate::server::proto::orchestrator_client::OrchestratorClient<Channel>;

/// Run the bench pipeline.
pub async fn run(config: BenchConfig) -> Result<BenchStats> {
    let endpoint = format!("http://{}:{}", config.host, config.port);
    info!(endpoint = %endpoint, "Connecting to gRPC server");

    // Test connectivity first
    let channel = Channel::from_shared(endpoint.clone())
        .wrap_err("invalid endpoint")?
        .connect()
        .await
        .wrap_err_with(|| format!("failed to connect to gRPC server at {endpoint}"))?;

    let client = GrpcClient::new(channel);

    let parallelism = config.max_parallelism.unwrap_or_else(|| {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
    });

    info!(parallelism = parallelism, "Starting bench pipeline");

    let mut input_source = config.input_source;
    let dag_names = input_source.dag_names();
    let target_desc = config.target_rate_desc.clone();
    let stats = Arc::new(tokio::sync::Mutex::new(BenchStats::new(
        &dag_names,
        target_desc,
    )));

    // Bounded channel: rate generator → dispatcher pool
    let (dispatch_tx, dispatch_rx) = mpsc::channel::<Submission>(64);
    let dispatch_rx = Arc::new(tokio::sync::Mutex::new(dispatch_rx));

    // Unbounded channel: dispatcher pool → stats collector
    let (stats_tx, stats_rx) = mpsc::unbounded_channel::<CompletionEvent>();

    // Stage 1: Rate generator
    let gen_stats = Arc::clone(&stats);
    let generator = tokio::spawn(async move {
        if let Some(burst_count) = config.burst {
            // Burst mode: push all submissions immediately
            for _ in 0..burst_count {
                let sub = input_source.next();
                gen_stats.lock().await.record_submission(&sub.dag);
                if dispatch_tx.send(sub).await.is_err() {
                    break;
                }
            }
        } else {
            // Rate mode: cumulative deficit-based submission
            let model = config
                .rate_model
                .expect("rate model required for rate mode");
            run_rate_generator(&model, &mut input_source, &dispatch_tx, &gen_stats).await;
        }
        drop(dispatch_tx); // Signal dispatchers to drain
        info!("Rate generator finished");
    });

    // Stage 2: Dispatcher pool (N tasks, fire-and-forget with background pollers)
    let mut dispatchers = Vec::new();
    for i in 0..parallelism {
        let rx = Arc::clone(&dispatch_rx);
        let tx = stats_tx.clone();
        let client = client.clone();
        let handle = tokio::spawn(async move {
            run_dispatcher(i, rx, tx, client).await;
        });
        dispatchers.push(handle);
    }
    // Drop our copy so the stats channel closes when all pollers finish
    drop(stats_tx);

    // Stage 3: Stats collector
    let collector_stats = Arc::clone(&stats);
    let live = config.live;
    let collector = tokio::spawn(async move {
        run_stats_collector(stats_rx, &collector_stats, live).await;
    });

    // Wait for everything to complete
    generator.await.wrap_err("rate generator panicked")?;
    for (i, handle) in dispatchers.into_iter().enumerate() {
        handle
            .await
            .wrap_err_with(|| format!("dispatcher {i} panicked"))?;
    }
    collector.await.wrap_err("stats collector panicked")?;

    let final_stats = stats.lock().await.clone();
    Ok(final_stats)
}

/// Rate generator: runs on 100ms ticks, accumulates fractional sends per tick.
async fn run_rate_generator(
    model: &RateModel,
    input_source: &mut InputSource,
    tx: &mpsc::Sender<Submission>,
    stats: &Arc<tokio::sync::Mutex<BenchStats>>,
) {
    let start = Instant::now();
    let tick_secs = 0.1_f64; // 100ms
    let mut fractional: f64 = 0.0;
    let mut interval = tokio::time::interval(Duration::from_millis(100));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        let elapsed = start.elapsed().as_secs_f64();
        if elapsed >= model.duration_secs {
            break;
        }

        // Instantaneous rate (DAGs/min) → fractional DAGs to send this tick
        let rate = model.rate_at(elapsed);
        fractional += rate / 60.0 * tick_secs;

        // Send whole DAGs accumulated so far
        while fractional >= 1.0 {
            let sub = input_source.next();
            stats.lock().await.record_submission(&sub.dag);
            fractional -= 1.0;
            if tx.send(sub).await.is_err() {
                warn!("Dispatch channel closed unexpectedly");
                return;
            }
        }
    }
}

/// Dispatcher: receives submissions, schedules via gRPC, spawns background pollers.
///
/// Each poller holds a clone of `tx`. When all dispatchers exit and all pollers
/// complete, every `tx` clone is dropped, closing the channel and signaling the
/// stats collector to finish.
async fn run_dispatcher(
    id: usize,
    rx: Arc<tokio::sync::Mutex<mpsc::Receiver<Submission>>>,
    tx: mpsc::UnboundedSender<CompletionEvent>,
    mut client: GrpcClient,
) {
    loop {
        let submission = {
            let mut rx = rx.lock().await;
            rx.recv().await
        };

        let Some(submission) = submission else {
            break; // Channel closed
        };

        let submit_time = Instant::now();
        let dag_name = submission.dag.clone();

        // Schedule the DAG via gRPC (fire)
        let payload_str = serde_json::to_string(&submission.payload).unwrap_or_default();
        let schedule_req = crate::server::proto::ScheduleRequest {
            dag_name: submission.dag.clone(),
            payload: payload_str,
        };

        let schedule_result = client.schedule_dag(schedule_req).await;
        let execution_id = match schedule_result {
            Ok(resp) => resp.into_inner().execution_id,
            Err(e) => {
                warn!(dispatcher = id, dag = %dag_name, error = %e, "ScheduleDAG failed");
                let _ = tx.send(CompletionEvent {
                    dag: dag_name,
                    status: CompletionStatus::Failed,
                    latency: submit_time.elapsed(),
                });
                continue;
            }
        };

        // Spawn background poller (forget — don't block the dispatcher)
        let poller_tx = tx.clone();
        let poller_client = client.clone();
        tokio::spawn(async move {
            let status = poll_until_terminal(poller_client, &execution_id, id).await;
            let _ = poller_tx.send(CompletionEvent {
                dag: dag_name,
                status,
                latency: submit_time.elapsed(),
            });
        });
    }
}

/// Poll GetStatus until the execution reaches a terminal state.
async fn poll_until_terminal(
    mut client: GrpcClient,
    execution_id: &str,
    dispatcher_id: usize,
) -> CompletionStatus {
    let mut poll_interval = Duration::from_millis(100);
    let max_poll_interval = Duration::from_secs(2);

    loop {
        tokio::time::sleep(poll_interval).await;

        let req = crate::server::proto::StatusRequest {
            execution_id: execution_id.to_string(),
        };

        match client.get_status(req).await {
            Ok(resp) => {
                let status_str = resp.into_inner().status.to_lowercase();
                match status_str.as_str() {
                    "completed" => return CompletionStatus::Completed,
                    "failed" | "timed_out" => return CompletionStatus::Failed,
                    "cancelled" => return CompletionStatus::Cancelled,
                    _ => {
                        // Still running, increase poll interval with backoff
                        poll_interval = (poll_interval * 2).min(max_poll_interval);
                    }
                }
            }
            Err(e) => {
                warn!(
                    dispatcher = dispatcher_id,
                    execution_id = execution_id,
                    error = %e,
                    "GetStatus failed, retrying"
                );
                poll_interval = (poll_interval * 2).min(max_poll_interval);
            }
        }
    }
}

/// Stats collector: receives completion events and optionally prints live stats.
async fn run_stats_collector(
    mut rx: mpsc::UnboundedReceiver<CompletionEvent>,
    stats: &Arc<tokio::sync::Mutex<BenchStats>>,
    live: bool,
) {
    let mut last_display = Instant::now();
    let display_interval = Duration::from_secs(5);

    while let Some(event) = rx.recv().await {
        stats.lock().await.record_completion(&event);

        if live && last_display.elapsed() >= display_interval {
            let snapshot = stats.lock().await.clone();
            super::stats::print_live_stats(&snapshot);
            last_display = Instant::now();
        }
    }
}
