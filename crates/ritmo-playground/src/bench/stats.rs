//! Stats collection, live display, and summary report using fast-rich.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use fast_rich::console::Console;
use fast_rich::panel::Panel;
use fast_rich::table::Table;

/// Terminal status of a dispatched DAG execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionStatus {
    Completed,
    Failed,
    Cancelled,
}

/// A completion event from the dispatcher pool.
#[derive(Debug, Clone)]
pub struct CompletionEvent {
    pub dag: String,
    pub status: CompletionStatus,
    /// End-to-end latency: submit → terminal state.
    pub latency: Duration,
}

/// Per-DAG statistics.
#[derive(Debug, Default, Clone)]
pub struct DagStats {
    pub submitted: u64,
    pub completed: u64,
    pub failed: u64,
    pub cancelled: u64,
    pub latencies: Vec<Duration>,
}

impl DagStats {
    fn record_completion(&mut self, status: CompletionStatus, latency: Duration) {
        match status {
            CompletionStatus::Completed => self.completed += 1,
            CompletionStatus::Failed => self.failed += 1,
            CompletionStatus::Cancelled => self.cancelled += 1,
        }
        self.latencies.push(latency);
    }

    fn p50(&self) -> Option<Duration> {
        percentile(&self.latencies, 50)
    }

    fn p95(&self) -> Option<Duration> {
        percentile(&self.latencies, 95)
    }

    fn p99(&self) -> Option<Duration> {
        percentile(&self.latencies, 99)
    }
}

/// Overall bench statistics.
#[derive(Debug, Clone)]
pub struct BenchStats {
    pub per_dag: HashMap<String, DagStats>,
    pub dag_order: Vec<String>,
    pub total_submitted: u64,
    pub start_time: Instant,
    pub first_completion: Option<Instant>,
    pub target_rate_desc: String,
}

impl BenchStats {
    pub fn new(dag_names: &[String], target_rate_desc: String) -> Self {
        let mut per_dag = HashMap::new();
        let dag_order = dag_names.to_vec();
        for name in dag_names {
            per_dag.insert(name.clone(), DagStats::default());
        }
        BenchStats {
            per_dag,
            dag_order,
            total_submitted: 0,
            start_time: Instant::now(),
            first_completion: None,
            target_rate_desc,
        }
    }

    pub fn record_submission(&mut self, dag: &str) {
        self.total_submitted += 1;
        self.per_dag.entry(dag.to_string()).or_default().submitted += 1;
    }

    pub fn record_completion(&mut self, event: &CompletionEvent) {
        if self.first_completion.is_none() {
            self.first_completion = Some(Instant::now());
        }
        self.per_dag
            .entry(event.dag.clone())
            .or_default()
            .record_completion(event.status, event.latency);
    }

    pub fn total_completed(&self) -> u64 {
        self.per_dag.values().map(|s| s.completed).sum()
    }

    pub fn total_failed(&self) -> u64 {
        self.per_dag.values().map(|s| s.failed).sum()
    }

    pub fn total_cancelled(&self) -> u64 {
        self.per_dag.values().map(|s| s.cancelled).sum()
    }

    pub fn elapsed(&self) -> Duration {
        self.start_time.elapsed()
    }

    pub fn effective_rate(&self) -> f64 {
        let elapsed_mins = self.elapsed().as_secs_f64() / 60.0;
        if elapsed_mins > 0.0 {
            self.total_completed() as f64 / elapsed_mins
        } else {
            0.0
        }
    }

    pub fn all_latencies(&self) -> Vec<Duration> {
        let mut all: Vec<Duration> = self
            .per_dag
            .values()
            .flat_map(|s| s.latencies.iter().copied())
            .collect();
        all.sort();
        all
    }

    pub fn avg_latency(&self) -> Option<Duration> {
        let all = self.all_latencies();
        if all.is_empty() {
            return None;
        }
        let total: Duration = all.iter().sum();
        Some(total / all.len() as u32)
    }
}

/// Print a live stats snapshot to stderr using fast-rich.
pub fn print_live_stats(stats: &BenchStats) {
    let console = Console::stderr();
    let elapsed = stats.elapsed();

    let mut table = Table::new();
    table.add_column("Metric");
    table.add_column("Value");

    table.add_row_strs(&["Elapsed", &format_duration(elapsed)]);
    table.add_row_strs(&[
        "Rate",
        &format!(
            "{:.1}/min (target: {})",
            stats.effective_rate(),
            stats.target_rate_desc
        ),
    ]);
    table.add_row_strs(&["Submitted", &stats.total_submitted.to_string()]);
    table.add_row_strs(&["Completed", &stats.total_completed().to_string()]);
    table.add_row_strs(&["Failed", &stats.total_failed().to_string()]);

    let all = stats.all_latencies();
    if !all.is_empty() {
        let p50 = percentile(&all, 50).unwrap_or_default();
        let p95 = percentile(&all, 95).unwrap_or_default();
        table.add_row_strs(&[
            "Latency p50/p95",
            &format!("{} / {}", format_duration(p50), format_duration(p95)),
        ]);
    }

    console.print_renderable(&table);
}

/// Render the final summary report to stderr using fast-rich.
pub fn print_summary(stats: &BenchStats, config_desc: &str) {
    let console = Console::stderr();

    // Header panel
    let panel = Panel::new(config_desc.to_string()).title("Bench Summary");
    console.print_renderable(&panel);

    // Per-DAG table
    let mut table = Table::new();
    table.add_column("DAG");
    table.add_column("Submitted");
    table.add_column("Completed");
    table.add_column("Failed");
    table.add_column("p50");
    table.add_column("p95");

    for dag_name in &stats.dag_order {
        if let Some(dag_stats) = stats.per_dag.get(dag_name) {
            let pct = if dag_stats.submitted > 0 {
                format!(" ({}%)", dag_stats.completed * 100 / dag_stats.submitted)
            } else {
                String::new()
            };
            table.add_row_strs(&[
                dag_name,
                &dag_stats.submitted.to_string(),
                &format!("{}{}", dag_stats.completed, pct),
                &dag_stats.failed.to_string(),
                &dag_stats.p50().map_or("-".into(), format_duration),
                &dag_stats.p95().map_or("-".into(), format_duration),
            ]);
        }
    }

    // Total row for multi-DAG
    if stats.dag_order.len() > 1 {
        let all_latencies = stats.all_latencies();
        table.add_row_strs(&[
            "Total",
            &stats.total_submitted.to_string(),
            &stats.total_completed().to_string(),
            &stats.total_failed().to_string(),
            &percentile(&all_latencies, 50).map_or("-".into(), format_duration),
            &percentile(&all_latencies, 95).map_or("-".into(), format_duration),
        ]);
    }

    console.print_renderable(&table);

    // Throughput table
    let mut throughput = Table::new();
    throughput.add_column("Throughput");
    throughput.add_column("");

    throughput.add_row_strs(&[
        "Effective rate",
        &format!("{:.1}/min completed", stats.effective_rate()),
    ]);

    if let Some(avg) = stats.avg_latency() {
        throughput.add_row_strs(&[
            "Avg latency",
            &format!("{} (schedule → done)", format_duration(avg)),
        ]);
    }

    throughput.add_row_strs(&["Wall clock", &format_duration(stats.elapsed())]);

    console.print_renderable(&throughput);

    console.println("");
    console.print("[dim]Executor utilization is visible in Grafana (server-side metric).[/dim]");
}

/// Render summary as JSON to stdout.
pub fn print_json_summary(stats: &BenchStats) {
    let mut per_dag_json = serde_json::Map::new();
    for dag_name in &stats.dag_order {
        if let Some(dag_stats) = stats.per_dag.get(dag_name) {
            per_dag_json.insert(
                dag_name.clone(),
                serde_json::json!({
                    "submitted": dag_stats.submitted,
                    "completed": dag_stats.completed,
                    "failed": dag_stats.failed,
                    "cancelled": dag_stats.cancelled,
                    "p50_ms": dag_stats.p50().map(|d| d.as_millis()),
                    "p95_ms": dag_stats.p95().map(|d| d.as_millis()),
                    "p99_ms": dag_stats.p99().map(|d| d.as_millis()),
                }),
            );
        }
    }

    let all_latencies = stats.all_latencies();
    let summary = serde_json::json!({
        "total_submitted": stats.total_submitted,
        "total_completed": stats.total_completed(),
        "total_failed": stats.total_failed(),
        "total_cancelled": stats.total_cancelled(),
        "effective_rate": stats.effective_rate(),
        "wall_clock_ms": stats.elapsed().as_millis(),
        "avg_latency_ms": stats.avg_latency().map(|d| d.as_millis()),
        "p50_ms": percentile(&all_latencies, 50).map(|d| d.as_millis()),
        "p95_ms": percentile(&all_latencies, 95).map(|d| d.as_millis()),
        "p99_ms": percentile(&all_latencies, 99).map(|d| d.as_millis()),
        "per_dag": per_dag_json,
    });

    println!("{}", serde_json::to_string_pretty(&summary).unwrap());
}

/// Compute a percentile from a slice of durations using linear interpolation.
///
/// `p` is an integer 0–100 (e.g. 50 for p50, 95 for p95).
/// When the rank falls between two indices, interpolates between them.
fn percentile(values: &[Duration], p: u8) -> Option<Duration> {
    debug_assert!(p <= 100, "percentile must be 0–100, got {p}");
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort();
    let rank = (p as f64 / 100.0) * (sorted.len() - 1) as f64;
    let lower = rank.floor() as usize;
    let upper = rank.ceil() as usize;
    if lower == upper {
        Some(sorted[lower])
    } else {
        let frac = rank - lower as f64;
        let lo = sorted[lower].as_secs_f64();
        let hi = sorted[upper].as_secs_f64();
        Some(Duration::from_secs_f64(lo + frac * (hi - lo)))
    }
}

/// Format a duration as human-readable (e.g., "1m30s", "2.3s", "150ms").
pub fn format_duration(d: Duration) -> String {
    let secs = d.as_secs_f64();
    if secs >= 60.0 {
        let mins = secs as u64 / 60;
        let remaining = secs - (mins as f64 * 60.0);
        if remaining > 0.5 {
            format!("{}m{:.0}s", mins, remaining)
        } else {
            format!("{}m", mins)
        }
    } else if secs >= 1.0 {
        format!("{:.1}s", secs)
    } else {
        format!("{}ms", d.as_millis())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_duration() {
        assert_eq!(format_duration(Duration::from_millis(150)), "150ms");
        assert_eq!(format_duration(Duration::from_millis(1500)), "1.5s");
        assert_eq!(format_duration(Duration::from_secs(90)), "1m30s");
        assert_eq!(format_duration(Duration::from_secs(120)), "2m");
    }

    #[test]
    fn test_percentile_exact_indices() {
        // 101 values [0..=100]: rank = p/100 × 100 = p (exact index, no interpolation)
        let values: Vec<Duration> = (0..=100).map(Duration::from_millis).collect();
        assert_eq!(percentile(&values, 50), Some(Duration::from_millis(50)));
        assert_eq!(percentile(&values, 95), Some(Duration::from_millis(95)));
        assert_eq!(percentile(&values, 99), Some(Duration::from_millis(99)));
    }

    #[test]
    fn test_percentile_interpolation() {
        // 4 values: [100, 200, 300, 400]
        // p50: rank = 0.5 * 3 = 1.5 → lerp(200, 300, 0.5) = 250
        let values: Vec<Duration> = vec![100, 200, 300, 400]
            .into_iter()
            .map(Duration::from_millis)
            .collect();
        assert_eq!(percentile(&values, 50), Some(Duration::from_millis(250)));
    }

    #[test]
    fn test_percentile_single_element() {
        let values = vec![Duration::from_millis(42)];
        assert_eq!(percentile(&values, 50), Some(Duration::from_millis(42)));
        assert_eq!(percentile(&values, 99), Some(Duration::from_millis(42)));
    }

    #[test]
    fn test_percentile_empty() {
        let values: Vec<Duration> = vec![];
        assert_eq!(percentile(&values, 50), None);
    }

    #[test]
    fn test_bench_stats() {
        let mut stats = BenchStats::new(&["dag_a".into(), "dag_b".into()], "10/min".into());
        stats.record_submission("dag_a");
        stats.record_submission("dag_b");
        stats.record_completion(&CompletionEvent {
            dag: "dag_a".into(),
            status: CompletionStatus::Completed,
            latency: Duration::from_millis(500),
        });
        assert_eq!(stats.total_submitted, 2);
        assert_eq!(stats.total_completed(), 1);
    }
}
