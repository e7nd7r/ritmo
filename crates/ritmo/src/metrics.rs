//! Metrics recording helpers for the orchestrator.
//!
//! Uses the `metrics` facade crate for vendor-agnostic metrics emission.
//! The consumer installs a recorder (Prometheus, OTLP, etc.) to export metrics.
//! Without a recorder installed, all metric calls are no-ops.
//!
//! All metric names are prefixed with a configurable namespace (default: `orchestrator`).

use metrics::{counter, gauge, histogram};

/// Metrics recorder with configurable namespace prefix.
///
/// All metric names are formatted as `{prefix}.{metric_name}`.
///
/// # Example
///
/// ```ignore
/// let metrics = MetricsRecorder::new("myapp");
/// metrics.record_tick(duration, 5);
/// // Emits: myapp.tick.duration_seconds, myapp.tick.total, myapp.pending_dags, myapp.running_dags
/// ```
#[derive(Debug, Clone)]
pub struct MetricsRecorder {
    prefix: String,
}

impl Default for MetricsRecorder {
    fn default() -> Self {
        Self {
            prefix: "orchestrator".to_string(),
        }
    }
}

impl MetricsRecorder {
    /// Create a new MetricsRecorder with the given namespace prefix.
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
        }
    }

    fn name(&self, metric: &str) -> String {
        format!("{}.{}", self.prefix, metric)
    }

    /// Record a scheduler tick (performance only — duration and count).
    pub fn record_tick(&self, duration: std::time::Duration) {
        histogram!(self.name("tick.duration_seconds")).record(duration.as_secs_f64());
        counter!(self.name("tick.total")).increment(1);
    }

    /// Record global DAG backlog from DB counts (called by claimer loop).
    pub fn record_backlog(&self, pending_dags: usize, running_dags: usize) {
        gauge!(self.name("pending_dags")).set(pending_dags as f64);
        gauge!(self.name("running_dags")).set(running_dags as f64);
    }

    /// Record a DAG started.
    pub fn record_dag_started(&self, dag_name: &str) {
        counter!(self.name("dag.started_total"), "dag" => dag_name.to_string()).increment(1);
    }

    /// Record a DAG completed.
    pub fn record_dag_completed(&self, dag_name: &str, duration: std::time::Duration) {
        counter!(self.name("dag.completed_total"), "dag" => dag_name.to_string()).increment(1);
        histogram!(self.name("dag.duration_seconds"), "dag" => dag_name.to_string())
            .record(duration.as_secs_f64());
    }

    /// Record a DAG failed.
    pub fn record_dag_failed(&self, dag_name: &str) {
        counter!(self.name("dag.failed_total"), "dag" => dag_name.to_string()).increment(1);
    }

    /// Record a task dispatched.
    pub fn record_task_dispatched(&self, dag_name: &str, task_name: &str) {
        counter!(
            self.name("task.dispatched_total"),
            "dag" => dag_name.to_string(),
            "task" => task_name.to_string()
        )
        .increment(1);
    }

    /// Record a task completed.
    pub fn record_task_completed(
        &self,
        dag_name: &str,
        task_name: &str,
        duration: std::time::Duration,
    ) {
        counter!(
            self.name("task.completed_total"),
            "dag" => dag_name.to_string(),
            "task" => task_name.to_string()
        )
        .increment(1);
        histogram!(
            self.name("task.duration_seconds"),
            "dag" => dag_name.to_string(),
            "task" => task_name.to_string()
        )
        .record(duration.as_secs_f64());
    }

    /// Record a task failed.
    pub fn record_task_failed(&self, dag_name: &str, task_name: &str) {
        counter!(
            self.name("task.failed_total"),
            "dag" => dag_name.to_string(),
            "task" => task_name.to_string()
        )
        .increment(1);
    }

    /// Record a task retrying.
    pub fn record_task_retrying(&self, dag_name: &str, task_name: &str) {
        counter!(
            self.name("task.retries_total"),
            "dag" => dag_name.to_string(),
            "task" => task_name.to_string()
        )
        .increment(1);
    }

    /// Record executor state.
    pub fn record_executor_state(&self, running: usize, max_concurrency: usize) {
        gauge!(self.name("executor.running_tasks")).set(running as f64);
        gauge!(self.name("executor.max_concurrency")).set(max_concurrency as f64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_default_prefix() {
        let metrics = MetricsRecorder::default();
        assert_eq!(metrics.name("tick.total"), "orchestrator.tick.total");
    }

    #[test]
    fn test_custom_prefix() {
        let metrics = MetricsRecorder::new("myapp");
        assert_eq!(metrics.name("tick.total"), "myapp.tick.total");
    }

    #[test]
    fn test_metrics_do_not_panic_without_recorder() {
        // Without a recorder installed, all metric calls should be no-ops
        let metrics = MetricsRecorder::default();
        metrics.record_tick(Duration::from_millis(50));
        metrics.record_backlog(1, 2);
        metrics.record_dag_started("test_dag");
        metrics.record_dag_completed("test_dag", Duration::from_secs(1));
        metrics.record_dag_failed("test_dag");
        metrics.record_task_dispatched("test_dag", "task_a");
        metrics.record_task_completed("test_dag", "task_a", Duration::from_millis(100));
        metrics.record_task_failed("test_dag", "task_a");
        metrics.record_task_retrying("test_dag", "task_a");
        metrics.record_executor_state(5, 10);
    }
}
