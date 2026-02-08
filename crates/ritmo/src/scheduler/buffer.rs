//! Execution buffer for event-driven scheduling.
//!
//! The `ExecutionBuffer` replaces the O(N) `list_non_terminal()` polling loop
//! with an O(log N) event-driven model. It tracks all executions owned by this
//! process and maintains a ready queue ordered by creation time (oldest first).
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────┐
//! │              ExecutionBuffer                      │
//! │                                                   │
//! │  owned: HashMap<ExecutionId, OwnedExecution>     │
//! │  ready: BTreeSet<(DateTime, ExecutionId)>        │
//! │                                                   │
//! │  Owned = all executions this process is           │
//! │          responsible for                          │
//! │  Ready = subset that needs ticking NOW            │
//! └─────────────────────────────────────────────────┘
//! ```
//!
//! # Notification
//!
//! The buffer uses `tokio::sync::Notify` to wake the tick loop when new
//! ready entries are added (same pattern as `EventReceiver` in executor).

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio::sync::Notify;

use super::config::BufferConfig;
use super::ExecutionId;
use crate::state::DagStatus;

/// A DAG execution owned by this process.
#[derive(Debug, Clone)]
pub struct OwnedExecution {
    /// Name of the DAG being executed.
    pub dag_name: String,
    /// When the execution was created (used for oldest-first ordering).
    pub created_at: DateTime<Utc>,
    /// Current execution status.
    pub status: DagStatus,
}

/// In-memory buffer of executions owned by this scheduler process.
///
/// Provides O(log n) insert/poll via `BTreeSet` and O(1) lookup via `HashMap`.
/// The tick loop blocks until `mark_ready` or `insert` adds work.
#[derive(Debug)]
pub struct ExecutionBuffer {
    /// All executions owned by this process.
    owned: HashMap<ExecutionId, OwnedExecution>,

    /// Subset of owned executions that need ticking, ordered oldest-first.
    /// `BTreeSet` provides O(log n) insert, O(1) `pop_first`, and automatic dedup.
    ready: BTreeSet<(DateTime<Utc>, ExecutionId)>,

    /// Notifier to wake the tick loop when ready entries are added.
    notify: Arc<Notify>,

    /// Maximum number of executions to own concurrently.
    max_size: usize,
}

impl ExecutionBuffer {
    /// Create a new buffer from configuration.
    pub fn new(config: &BufferConfig) -> Self {
        Self {
            owned: HashMap::new(),
            ready: BTreeSet::new(),
            notify: Arc::new(Notify::new()),
            max_size: config.max_size,
        }
    }

    /// Add a newly claimed or scheduled execution.
    ///
    /// The execution is immediately marked as ready (needs initial tick).
    pub fn insert(&mut self, exec_id: ExecutionId, execution: OwnedExecution) {
        let created_at = execution.created_at;
        self.owned.insert(exec_id, execution);
        self.ready.insert((created_at, exec_id));
        self.notify.notify_one();
    }

    /// Remove a terminal execution from the buffer.
    ///
    /// The ready set is cleaned lazily — `poll` skips entries whose
    /// execution has been removed from `owned`.
    pub fn remove(&mut self, exec_id: &ExecutionId) {
        if let Some(entry) = self.owned.remove(exec_id) {
            self.ready.remove(&(entry.created_at, *exec_id));
        }
    }

    /// Mark an execution as needing a tick.
    ///
    /// `BTreeSet` deduplicates — calling this twice for the same execution
    /// is a no-op (already in the ready set).
    pub fn mark_ready(&mut self, exec_id: ExecutionId) {
        if let Some(entry) = self.owned.get(&exec_id) {
            self.ready.insert((entry.created_at, exec_id));
            self.notify.notify_one();
        }
    }

    /// Pop the oldest ready execution for ticking.
    ///
    /// Skips entries that have been removed from `owned` (lazy cleanup).
    /// Returns `None` if no ready work exists.
    pub fn poll(&mut self) -> Option<ExecutionId> {
        while let Some((_, exec_id)) = self.ready.pop_first() {
            if self.owned.contains_key(&exec_id) {
                return Some(exec_id);
            }
            // Entry was removed — skip and try next
        }
        None
    }

    /// How many more executions can this buffer accept?
    pub fn available_capacity(&self) -> usize {
        self.max_size.saturating_sub(self.owned.len())
    }

    /// Number of owned executions.
    pub fn len(&self) -> usize {
        self.owned.len()
    }

    /// Whether the buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.owned.is_empty()
    }

    /// Check if an execution is owned by this buffer.
    pub fn contains(&self, exec_id: &ExecutionId) -> bool {
        self.owned.contains_key(exec_id)
    }

    /// Get the `Notify` handle for use in `tokio::select!`.
    pub fn notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    /// Update the status of an owned execution.
    pub fn update_status(&mut self, exec_id: &ExecutionId, status: DagStatus) {
        if let Some(entry) = self.owned.get_mut(exec_id) {
            entry.status = status;
        }
    }

    /// Get a reference to an owned execution.
    pub fn get(&self, exec_id: &ExecutionId) -> Option<&OwnedExecution> {
        self.owned.get(exec_id)
    }

    /// Number of entries in the ready queue.
    pub fn ready_count(&self) -> usize {
        self.ready.len()
    }

    /// Count owned executions by pending vs non-pending status.
    ///
    /// Returns `(pending_count, non_pending_count)`. Used by the tick loop
    /// to derive metrics without querying the database.
    pub fn count_by_status(&self) -> (usize, usize) {
        let pending = self
            .owned
            .values()
            .filter(|e| e.status == DagStatus::Pending)
            .count();
        (pending, self.owned.len() - pending)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn make_config(max_size: usize) -> BufferConfig {
        BufferConfig {
            max_size,
            ..BufferConfig::default()
        }
    }

    fn make_execution(dag_name: &str, created_at: DateTime<Utc>) -> OwnedExecution {
        OwnedExecution {
            dag_name: dag_name.to_string(),
            created_at,
            status: DagStatus::Pending,
        }
    }

    #[test]
    fn test_insert_marks_ready() {
        let config = make_config(10);
        let mut buffer = ExecutionBuffer::new(&config);
        let id = Uuid::now_v7();
        let exec = make_execution("test-dag", Utc::now());

        buffer.insert(id, exec);

        assert_eq!(buffer.len(), 1);
        assert_eq!(buffer.ready_count(), 1);
        assert_eq!(buffer.poll(), Some(id));
        assert_eq!(buffer.ready_count(), 0);
    }

    #[test]
    fn test_poll_returns_oldest_first() {
        let config = make_config(10);
        let mut buffer = ExecutionBuffer::new(&config);

        let t1 = Utc::now() - chrono::Duration::seconds(30);
        let t2 = Utc::now() - chrono::Duration::seconds(20);
        let t3 = Utc::now() - chrono::Duration::seconds(10);

        let id1 = Uuid::now_v7();
        let id2 = Uuid::now_v7();
        let id3 = Uuid::now_v7();

        // Insert in reverse order — oldest should still come out first
        buffer.insert(id3, make_execution("dag-3", t3));
        buffer.insert(id1, make_execution("dag-1", t1));
        buffer.insert(id2, make_execution("dag-2", t2));

        assert_eq!(buffer.poll(), Some(id1));
        assert_eq!(buffer.poll(), Some(id2));
        assert_eq!(buffer.poll(), Some(id3));
        assert_eq!(buffer.poll(), None);
    }

    #[test]
    fn test_poll_skips_removed() {
        let config = make_config(10);
        let mut buffer = ExecutionBuffer::new(&config);

        let id1 = Uuid::now_v7();
        let id2 = Uuid::now_v7();

        let t1 = Utc::now() - chrono::Duration::seconds(20);
        let t2 = Utc::now() - chrono::Duration::seconds(10);

        buffer.insert(id1, make_execution("dag-1", t1));
        buffer.insert(id2, make_execution("dag-2", t2));

        // Remove the oldest — poll should skip it
        buffer.remove(&id1);

        assert_eq!(buffer.poll(), Some(id2));
        assert_eq!(buffer.poll(), None);
    }

    #[test]
    fn test_available_capacity() {
        let config = make_config(3);
        let mut buffer = ExecutionBuffer::new(&config);

        assert_eq!(buffer.available_capacity(), 3);

        buffer.insert(Uuid::now_v7(), make_execution("dag-1", Utc::now()));
        assert_eq!(buffer.available_capacity(), 2);

        buffer.insert(Uuid::now_v7(), make_execution("dag-2", Utc::now()));
        buffer.insert(Uuid::now_v7(), make_execution("dag-3", Utc::now()));
        assert_eq!(buffer.available_capacity(), 0);
    }

    #[test]
    fn test_mark_ready_deduplicates() {
        let config = make_config(10);
        let mut buffer = ExecutionBuffer::new(&config);

        let id = Uuid::now_v7();
        buffer.insert(id, make_execution("dag", Utc::now()));

        // Already ready from insert. Mark again — should not duplicate.
        buffer.mark_ready(id);
        buffer.mark_ready(id);

        assert_eq!(buffer.ready_count(), 1);
        assert_eq!(buffer.poll(), Some(id));
        assert_eq!(buffer.poll(), None);
    }

    #[test]
    fn test_poll_empty() {
        let config = make_config(10);
        let mut buffer = ExecutionBuffer::new(&config);

        assert_eq!(buffer.poll(), None);
        assert!(buffer.is_empty());
    }

    #[test]
    fn test_update_status() {
        let config = make_config(10);
        let mut buffer = ExecutionBuffer::new(&config);

        let id = Uuid::now_v7();
        buffer.insert(id, make_execution("dag", Utc::now()));

        assert_eq!(buffer.get(&id).unwrap().status, DagStatus::Pending);

        buffer.update_status(&id, DagStatus::Running);
        assert_eq!(buffer.get(&id).unwrap().status, DagStatus::Running);
    }

    #[test]
    fn test_contains() {
        let config = make_config(10);
        let mut buffer = ExecutionBuffer::new(&config);

        let id = Uuid::now_v7();
        assert!(!buffer.contains(&id));

        buffer.insert(id, make_execution("dag", Utc::now()));
        assert!(buffer.contains(&id));

        buffer.remove(&id);
        assert!(!buffer.contains(&id));
    }

    #[test]
    fn test_mark_ready_ignores_unknown() {
        let config = make_config(10);
        let mut buffer = ExecutionBuffer::new(&config);

        // Marking a non-existent execution should be a no-op
        buffer.mark_ready(Uuid::now_v7());
        assert_eq!(buffer.ready_count(), 0);
    }

    #[test]
    fn test_remove_cleans_ready_set() {
        let config = make_config(10);
        let mut buffer = ExecutionBuffer::new(&config);

        let id = Uuid::now_v7();
        buffer.insert(id, make_execution("dag", Utc::now()));
        assert_eq!(buffer.ready_count(), 1);

        buffer.remove(&id);
        assert_eq!(buffer.ready_count(), 0);
        assert_eq!(buffer.poll(), None);
    }
}
