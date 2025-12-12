//! Common test infrastructure for StorageBackend integration tests.
//!
//! This module provides reusable macros and utilities for testing
//! StorageBackend implementations.

// Allow dead code - this module provides shared test infrastructure
// that may not be used by all test files.
#![allow(dead_code)]

use pergamini_orchestrator::executor::{ExecutorConfig, LocalExecutor};
use pergamini_orchestrator::registry::DagRegistry;
use pergamini_orchestrator::scheduler::{Scheduler, SchedulerConfig};
use pergamini_orchestrator::storage::StorageBackend;
use pergamini_orchestrator::transport::{WebSocketConnector, WebSocketServerTransport};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    LazyLock,
};
use tokio::sync::mpsc;

/// Test document structure used across all backend tests.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TestDoc {
    pub name: String,
    pub value: i32,
    pub active: bool,
}

impl TestDoc {
    pub fn new(name: &str, value: i32, active: bool) -> Self {
        Self {
            name: name.to_string(),
            value,
            active,
        }
    }
}

/// Global counter for unique collection names (ensures test isolation).
static COLLECTION_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Unique run identifier (process ID + timestamp) to isolate test runs.
static RUN_ID: LazyLock<String> = LazyLock::new(|| {
    use std::time::{SystemTime, UNIX_EPOCH};
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    format!("{}_{}", std::process::id(), ts)
});

/// Generate a unique collection name for test isolation.
/// Uses process ID + timestamp + counter to ensure uniqueness across test runs.
pub fn unique_collection(prefix: &str, base: &str) -> String {
    let id = COLLECTION_COUNTER.fetch_add(1, Ordering::SeqCst);
    format!("{}_{}_{}_{}", prefix, base, &*RUN_ID, id)
}

/// Macro to generate backend tests for any StorageBackend implementation.
///
/// This ensures both InMemoryBackend and PostgresBackend pass the same test suite.
/// Each test uses unique collection names to enable parallel execution.
///
/// # Arguments
///
/// * `$mod_name` - The name of the generated test module
/// * `$backend_expr` - An expression that creates the backend instance
/// * `$prefix` - A prefix for collection names (for test isolation between backends)
///
/// # Example
///
/// ```ignore
/// backend_tests!(memory_backend, InMemoryBackend::new(), "mem");
/// backend_tests!(postgres_backend, create_postgres().await, "pg");
/// ```
#[macro_export]
macro_rules! backend_tests {
    ($mod_name:ident, $backend_expr:expr, $prefix:expr) => {
        #[allow(unused_must_use)]
        mod $mod_name {
            use super::*;
            use pergamini_orchestrator::storage::{Filter, FilterBuilder, StorageBackend};
            use serde_json::json;
            use std::time::Duration;
            use $crate::common::{unique_collection, TestDoc};

            async fn create_backend() -> impl StorageBackend {
                $backend_expr
            }

            fn coll(base: &str) -> String {
                unique_collection($prefix, base)
            }

            // =========================================================================
            // CRUD Tests
            // =========================================================================

            #[tokio::test]
            async fn test_set_and_get() {
                let backend = create_backend().await;
                let collection = coll("items");
                let doc = TestDoc::new("test", 42, true);

                backend.set(&collection, "item-1", &doc).await.unwrap();

                let retrieved: Option<TestDoc> = backend.get(&collection, "item-1").await.unwrap();
                assert_eq!(retrieved, Some(doc));
            }

            #[tokio::test]
            async fn test_get_nonexistent_returns_none() {
                let backend = create_backend().await;
                let collection = coll("items");

                let result: Option<TestDoc> =
                    backend.get(&collection, "nonexistent").await.unwrap();
                assert_eq!(result, None);
            }

            #[tokio::test]
            async fn test_get_from_nonexistent_collection() {
                let backend = create_backend().await;
                let collection = coll("nonexistent");

                let result: Option<TestDoc> = backend.get(&collection, "key").await.unwrap();
                assert_eq!(result, None);
            }

            #[tokio::test]
            async fn test_set_overwrites_existing() {
                let backend = create_backend().await;
                let collection = coll("items");

                let doc1 = TestDoc::new("original", 1, true);
                let doc2 = TestDoc::new("updated", 2, false);

                backend.set(&collection, "item-1", &doc1).await.unwrap();
                backend.set(&collection, "item-1", &doc2).await.unwrap();

                let retrieved: Option<TestDoc> = backend.get(&collection, "item-1").await.unwrap();
                assert_eq!(retrieved, Some(doc2));
            }

            #[tokio::test]
            async fn test_delete_existing() {
                let backend = create_backend().await;
                let collection = coll("items");
                let doc = TestDoc::new("test", 42, true);

                backend.set(&collection, "item-1", &doc).await.unwrap();
                let deleted = backend.delete(&collection, "item-1").await.unwrap();

                assert!(deleted);

                let retrieved: Option<TestDoc> = backend.get(&collection, "item-1").await.unwrap();
                assert_eq!(retrieved, None);
            }

            #[tokio::test]
            async fn test_delete_nonexistent() {
                let backend = create_backend().await;
                let collection = coll("items");

                let deleted = backend.delete(&collection, "nonexistent").await.unwrap();
                assert!(!deleted);
            }

            #[tokio::test]
            async fn test_multiple_collections() {
                let backend = create_backend().await;
                let coll1 = coll("items");
                let coll2 = coll("other");

                let doc1 = TestDoc::new("in-items", 1, true);
                let doc2 = TestDoc::new("in-other", 2, false);

                backend.set(&coll1, "key-1", &doc1).await.unwrap();
                backend.set(&coll2, "key-1", &doc2).await.unwrap();

                let from_items: Option<TestDoc> = backend.get(&coll1, "key-1").await.unwrap();
                let from_other: Option<TestDoc> = backend.get(&coll2, "key-1").await.unwrap();

                assert_eq!(from_items, Some(doc1));
                assert_eq!(from_other, Some(doc2));
            }

            // =========================================================================
            // Query Tests
            // =========================================================================

            #[tokio::test]
            async fn test_query_all() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "item-1", &TestDoc::new("a", 1, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-2", &TestDoc::new("b", 2, false))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-3", &TestDoc::new("c", 3, true))
                    .await
                    .unwrap();

                let results: Vec<TestDoc> = backend.query(&collection, &Filter::All).await.unwrap();
                assert_eq!(results.len(), 3);
            }

            #[tokio::test]
            async fn test_query_with_eq_filter() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "item-1", &TestDoc::new("a", 1, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-2", &TestDoc::new("b", 2, false))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-3", &TestDoc::new("c", 3, true))
                    .await
                    .unwrap();

                let filter = Filter::eq("active", json!(true));
                let results: Vec<TestDoc> = backend.query(&collection, &filter).await.unwrap();

                assert_eq!(results.len(), 2);
                assert!(results.iter().all(|d| d.active));
            }

            #[tokio::test]
            async fn test_query_with_and_filter() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "item-1", &TestDoc::new("a", 10, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-2", &TestDoc::new("b", 20, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-3", &TestDoc::new("c", 30, false))
                    .await
                    .unwrap();

                let filter = FilterBuilder::new()
                    .eq("active", json!(true))
                    .gt("value", json!(15))
                    .build();

                let results: Vec<TestDoc> = backend.query(&collection, &filter).await.unwrap();

                assert_eq!(results.len(), 1);
                assert_eq!(results[0].name, "b");
            }

            #[tokio::test]
            async fn test_query_with_or_filter() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "item-1", &TestDoc::new("a", 10, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-2", &TestDoc::new("b", 20, false))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-3", &TestDoc::new("c", 30, false))
                    .await
                    .unwrap();

                let filter = Filter::Or(vec![
                    Filter::eq("name", json!("a")),
                    Filter::eq("name", json!("c")),
                ]);

                let results: Vec<TestDoc> = backend.query(&collection, &filter).await.unwrap();

                assert_eq!(results.len(), 2);
                let names: Vec<_> = results.iter().map(|d| d.name.as_str()).collect();
                assert!(names.contains(&"a"));
                assert!(names.contains(&"c"));
            }

            #[tokio::test]
            async fn test_query_with_in_filter() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "item-1", &TestDoc::new("a", 10, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-2", &TestDoc::new("b", 20, false))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-3", &TestDoc::new("c", 30, true))
                    .await
                    .unwrap();

                let filter = Filter::in_values("value", vec![json!(10), json!(30)]);

                let results: Vec<TestDoc> = backend.query(&collection, &filter).await.unwrap();

                assert_eq!(results.len(), 2);
                let values: Vec<_> = results.iter().map(|d| d.value).collect();
                assert!(values.contains(&10));
                assert!(values.contains(&30));
            }

            #[tokio::test]
            async fn test_query_empty_collection() {
                let backend = create_backend().await;
                let collection = coll("empty");

                let results: Vec<TestDoc> = backend.query(&collection, &Filter::All).await.unwrap();
                assert!(results.is_empty());
            }

            #[tokio::test]
            async fn test_keys_returns_matching_keys() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "item-1", &TestDoc::new("a", 1, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-2", &TestDoc::new("b", 2, false))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-3", &TestDoc::new("c", 3, true))
                    .await
                    .unwrap();

                let filter = Filter::eq("active", json!(true));
                let keys = backend.keys(&collection, &filter).await.unwrap();

                assert_eq!(keys.len(), 2);
                assert!(keys.contains(&"item-1".to_string()));
                assert!(keys.contains(&"item-3".to_string()));
            }

            #[tokio::test]
            async fn test_keys_all() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "a", &TestDoc::new("a", 1, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "b", &TestDoc::new("b", 2, true))
                    .await
                    .unwrap();

                let keys = backend.keys(&collection, &Filter::All).await.unwrap();

                assert_eq!(keys.len(), 2);
                assert!(keys.contains(&"a".to_string()));
                assert!(keys.contains(&"b".to_string()));
            }

            #[tokio::test]
            async fn test_count() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "item-1", &TestDoc::new("a", 1, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-2", &TestDoc::new("b", 2, false))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "item-3", &TestDoc::new("c", 3, true))
                    .await
                    .unwrap();

                let total = backend.count(&collection, &Filter::All).await.unwrap();
                assert_eq!(total, 3);

                let active_count = backend
                    .count(&collection, &Filter::eq("active", json!(true)))
                    .await
                    .unwrap();
                assert_eq!(active_count, 2);
            }

            #[tokio::test]
            async fn test_count_empty_collection() {
                let backend = create_backend().await;
                let collection = coll("nonexistent");

                let count = backend.count(&collection, &Filter::All).await.unwrap();
                assert_eq!(count, 0);
            }

            // =========================================================================
            // Transaction Tests
            // =========================================================================

            #[tokio::test]
            async fn test_transaction_commits_on_success() {
                let backend = create_backend().await;
                let collection = coll("items");

                let coll_clone = collection.clone();
                backend
                    .transaction(|mut tx| {
                        Box::pin(async move {
                            tx.set(&coll_clone, "tx-item", &TestDoc::new("from-tx", 100, true))
                                .await?;
                            Ok(())
                        })
                    })
                    .await
                    .unwrap();

                let retrieved: Option<TestDoc> = backend.get(&collection, "tx-item").await.unwrap();
                assert_eq!(retrieved, Some(TestDoc::new("from-tx", 100, true)));
            }

            #[tokio::test]
            async fn test_transaction_sees_own_writes() {
                let backend = create_backend().await;
                let collection = coll("items");

                let coll_clone = collection.clone();
                let result: i32 = backend
                    .transaction(|mut tx| {
                        Box::pin(async move {
                            tx.set(&coll_clone, "temp", &TestDoc::new("temp", 42, true))
                                .await?;

                            // Read back within same transaction
                            let doc: Option<TestDoc> = tx.get(&coll_clone, "temp").await?;
                            Ok(doc.map(|d| d.value).unwrap_or(0))
                        })
                    })
                    .await
                    .unwrap();

                assert_eq!(result, 42);
            }

            #[tokio::test]
            async fn test_transaction_delete() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(
                        &collection,
                        "to-delete",
                        &TestDoc::new("delete-me", 1, true),
                    )
                    .await
                    .unwrap();

                let coll_clone = collection.clone();
                backend
                    .transaction(|mut tx| {
                        Box::pin(async move {
                            let deleted = tx.delete(&coll_clone, "to-delete").await?;
                            assert!(deleted);
                            Ok(())
                        })
                    })
                    .await
                    .unwrap();

                let retrieved: Option<TestDoc> =
                    backend.get(&collection, "to-delete").await.unwrap();
                assert_eq!(retrieved, None);
            }

            #[tokio::test]
            async fn test_transaction_query() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "a", &TestDoc::new("a", 1, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "b", &TestDoc::new("b", 2, false))
                    .await
                    .unwrap();

                let coll_clone = collection.clone();
                let results: Vec<TestDoc> = backend
                    .transaction(|mut tx| {
                        Box::pin(async move {
                            tx.query(&coll_clone, &Filter::eq("active", json!(true)))
                                .await
                        })
                    })
                    .await
                    .unwrap();

                assert_eq!(results.len(), 1);
                assert_eq!(results[0].name, "a");
            }

            #[tokio::test]
            async fn test_transaction_keys() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "key-a", &TestDoc::new("a", 1, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "key-b", &TestDoc::new("b", 2, true))
                    .await
                    .unwrap();

                let coll_clone = collection.clone();
                let keys: Vec<String> = backend
                    .transaction(|mut tx| {
                        Box::pin(async move { tx.keys(&coll_clone, &Filter::All).await })
                    })
                    .await
                    .unwrap();

                assert_eq!(keys.len(), 2);
            }

            #[tokio::test]
            async fn test_transaction_count() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "a", &TestDoc::new("a", 1, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "b", &TestDoc::new("b", 2, true))
                    .await
                    .unwrap();
                backend
                    .set(&collection, "c", &TestDoc::new("c", 3, false))
                    .await
                    .unwrap();

                let coll_clone = collection.clone();
                let count: u64 = backend
                    .transaction(|mut tx| {
                        Box::pin(async move { tx.count(&coll_clone, &Filter::All).await })
                    })
                    .await
                    .unwrap();

                assert_eq!(count, 3);
            }

            #[tokio::test]
            async fn test_transaction_exists() {
                let backend = create_backend().await;
                let collection = coll("items");

                backend
                    .set(&collection, "exists", &TestDoc::new("a", 1, true))
                    .await
                    .unwrap();

                let coll_clone = collection.clone();
                let (exists, not_exists): (bool, bool) = backend
                    .transaction(|mut tx| {
                        Box::pin(async move {
                            let e = tx.exists(&coll_clone, "exists").await?;
                            let ne = tx.exists(&coll_clone, "not-exists").await?;
                            Ok((e, ne))
                        })
                    })
                    .await
                    .unwrap();

                assert!(exists);
                assert!(!not_exists);
            }

            // =========================================================================
            // Lock Tests
            // =========================================================================

            #[tokio::test]
            async fn test_lock_acquisition() {
                let backend = create_backend().await;
                let lock_key = coll("lock");

                let guard = backend
                    .lock(&lock_key, Duration::from_secs(5))
                    .await
                    .unwrap();
                assert!(guard.is_held());
            }

            #[tokio::test]
            async fn test_lock_released_on_drop() {
                let backend = create_backend().await;
                let lock_key = coll("lock");

                {
                    let _guard = backend
                        .lock(&lock_key, Duration::from_secs(5))
                        .await
                        .unwrap();
                    // Lock is held here
                }
                // Lock should be released after drop

                // Give the async release task time to complete
                tokio::time::sleep(Duration::from_millis(50)).await;

                // Should be able to acquire again
                let guard = backend
                    .try_lock(&lock_key, Duration::from_secs(5))
                    .await
                    .unwrap();
                assert!(guard.is_some());
            }

            #[tokio::test]
            async fn test_try_lock_returns_none_if_held() {
                let backend = create_backend().await;
                let lock_key = coll("lock");

                let _guard = backend
                    .lock(&lock_key, Duration::from_secs(5))
                    .await
                    .unwrap();

                let try_result = backend
                    .try_lock(&lock_key, Duration::from_secs(5))
                    .await
                    .unwrap();
                assert!(try_result.is_none());
            }

            #[tokio::test]
            async fn test_try_lock_success_when_free() {
                let backend = create_backend().await;
                let lock_key = coll("lock");

                let guard = backend
                    .try_lock(&lock_key, Duration::from_secs(5))
                    .await
                    .unwrap();
                assert!(guard.is_some());
                assert!(guard.unwrap().is_held());
            }

            #[tokio::test]
            async fn test_explicit_lock_release() {
                let backend = create_backend().await;
                let lock_key = coll("lock");

                let guard = backend
                    .lock(&lock_key, Duration::from_secs(5))
                    .await
                    .unwrap();
                assert!(guard.is_held());

                guard.release().await;

                // Give the async release task time to complete
                tokio::time::sleep(Duration::from_millis(50)).await;

                // Should be able to acquire again
                let new_guard = backend
                    .try_lock(&lock_key, Duration::from_secs(5))
                    .await
                    .unwrap();
                assert!(new_guard.is_some());
            }

            #[tokio::test]
            async fn test_different_keys_independent_locks() {
                let backend = create_backend().await;
                let lock_a = coll("lock_a");
                let lock_b = coll("lock_b");

                let guard1 = backend.lock(&lock_a, Duration::from_secs(5)).await.unwrap();
                let guard2 = backend.lock(&lock_b, Duration::from_secs(5)).await.unwrap();

                assert!(guard1.is_held());
                assert!(guard2.is_held());
            }
        }
    };
}

// =============================================================================
// Scheduler Test Helpers
// =============================================================================

/// Global counter for unique WebSocket ports
static PORT_COUNTER: AtomicU64 = AtomicU64::new(19000);

/// Get a unique port for WebSocket server
fn next_port() -> u16 {
    PORT_COUNTER.fetch_add(1, Ordering::SeqCst) as u16
}

/// Find an available port by trying to bind, incrementing if unavailable.
async fn find_available_port() -> (WebSocketServerTransport, String) {
    loop {
        let port = next_port();
        let addr = format!("127.0.0.1:{}", port);

        match WebSocketServerTransport::bind(&addr).await {
            Ok(transport) => {
                let ws_url = format!("ws://{}", addr);
                return (transport, ws_url);
            }
            Err(_) => {
                // Port unavailable, try next one
                continue;
            }
        }
    }
}

/// Create a scheduler with WebSocket-based LocalExecutor for integration tests.
///
/// Returns the scheduler. The WebSocket server is started on an available port.
pub async fn create_test_scheduler<B: StorageBackend>(
    backend: B,
) -> Scheduler<B, LocalExecutor<WebSocketServerTransport, WebSocketConnector>> {
    let (transport, ws_url) = find_available_port().await;

    // Create connector for workers
    let connector = WebSocketConnector::new(&ws_url);

    // Create executor with event channel
    let registry = Arc::new(DagRegistry::new());
    let (event_tx, _event_rx) = mpsc::channel(100);

    let executor = LocalExecutor::new(
        ExecutorConfig::default(),
        transport,
        connector,
        registry,
        event_tx,
    )
    .await
    .expect("Failed to create executor");

    Scheduler::new(backend, executor, SchedulerConfig::default())
}

/// Tests that are backend-specific due to implementation differences.
/// InMemoryBackend does NOT support transaction rollback (by design).
/// PostgresBackend supports proper rollback via sqlx transactions.
///
/// # Arguments
///
/// * `$mod_name` - The name of the generated test module
/// * `$backend_expr` - An expression that creates the backend instance
/// * `$prefix` - A prefix for collection names (for test isolation between backends)
#[macro_export]
macro_rules! rollback_tests {
    ($mod_name:ident, $backend_expr:expr, $prefix:expr) => {
        mod $mod_name {
            use super::*;
            use pergamini_orchestrator::storage::StorageBackend;
            use $crate::common::{unique_collection, TestDoc};

            async fn create_backend() -> impl StorageBackend {
                $backend_expr
            }

            fn coll(base: &str) -> String {
                unique_collection($prefix, base)
            }

            #[tokio::test]
            async fn test_transaction_rollback_on_error() {
                let backend = create_backend().await;
                let collection = coll("items");

                // Set initial value
                backend
                    .set(&collection, "existing", &TestDoc::new("original", 1, true))
                    .await
                    .unwrap();

                // Transaction that fails
                let coll_clone = collection.clone();
                let result: Result<(), _> = backend
                    .transaction(|mut tx| {
                        Box::pin(async move {
                            tx.set(&coll_clone, "existing", &TestDoc::new("modified", 2, false))
                                .await?;
                            // Simulate error
                            Err(pergamini_orchestrator::storage::StorageError::Backend(
                                "simulated error".into(),
                            ))
                        })
                    })
                    .await;

                assert!(result.is_err());

                // Original value should remain (rollback worked)
                let retrieved: Option<TestDoc> =
                    backend.get(&collection, "existing").await.unwrap();
                assert_eq!(retrieved, Some(TestDoc::new("original", 1, true)));
            }
        }
    };
}
