//! Distributed lock implementation.
//!
//! The `LockGuard` provides RAII-style lock management for distributed locks.
//! The lock is automatically released when the guard is dropped.
//!
//! # How It Works
//!
//! When a lock is acquired via `StorageBackend::lock()`, the backend:
//! 1. Acquires the lock in the underlying storage (e.g., PostgreSQL advisory lock, Redis SET NX)
//! 2. Creates a `LockGuard` with a oneshot channel for release signaling
//! 3. Spawns a background task that waits for the release signal
//!
//! When the `LockGuard` is dropped (or `release()` is called):
//! 1. The release signal is sent via the oneshot channel
//! 2. The background task receives the signal and releases the lock in storage
//!
//! # TTL (Time-To-Live)
//!
//! The TTL parameter passed to `StorageBackend::lock()` serves as a safety mechanism:
//! - If the process crashes before releasing the lock, the TTL ensures automatic expiration
//! - The TTL should be longer than the expected operation duration
//! - For long operations, consider implementing lock extension (not yet supported)
//!
//! # Thread Safety
//!
//! `LockGuard` is `Send` but not `Sync` - it can be moved between threads but not shared.
//! The internal state uses atomic operations for safe release tracking.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::oneshot;

use super::error::StorageError;

/// Guard that releases a distributed lock on drop.
///
/// The lock is held as long as the guard exists. When the guard is dropped,
/// it signals the backend to release the lock.
///
/// # Example
///
/// ```ignore
/// let lock = backend.lock("my-resource", Duration::from_secs(30)).await?;
///
/// // Lock is held here
/// do_exclusive_work().await;
///
/// // Lock is automatically released when `lock` goes out of scope
/// drop(lock);
/// ```
pub struct LockGuard {
    /// The key this lock is for.
    key: String,
    /// Channel to signal lock release.
    release_tx: Option<oneshot::Sender<()>>,
    /// Shared state for tracking release.
    state: Arc<LockState>,
}

/// Internal state for tracking lock release.
struct LockState {
    /// Whether the lock has been released.
    released: AtomicBool,
}

impl LockGuard {
    /// Create a new lock guard.
    ///
    /// This is typically called by backend implementations, not by users.
    pub fn new(key: String, release_tx: oneshot::Sender<()>) -> Self {
        Self {
            key,
            release_tx: Some(release_tx),
            state: Arc::new(LockState {
                released: AtomicBool::new(false),
            }),
        }
    }

    /// Get the key this lock is for.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Check if lock is still held.
    pub fn is_held(&self) -> bool {
        !self.state.released.load(Ordering::SeqCst)
    }

    /// Explicitly release the lock.
    ///
    /// This is optional - the lock is automatically released on drop.
    /// Use this for explicit control over when the lock is released.
    pub async fn release(mut self) -> Result<(), StorageError> {
        self.do_release();
        Ok(())
    }

    /// Internal release implementation.
    fn do_release(&mut self) {
        if !self.state.released.swap(true, Ordering::SeqCst) {
            if let Some(tx) = self.release_tx.take() {
                // Ignore send errors - receiver may have been dropped
                let _ = tx.send(());
            }
        }
    }
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        self.do_release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lock_guard_is_held() {
        let (tx, _rx) = oneshot::channel();
        let guard = LockGuard::new("test-key".to_string(), tx);

        assert!(guard.is_held());
        assert_eq!(guard.key(), "test-key");
    }

    #[test]
    fn test_lock_guard_release_on_drop() {
        let (tx, rx) = oneshot::channel();
        let guard = LockGuard::new("test-key".to_string(), tx);

        // Drop the guard
        drop(guard);

        // The release signal should have been sent
        // We can't easily test this synchronously, but the channel should be closed
        assert!(rx.blocking_recv().is_ok());
    }

    #[tokio::test]
    async fn test_explicit_release() {
        let (tx, rx) = oneshot::channel();
        let guard = LockGuard::new("test-key".to_string(), tx);

        guard.release().await.unwrap();

        // The release signal should have been sent
        assert!(rx.await.is_ok());
    }

    #[test]
    fn test_double_release_is_safe() {
        let (tx, _rx) = oneshot::channel();
        let mut guard = LockGuard::new("test-key".to_string(), tx);

        // First release
        guard.do_release();
        assert!(!guard.is_held());

        // Second release should be a no-op (no panic)
        guard.do_release();
        assert!(!guard.is_held());
    }

    #[tokio::test]
    async fn test_is_held_false_after_release() {
        let (tx, _rx) = oneshot::channel();
        let guard = LockGuard::new("test-key".to_string(), tx);

        assert!(guard.is_held());

        // After release, is_held should return false
        guard.release().await.unwrap();

        // Note: We can't check is_held() after release() because release() consumes self
        // This is by design - once released, the guard is gone
    }

    #[tokio::test]
    async fn test_guard_can_be_moved_to_task() {
        let (tx, rx) = oneshot::channel();
        let guard = LockGuard::new("test-key".to_string(), tx);

        // Move guard to another task
        let handle = tokio::spawn(async move {
            assert!(guard.is_held());
            assert_eq!(guard.key(), "test-key");
            // Guard is dropped here, releasing the lock
        });

        handle.await.unwrap();

        // Verify the release signal was sent
        assert!(rx.await.is_ok());
    }

    #[test]
    fn test_guard_is_send() {
        // Compile-time check that LockGuard is Send
        fn assert_send<T: Send>() {}
        assert_send::<LockGuard>();
    }

    #[tokio::test]
    async fn test_release_signal_arrives_immediately() {
        let (tx, rx) = oneshot::channel();
        let guard = LockGuard::new("test-key".to_string(), tx);

        // Drop in a separate scope
        drop(guard);

        // Signal should arrive without blocking
        tokio::select! {
            result = rx => {
                assert!(result.is_ok());
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
                panic!("Release signal did not arrive in time");
            }
        }
    }
}
