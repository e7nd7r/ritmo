#![cfg(feature = "integration")]
//! Experiment: Can AsyncFnOnce replace BoxFuture for transactions?
//!
//! This test explores whether native async closures (Rust 1.85+) can replace
//! the BoxFuture workaround for the transaction pattern.
//!
//! # Findings
//!
//! **AsyncFnOnce CANNOT replace BoxFuture for StorageBackend.**
//!
//! The issue: `#[async_trait]` transforms async methods to return
//! `Pin<Box<dyn Future + Send>>`. When using `AsyncFnOnce`, the associated
//! type `CallOnceFuture` cannot be constrained to be `Send`:
//!
//! ```ignore
//! error: future cannot be sent between threads safely
//!   = help: within the trait `AsyncFnOnce`, the trait `Send` is not
//!           implemented for `<F as AsyncFnOnce<...>>::CallOnceFuture`
//! ```
//!
//! ## What works
//!
//! - `AsyncFnOnce` works in concrete implementations without `#[async_trait]`
//! - `AsyncFnOnce + Send` on the closure itself compiles
//!
//! ## What doesn't work
//!
//! - `#[async_trait]` with `AsyncFnOnce` - the future type isn't provably `Send`
//!
//! ## Why BoxFuture works
//!
//! `BoxFuture<'a, T> = Pin<Box<dyn Future + Send + 'a>>` explicitly includes
//! the `Send` bound in the type itself, so when `#[async_trait]` boxes the
//! outer future, both layers are `Send`.
//!
//! ## Conclusion
//!
//! The BoxFuture approach remains necessary until `async_trait` is no longer
//! needed (when Rust stabilizes async fn in traits with return-type bounds).

use std::future::Future;
use std::ops::AsyncFnOnce;
use std::pin::Pin;

// Simulated Transaction that borrows from the backend
struct Transaction<'a> {
    _data: &'a str,
}

impl Transaction<'_> {
    async fn set(&mut self, _key: &str, _value: &str) -> Result<(), String> {
        Ok(())
    }
}

// Current BoxFuture approach (the solution we use)
type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

struct TestBackend {
    data: String,
}

impl TestBackend {
    fn new() -> Self {
        Self {
            data: "test".to_string(),
        }
    }

    // BoxFuture approach - works with #[async_trait]
    async fn transaction_boxed<F, T>(&self, f: F) -> Result<T, String>
    where
        F: for<'a> FnOnce(Transaction<'a>) -> BoxFuture<'a, Result<T, String>> + Send,
        T: Send,
    {
        let tx = Transaction { _data: &self.data };
        f(tx).await
    }

    // AsyncFnOnce approach - works in concrete impls, but NOT with #[async_trait]
    async fn transaction_async<F, T>(&self, f: F) -> Result<T, String>
    where
        F: for<'a> AsyncFnOnce(Transaction<'a>) -> Result<T, String> + Send,
        T: Send,
    {
        let tx = Transaction { _data: &self.data };
        f(tx).await
    }
}

#[tokio::test]
async fn test_boxfuture_approach_works() {
    let backend = TestBackend::new();

    let result = backend
        .transaction_boxed(|mut tx| {
            Box::pin(async move {
                tx.set("key", "value").await?;
                Ok::<_, String>(42)
            })
        })
        .await;

    assert_eq!(result, Ok(42));
}

#[tokio::test]
async fn test_async_fn_once_works_in_concrete_impl() {
    // This works because we're not using #[async_trait]
    let backend = TestBackend::new();

    let result = backend
        .transaction_async(async |mut tx| {
            tx.set("key", "value").await?;
            Ok::<_, String>(42)
        })
        .await;

    assert_eq!(result, Ok(42));
}

// The following does NOT compile - kept as documentation:
//
// #[async_trait]
// trait BackendTrait: Send + Sync + 'static {
//     async fn transaction<F, T>(&self, f: F) -> Result<T, String>
//     where
//         F: for<'a> AsyncFnOnce(Transaction<'a>) -> Result<T, String> + Send,
//         T: Send;
// }
//
// Error: `<F as AsyncFnOnce<...>>::CallOnceFuture` is not `Send`
