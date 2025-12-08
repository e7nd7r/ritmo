//! Integration tests for StorageBackend implementations.
//!
//! These tests verify that both InMemoryBackend and PostgresBackend
//! correctly implement the StorageBackend trait semantics.
//!
//! # Running Tests
//!
//! ```bash
//! # Run InMemory tests only (no database needed)
//! cargo test --test storage_backend
//!
//! # Run all tests including Postgres (requires DATABASE_URL)
//! cargo test --test storage_backend --features postgres
//! ```

mod common;

use pergamini_orchestrator::storage::InMemoryBackend;

// =============================================================================
// InMemoryBackend Tests
// =============================================================================

backend_tests!(memory_backend, InMemoryBackend::new(), "mem");

// Note: InMemoryBackend does NOT support transaction rollback by design.
// See the module docstring in memory.rs for rationale.

// =============================================================================
// PostgresBackend Tests
// =============================================================================

#[cfg(feature = "postgres")]
mod postgres_setup {
    use pergamini_orchestrator::storage::PostgresBackend;
    use sqlx::postgres::PgPoolOptions;
    use tokio::sync::OnceCell;

    static MIGRATIONS: OnceCell<()> = OnceCell::const_new();

    pub async fn create_postgres_backend() -> PostgresBackend {
        let database_url =
            std::env::var("DATABASE_URL").expect("DATABASE_URL must be set for postgres tests");

        // Run migrations once per test run
        MIGRATIONS
            .get_or_init(|| async {
                let pool = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&database_url)
                    .await
                    .expect("Failed to connect for migrations");

                sqlx::migrate!("./migrations")
                    .set_ignore_missing(true)
                    .run(&pool)
                    .await
                    .expect("Failed to run migrations");
            })
            .await;

        PostgresBackend::connect(&database_url)
            .await
            .expect("Failed to connect to database")
    }
}

#[cfg(feature = "postgres")]
backend_tests!(
    postgres_backend,
    postgres_setup::create_postgres_backend().await,
    "pg"
);

#[cfg(feature = "postgres")]
rollback_tests!(
    postgres_rollback,
    postgres_setup::create_postgres_backend().await,
    "pg_rb"
);
