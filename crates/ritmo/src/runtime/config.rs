//! Configuration structs for the Orchestrator runtime.
//!
//! These structs define the configuration for different backends and executors.
//! Consumers map their own configuration sources (env, JSON, CLI) to these structs.

use std::time::Duration;

/// Configuration for PostgreSQL storage backend.
#[cfg(feature = "postgres-backend")]
#[derive(Debug, Clone)]
pub struct PostgresConfig {
    /// Database connection URL (e.g., `postgres://user:pass@localhost/db`).
    pub url: String,
    /// Maximum number of connections in the pool.
    pub max_connections: u32,
    /// Timeout for acquiring a connection from the pool.
    pub acquire_timeout: Duration,
}

#[cfg(feature = "postgres-backend")]
impl PostgresConfig {
    /// Create a new PostgresConfig with the given URL and default settings.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            max_connections: 10,
            acquire_timeout: Duration::from_secs(30),
        }
    }

    /// Set the maximum number of connections.
    pub fn with_max_connections(mut self, n: u32) -> Self {
        self.max_connections = n;
        self
    }

    /// Set the acquire timeout.
    pub fn with_acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = timeout;
        self
    }
}

/// Configuration for in-memory storage backend.
///
/// This backend stores all data in memory and is primarily for testing.
#[derive(Debug, Clone, Default)]
pub struct InMemoryConfig;

/// Configuration for the local executor.
///
/// The local executor runs tasks as tokio tasks in the same process.
#[derive(Debug, Clone)]
pub struct LocalExecutorConfig {
    /// Maximum number of concurrent tasks.
    pub max_concurrency: usize,
    /// Default timeout for tasks that don't specify their own.
    pub default_timeout: Duration,
}

impl Default for LocalExecutorConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 4,
            default_timeout: Duration::from_secs(300), // 5 minutes
        }
    }
}

impl LocalExecutorConfig {
    /// Create a new LocalExecutorConfig with default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the maximum concurrency.
    pub fn with_max_concurrency(mut self, n: usize) -> Self {
        self.max_concurrency = n;
        self
    }

    /// Set the default timeout.
    pub fn with_default_timeout(mut self, timeout: Duration) -> Self {
        self.default_timeout = timeout;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "postgres-backend")]
    #[test]
    fn test_postgres_config_new() {
        let config = PostgresConfig::new("postgres://localhost/test");
        assert_eq!(config.url, "postgres://localhost/test");
        assert_eq!(config.max_connections, 10);
        assert_eq!(config.acquire_timeout, Duration::from_secs(30));
    }

    #[cfg(feature = "postgres-backend")]
    #[test]
    fn test_postgres_config_builder() {
        let config = PostgresConfig::new("postgres://localhost/test")
            .with_max_connections(20)
            .with_acquire_timeout(Duration::from_secs(60));
        assert_eq!(config.max_connections, 20);
        assert_eq!(config.acquire_timeout, Duration::from_secs(60));
    }

    #[test]
    fn test_local_executor_config_default() {
        let config = LocalExecutorConfig::default();
        assert_eq!(config.max_concurrency, 4);
        assert_eq!(config.default_timeout, Duration::from_secs(300));
    }

    #[test]
    fn test_local_executor_config_builder() {
        let config = LocalExecutorConfig::new()
            .with_max_concurrency(8)
            .with_default_timeout(Duration::from_secs(60));
        assert_eq!(config.max_concurrency, 8);
        assert_eq!(config.default_timeout, Duration::from_secs(60));
    }
}
