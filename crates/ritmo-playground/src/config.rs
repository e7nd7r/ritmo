//! Playground configuration.
//!
//! Provides `PlaygroundConfig` which captures CLI arguments for building an orchestrator.

/// Storage backend configuration.
#[derive(Debug, Clone, Default)]
pub enum StorageConfig {
    /// In-memory storage (data lost on restart).
    #[default]
    InMemory,
    /// PostgreSQL storage with connection URL.
    Postgres { url: String },
}

/// Configuration for the playground orchestrator.
///
/// Built from CLI arguments and converted to an Orchestrator.
#[derive(Debug, Clone)]
pub struct PlaygroundConfig {
    /// Storage backend configuration.
    pub storage: StorageConfig,
    /// Maximum parallelism for task execution.
    pub max_parallelism: usize,
}

impl Default for PlaygroundConfig {
    fn default() -> Self {
        Self {
            storage: StorageConfig::default(),
            max_parallelism: 4,
        }
    }
}

impl PlaygroundConfig {
    /// Set the storage backend to PostgreSQL.
    pub fn with_postgres(mut self, url: impl Into<String>) -> Self {
        self.storage = StorageConfig::Postgres { url: url.into() };
        self
    }

    /// Set the storage backend to in-memory.
    pub fn with_memory(mut self) -> Self {
        self.storage = StorageConfig::InMemory;
        self
    }

    /// Build from optional database URL.
    pub fn from_db(db: Option<String>) -> Self {
        match db {
            Some(url) => Self::default().with_postgres(url),
            None => Self::default().with_memory(),
        }
    }
}
