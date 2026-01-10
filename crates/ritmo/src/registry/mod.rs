//! DAG registry for version management and auto-registration.
//!
//! This module provides:
//! - `DagBuilder` trait for creating DAG instances
//! - `DagDefinition` struct containing DAG metadata and builder
//! - `DagRegistry` for managing DAG versions with semantic versioning
//!
//! # Versioning Strategy
//!
//! DAGs use semantic versioning: `major.minor` (e.g., `1.0`, `1.5`, `2.0`)
//!
//! | Version Change | Meaning | Compatibility |
//! |----------------|---------|---------------|
//! | **Major** (1.x → 2.x) | Breaking change - task graph structure changed | Not compatible with previous major |
//! | **Minor** (1.0 → 1.5) | Bug fix / improvement - same task graph | Compatible within same major |
//!
//! # Version Resolution
//!
//! | Scenario | Resolution | Example |
//! |----------|------------|---------|
//! | **New run** | Latest major, latest minor | `provision` → `2.1` (highest available) |
//! | **Retry** | Same major, latest minor | Failed on `1.3` → retry with `1.5` |
//! | **Resume** | Same major, latest minor | Crashed on `1.3` → resume with `1.5` |

mod version;

pub use version::{Version, VersionParseError};

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, RwLock};

use crate::Dag;

/// Trait for building DAG instances from a payload.
///
/// Implementors create `Dag` instances based on the provided payload.
/// The payload typically contains context needed to configure tasks
/// (e.g., tenant ID, resource names).
///
/// # Thread Safety
///
/// `DagBuilder` is `Send + Sync` to allow sharing across threads.
/// Implementations should be stateless or use interior mutability
/// with proper synchronization.
///
/// # Example
///
/// ```ignore
/// struct ProvisionDagBuilder;
///
/// impl DagBuilder for ProvisionDagBuilder {
///     fn build(&self, payload: &serde_json::Value) -> Result<Dag, DagBuildError> {
///         let tenant_id = payload["tenant_id"].as_str()
///             .ok_or_else(|| DagBuildError::MissingField("tenant_id".to_string()))?;
///
///         let dag = ProvisionDag { tenant_id: tenant_id.to_string() };
///         Ok(dag.into_dag())
///     }
///
///     fn build_empty(&self) -> Dag {
///         ProvisionDag { tenant_id: "".to_string() }.into_dag()
///     }
/// }
/// ```
pub trait DagBuilder: Send + Sync {
    /// Build a DAG instance from the given payload.
    ///
    /// The payload contains context needed to configure the DAG's tasks.
    fn build(&self, payload: &serde_json::Value) -> Result<Dag, DagBuildError>;

    /// Build an empty DAG instance for structure inspection.
    ///
    /// This is used for:
    /// - Computing task graph hashes
    /// - Snapshot testing
    /// - Validation without actual payload
    fn build_empty(&self) -> Dag;
}

/// Error building a DAG from payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagBuildError {
    /// A required field is missing from the payload.
    MissingField(String),
    /// A field has an invalid value.
    InvalidField { field: String, message: String },
    /// General build error.
    BuildFailed(String),
}

impl std::fmt::Display for DagBuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DagBuildError::MissingField(field) => {
                write!(f, "missing required field: {}", field)
            }
            DagBuildError::InvalidField { field, message } => {
                write!(f, "invalid field '{}': {}", field, message)
            }
            DagBuildError::BuildFailed(msg) => write!(f, "build failed: {}", msg),
        }
    }
}

impl std::error::Error for DagBuildError {}

/// Definition of a DAG including metadata and builder.
///
/// Each registered DAG version has a `DagDefinition` that contains:
/// - Name and version for identification
/// - A builder for creating DAG instances
/// - A task graph hash for quick compatibility checks
#[derive(Clone)]
pub struct DagDefinition {
    /// Name of the DAG (e.g., "provision", "deprovision").
    pub name: String,
    /// Version of this DAG definition.
    pub version: Version,
    /// Builder for creating DAG instances.
    pub builder: Arc<dyn DagBuilder>,
    /// Hash of the task graph structure for compatibility checks.
    ///
    /// This is computed from task names and dependencies. If two versions
    /// have the same hash, they have the same task graph structure.
    pub task_graph_hash: u64,
}

impl DagDefinition {
    /// Create a new DAG definition.
    ///
    /// Computes the task graph hash automatically from the builder.
    pub fn new(name: impl Into<String>, version: Version, builder: Arc<dyn DagBuilder>) -> Self {
        let name = name.into();
        let task_graph_hash = Self::compute_task_graph_hash(&*builder);

        Self {
            name,
            version,
            builder,
            task_graph_hash,
        }
    }

    /// Compute the task graph hash for a builder.
    ///
    /// The hash is computed from:
    /// - Task names (sorted)
    /// - Task dependencies (sorted)
    /// - Rollback associations
    fn compute_task_graph_hash(builder: &dyn DagBuilder) -> u64 {
        let dag = builder.build_empty();

        let mut hasher = std::collections::hash_map::DefaultHasher::new();

        // Collect task info and sort by name for deterministic hashing
        let mut task_infos: Vec<_> = dag
            .tasks
            .values()
            .map(|t| {
                let mut dep_names: Vec<_> = t
                    .depends_on
                    .iter()
                    .filter_map(|id| dag.tasks.get(id).map(|d| d.name.as_str()))
                    .collect();
                dep_names.sort();

                (&t.name, dep_names, &t.rollback_task)
            })
            .collect();
        task_infos.sort_by(|a, b| a.0.cmp(b.0));

        // Hash the sorted task info
        for (name, deps, rollback_for) in task_infos {
            name.hash(&mut hasher);
            deps.hash(&mut hasher);
            rollback_for.hash(&mut hasher);
        }

        hasher.finish()
    }
}

impl std::fmt::Debug for DagDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DagDefinition")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("task_graph_hash", &format!("{:016x}", self.task_graph_hash))
            .finish()
    }
}

/// Registry of all available DAG versions.
///
/// The registry maintains a mapping from DAG name to major version to definition.
/// This structure supports version resolution for new runs, retries, and resumes.
///
/// # Thread Safety
///
/// The registry uses interior mutability (`RwLock`) to allow concurrent reads
/// and exclusive writes. Most operations are reads (version lookups).
///
/// # Example
///
/// ```ignore
/// let registry = DagRegistry::new();
///
/// // Register DAG versions
/// registry.register(DagDefinition::new("provision", Version::new(1, 0), builder_v1));
/// registry.register(DagDefinition::new("provision", Version::new(1, 5), builder_v1_5));
/// registry.register(DagDefinition::new("provision", Version::new(2, 0), builder_v2));
///
/// // Version resolution
/// let latest = registry.get_latest("provision");          // Returns 2.0
/// let v1_latest = registry.get_latest_minor("provision", 1);  // Returns 1.5
/// let v1_0 = registry.get_version("provision", Version::new(1, 0));  // Returns 1.0
/// ```
#[derive(Default)]
pub struct DagRegistry {
    /// Map: dag_name -> (major_version -> DagDefinition)
    ///
    /// Each major version maps to the latest minor version for that major.
    /// This is because minor versions are updated in-place (same file).
    dags: RwLock<HashMap<String, HashMap<u32, DagDefinition>>>,
}

impl DagRegistry {
    /// Create a new empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a DAG definition.
    ///
    /// If a definition with the same name and major version already exists,
    /// it will be replaced if the new version's minor is >= the existing minor.
    pub fn register(&self, definition: DagDefinition) {
        let mut dags = self.dags.write().expect("registry lock poisoned");

        let versions = dags.entry(definition.name.clone()).or_default();

        // Only register if this is a newer or equal minor version
        let should_insert = match versions.get(&definition.version.major) {
            Some(existing) => existing.version.minor <= definition.version.minor,
            None => true,
        };

        if should_insert {
            versions.insert(definition.version.major, definition);
        }
    }

    /// Get the latest version (highest major, then highest minor).
    ///
    /// Used for **new runs** - always use the latest available version.
    pub fn get_latest(&self, name: &str) -> Option<DagDefinition> {
        let dags = self.dags.read().expect("registry lock poisoned");

        dags.get(name)?.values().max_by_key(|d| d.version).cloned()
    }

    /// Get the latest minor within a specific major version.
    ///
    /// Used for **retries** and **resumes** - stay within the same major
    /// version but pick up bug fixes (minor version updates).
    pub fn get_latest_minor(&self, name: &str, major: u32) -> Option<DagDefinition> {
        let dags = self.dags.read().expect("registry lock poisoned");

        dags.get(name)?.get(&major).cloned()
    }

    /// Get a specific version (for debugging/testing).
    ///
    /// Returns `Some` only if the exact version exists. Since minor versions
    /// are updated in-place, this only returns a match if the stored minor
    /// version equals the requested minor.
    pub fn get_version(&self, name: &str, version: Version) -> Option<DagDefinition> {
        let dags = self.dags.read().expect("registry lock poisoned");

        let def = dags.get(name)?.get(&version.major)?;
        if def.version == version {
            Some(def.clone())
        } else {
            None
        }
    }

    /// List all registered DAG names.
    pub fn list_dags(&self) -> Vec<String> {
        let dags = self.dags.read().expect("registry lock poisoned");
        dags.keys().cloned().collect()
    }

    /// List all versions for a DAG.
    pub fn list_versions(&self, name: &str) -> Vec<Version> {
        let dags = self.dags.read().expect("registry lock poisoned");

        dags.get(name)
            .map(|versions| versions.values().map(|d| d.version).collect())
            .unwrap_or_default()
    }

    /// Check if a DAG exists in the registry.
    pub fn contains(&self, name: &str) -> bool {
        let dags = self.dags.read().expect("registry lock poisoned");
        dags.contains_key(name)
    }

    /// Get the count of registered DAGs.
    pub fn dag_count(&self) -> usize {
        let dags = self.dags.read().expect("registry lock poisoned");
        dags.len()
    }

    /// Get the total count of registered versions across all DAGs.
    pub fn version_count(&self) -> usize {
        let dags = self.dags.read().expect("registry lock poisoned");
        dags.values().map(|v| v.len()).sum()
    }
}

impl std::fmt::Debug for DagRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let dags = self.dags.read().expect("registry lock poisoned");

        let mut debug_map = f.debug_map();
        for (name, versions) in dags.iter() {
            let version_list: Vec<_> = versions.values().map(|d| d.version.to_string()).collect();
            debug_map.entry(name, &version_list);
        }
        debug_map.finish()
    }
}

/// Registration entry for a DAG (used with inventory crate).
///
/// Each `#[dag]` macro invocation creates a `DagRegistration` that is
/// collected at link time via `inventory`. The global registry is populated
/// from these registrations.
pub struct DagRegistration {
    /// Function that returns the DAG definition.
    ///
    /// This is a function to allow lazy initialization since
    /// `DagDefinition` contains `Arc<dyn DagBuilder>`.
    pub definition_fn: fn() -> DagDefinition,
}

// SAFETY: DagRegistration contains only function pointers,
// which are inherently Send + Sync.
unsafe impl Send for DagRegistration {}
unsafe impl Sync for DagRegistration {}

// Collect all DagRegistrations at link time
inventory::collect!(DagRegistration);

/// Registration entry for a trigger → DAG mapping (used with inventory crate).
///
/// Each `#[dag(triggers = [...])]` macro invocation creates one `TriggerRegistration`
/// per trigger type. These are collected at link time via `inventory` to enable
/// trigger → DAG resolution and runtime trigger execution.
///
/// # Example
///
/// For a DAG declared as:
/// ```ignore
/// #[dag(name = "provision", version = "1.0", triggers = [CreateAccountTrigger])]
/// struct ProvisionDag { ... }
/// ```
///
/// The macro generates:
/// ```ignore
/// inventory::submit! {
///     TriggerRegistration {
///         trigger_name: "CreateAccountTrigger",
///         dag_name: "provision",
///         execute: |input, ctx| Box::pin(async move {
///             let typed_input: <CreateAccountTrigger as Trigger>::Input =
///                 serde_json::from_value(input)?;
///             let output = CreateAccountTrigger::execute(typed_input, ctx).await?;
///             Ok(serde_json::to_value(output)?)
///         }),
///     }
/// }
/// ```
/// Type alias for the trigger executor function signature.
///
/// This function:
/// 1. Deserializes the JSON input to `Trigger::Input`
/// 2. Calls `Trigger::execute()` to get the output
/// 3. Serializes the output back to JSON
pub type TriggerExecuteFn = fn(
    serde_json::Value,
    crate::TriggerContext,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<serde_json::Value, crate::TriggerError>> + Send>,
>;

pub struct TriggerRegistration {
    /// Name of the trigger type (for lookup and logging).
    pub trigger_name: &'static str,

    /// Name of the DAG this trigger maps to.
    pub dag_name: &'static str,

    /// Type-erased executor function for this trigger.
    ///
    /// This enables the Scheduler to execute triggers at runtime without
    /// knowing the concrete trigger type.
    pub execute: TriggerExecuteFn,
}

// SAFETY: TriggerRegistration contains only static strings and a function pointer,
// which are inherently Send + Sync.
unsafe impl Send for TriggerRegistration {}
unsafe impl Sync for TriggerRegistration {}

// Collect all TriggerRegistrations at link time
inventory::collect!(TriggerRegistration);

/// Find the trigger registration for a specific DAG and trigger name combination.
///
/// This is the primary lookup function for the **Scheduler** when processing
/// `TriggerEvent`s. It validates that the trigger is registered for the
/// specified DAG.
///
/// # Arguments
///
/// * `dag_name` - The name of the DAG to execute
/// * `trigger_name` - The name of the trigger type
///
/// # Returns
///
/// * `Some(&TriggerRegistration)` - If the trigger is registered for this DAG
/// * `None` - If no matching registration exists
///
/// # Example
///
/// ```ignore
/// use pergamini_orchestrator::registry::find_trigger_registration_for_dag;
///
/// // In scheduler when processing TriggerEvent
/// if let Some(registration) = find_trigger_registration_for_dag(
///     &event.dag_name,
///     &event.trigger_name,
/// ) {
///     // Execute the trigger
///     let output = (registration.execute)(event.input, ctx).await?;
///     // Build and start the DAG...
/// } else {
///     // Trigger not registered for this DAG
///     event.response_tx.send(Err("trigger not registered for DAG".to_string()));
/// }
/// ```
pub fn find_trigger_registration_for_dag(
    dag_name: &str,
    trigger_name: &str,
) -> Option<&'static TriggerRegistration> {
    inventory::iter::<TriggerRegistration>
        .into_iter()
        .find(|reg| reg.dag_name == dag_name && reg.trigger_name == trigger_name)
}

/// Get the global DAG registry.
///
/// The registry is lazily initialized on first access from all
/// `DagRegistration` entries collected via inventory.
///
/// Returns an `Arc<DagRegistry>` that can be shared with executors
/// and workers that need to look up DAG definitions.
pub fn get_global_registry() -> Arc<DagRegistry> {
    use std::sync::OnceLock;

    static REGISTRY: OnceLock<Arc<DagRegistry>> = OnceLock::new();

    REGISTRY
        .get_or_init(|| {
            let registry = DagRegistry::new();

            // Register all DAGs from inventory
            for registration in inventory::iter::<DagRegistration> {
                let definition = (registration.definition_fn)();
                registry.register(definition);
            }

            Arc::new(registry)
        })
        .clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{dummy_factory, test_dag_context};
    use crate::{Dag, RetryConfig, TaskDefinition};
    use serde_json::json;

    /// Test builder that creates a simple DAG with configurable tasks.
    struct TestDagBuilder {
        name: &'static str,
        version: &'static str,
        task_names: &'static [&'static str],
    }

    impl DagBuilder for TestDagBuilder {
        fn build(&self, _payload: &serde_json::Value) -> Result<Dag, DagBuildError> {
            Ok(self.build_empty())
        }

        fn build_empty(&self) -> Dag {
            let mut dag = Dag::new(self.name).with_version(self.version);

            for name in self.task_names {
                let task = TaskDefinition::new(
                    *name,
                    test_dag_context(),
                    json!({}),
                    RetryConfig::default(),
                    None,
                    dummy_factory,
                );
                dag.add_task(task);
            }

            dag
        }
    }

    #[test]
    fn test_dag_definition_new() {
        let builder = Arc::new(TestDagBuilder {
            name: "test",
            version: "1.0",
            task_names: &["task_a", "task_b"],
        });

        let def = DagDefinition::new("test", Version::new(1, 0), builder);

        assert_eq!(def.name, "test");
        assert_eq!(def.version, Version::new(1, 0));
        assert_ne!(def.task_graph_hash, 0);
    }

    #[test]
    fn test_dag_definition_task_graph_hash_consistency() {
        // Same tasks should produce same hash
        let builder1 = Arc::new(TestDagBuilder {
            name: "test",
            version: "1.0",
            task_names: &["task_a", "task_b"],
        });
        let builder2 = Arc::new(TestDagBuilder {
            name: "test",
            version: "1.5",
            task_names: &["task_a", "task_b"],
        });

        let def1 = DagDefinition::new("test", Version::new(1, 0), builder1);
        let def2 = DagDefinition::new("test", Version::new(1, 5), builder2);

        assert_eq!(def1.task_graph_hash, def2.task_graph_hash);
    }

    #[test]
    fn test_dag_definition_task_graph_hash_difference() {
        // Different tasks should produce different hash
        let builder1 = Arc::new(TestDagBuilder {
            name: "test",
            version: "1.0",
            task_names: &["task_a", "task_b"],
        });
        let builder2 = Arc::new(TestDagBuilder {
            name: "test",
            version: "2.0",
            task_names: &["task_a", "task_b", "task_c"],
        });

        let def1 = DagDefinition::new("test", Version::new(1, 0), builder1);
        let def2 = DagDefinition::new("test", Version::new(2, 0), builder2);

        assert_ne!(def1.task_graph_hash, def2.task_graph_hash);
    }

    #[test]
    fn test_registry_register_and_get_latest() {
        let registry = DagRegistry::new();

        // Register multiple versions
        let builder_1_0 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.0",
            task_names: &["task_a"],
        });
        let builder_1_5 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.5",
            task_names: &["task_a"],
        });
        let builder_2_0 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "2.0",
            task_names: &["task_a", "task_b"],
        });

        registry.register(DagDefinition::new(
            "provision",
            Version::new(1, 0),
            builder_1_0,
        ));
        registry.register(DagDefinition::new(
            "provision",
            Version::new(1, 5),
            builder_1_5,
        ));
        registry.register(DagDefinition::new(
            "provision",
            Version::new(2, 0),
            builder_2_0,
        ));

        // get_latest should return 2.0
        let latest = registry.get_latest("provision").unwrap();
        assert_eq!(latest.version, Version::new(2, 0));
    }

    #[test]
    fn test_registry_get_latest_minor() {
        let registry = DagRegistry::new();

        let builder_1_0 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.0",
            task_names: &["task_a"],
        });
        let builder_1_5 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.5",
            task_names: &["task_a"],
        });
        let builder_2_0 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "2.0",
            task_names: &["task_a", "task_b"],
        });

        registry.register(DagDefinition::new(
            "provision",
            Version::new(1, 0),
            builder_1_0,
        ));
        registry.register(DagDefinition::new(
            "provision",
            Version::new(1, 5),
            builder_1_5,
        ));
        registry.register(DagDefinition::new(
            "provision",
            Version::new(2, 0),
            builder_2_0,
        ));

        // get_latest_minor for major 1 should return 1.5
        let v1_latest = registry.get_latest_minor("provision", 1).unwrap();
        assert_eq!(v1_latest.version, Version::new(1, 5));

        // get_latest_minor for major 2 should return 2.0
        let v2_latest = registry.get_latest_minor("provision", 2).unwrap();
        assert_eq!(v2_latest.version, Version::new(2, 0));

        // get_latest_minor for non-existent major
        assert!(registry.get_latest_minor("provision", 3).is_none());
    }

    #[test]
    fn test_registry_get_version() {
        let registry = DagRegistry::new();

        let builder = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.5",
            task_names: &["task_a"],
        });

        registry.register(DagDefinition::new("provision", Version::new(1, 5), builder));

        // Exact match should work
        let v1_5 = registry.get_version("provision", Version::new(1, 5));
        assert!(v1_5.is_some());
        assert_eq!(v1_5.unwrap().version, Version::new(1, 5));

        // Different minor should not match
        let v1_0 = registry.get_version("provision", Version::new(1, 0));
        assert!(v1_0.is_none());

        // Different major should not match
        let v2_5 = registry.get_version("provision", Version::new(2, 5));
        assert!(v2_5.is_none());
    }

    #[test]
    fn test_registry_minor_version_update() {
        let registry = DagRegistry::new();

        let builder_1_0 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.0",
            task_names: &["task_a"],
        });
        let builder_1_5 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.5",
            task_names: &["task_a"],
        });

        // Register 1.0
        registry.register(DagDefinition::new(
            "provision",
            Version::new(1, 0),
            builder_1_0.clone(),
        ));

        let v1 = registry.get_latest_minor("provision", 1).unwrap();
        assert_eq!(v1.version, Version::new(1, 0));

        // Register 1.5 - should replace 1.0
        registry.register(DagDefinition::new(
            "provision",
            Version::new(1, 5),
            builder_1_5,
        ));

        let v1_updated = registry.get_latest_minor("provision", 1).unwrap();
        assert_eq!(v1_updated.version, Version::new(1, 5));

        // Registering older version should not replace
        registry.register(DagDefinition::new(
            "provision",
            Version::new(1, 3),
            builder_1_0,
        ));

        let v1_still_1_5 = registry.get_latest_minor("provision", 1).unwrap();
        assert_eq!(v1_still_1_5.version, Version::new(1, 5));
    }

    #[test]
    fn test_registry_list_dags() {
        let registry = DagRegistry::new();

        let builder1 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.0",
            task_names: &["task_a"],
        });
        let builder2 = Arc::new(TestDagBuilder {
            name: "deprovision",
            version: "1.0",
            task_names: &["task_b"],
        });

        registry.register(DagDefinition::new(
            "provision",
            Version::new(1, 0),
            builder1,
        ));
        registry.register(DagDefinition::new(
            "deprovision",
            Version::new(1, 0),
            builder2,
        ));

        let dags = registry.list_dags();
        assert_eq!(dags.len(), 2);
        assert!(dags.contains(&"provision".to_string()));
        assert!(dags.contains(&"deprovision".to_string()));
    }

    #[test]
    fn test_registry_list_versions() {
        let registry = DagRegistry::new();

        let builder_1_5 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.5",
            task_names: &["task_a"],
        });
        let builder_2_0 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "2.0",
            task_names: &["task_a", "task_b"],
        });

        registry.register(DagDefinition::new(
            "provision",
            Version::new(1, 5),
            builder_1_5,
        ));
        registry.register(DagDefinition::new(
            "provision",
            Version::new(2, 0),
            builder_2_0,
        ));

        let versions = registry.list_versions("provision");
        assert_eq!(versions.len(), 2);
        assert!(versions.contains(&Version::new(1, 5)));
        assert!(versions.contains(&Version::new(2, 0)));
    }

    #[test]
    fn test_registry_contains() {
        let registry = DagRegistry::new();

        let builder = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.0",
            task_names: &["task_a"],
        });

        assert!(!registry.contains("provision"));

        registry.register(DagDefinition::new("provision", Version::new(1, 0), builder));

        assert!(registry.contains("provision"));
        assert!(!registry.contains("deprovision"));
    }

    #[test]
    fn test_registry_counts() {
        let registry = DagRegistry::new();

        assert_eq!(registry.dag_count(), 0);
        assert_eq!(registry.version_count(), 0);

        let builder1 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "1.0",
            task_names: &["task_a"],
        });
        let builder2 = Arc::new(TestDagBuilder {
            name: "provision",
            version: "2.0",
            task_names: &["task_a"],
        });
        let builder3 = Arc::new(TestDagBuilder {
            name: "deprovision",
            version: "1.0",
            task_names: &["task_b"],
        });

        registry.register(DagDefinition::new(
            "provision",
            Version::new(1, 0),
            builder1,
        ));
        registry.register(DagDefinition::new(
            "provision",
            Version::new(2, 0),
            builder2,
        ));
        registry.register(DagDefinition::new(
            "deprovision",
            Version::new(1, 0),
            builder3,
        ));

        assert_eq!(registry.dag_count(), 2);
        assert_eq!(registry.version_count(), 3);
    }

    #[test]
    fn test_registry_nonexistent_dag() {
        let registry = DagRegistry::new();

        assert!(registry.get_latest("nonexistent").is_none());
        assert!(registry.get_latest_minor("nonexistent", 1).is_none());
        assert!(registry
            .get_version("nonexistent", Version::new(1, 0))
            .is_none());
        assert!(registry.list_versions("nonexistent").is_empty());
    }

    #[test]
    fn test_dag_build_error_display() {
        let e1 = DagBuildError::MissingField("tenant_id".to_string());
        assert_eq!(format!("{}", e1), "missing required field: tenant_id");

        let e2 = DagBuildError::InvalidField {
            field: "count".to_string(),
            message: "must be positive".to_string(),
        };
        assert_eq!(format!("{}", e2), "invalid field 'count': must be positive");

        let e3 = DagBuildError::BuildFailed("unknown error".to_string());
        assert_eq!(format!("{}", e3), "build failed: unknown error");
    }
}
