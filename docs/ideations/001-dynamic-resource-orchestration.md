---
title: "Dynamic Resource Orchestration & Service Lifecycle Management"
date: 2025-12-16
status: ideation
author: Esteban Dorador <me@estebandorador.dev>
tags: [ideation, orchestrator, dynamic-tasks, resource-management, lifecycle, terraform-like]
---

# Dynamic Resource Orchestration & Service Lifecycle Management

## Problem Statement

Currently, DAGs in the orchestrator are **statically defined** - tasks are known at compile time and registered in a `DagRegistry`. This works well for predefined workflows but doesn't support scenarios where:

1. Resources needed vary per tenant/account
2. Tasks must be generated dynamically based on desired vs actual state
3. The system should reconcile infrastructure similar to Terraform
4. **Services have complex lifecycles** with different behaviors per state
5. **Policies govern** resource retention, deletion timing, and state transitions

**Goal:** Enable declarative service blueprints that define not just resources, but the **complete lifecycle** of a service - from provisioning through updates to graceful decommissioning.

---

## The Bigger Picture: Service Lifecycle

A blueprint defines more than just "what resources exist" - it defines:

1. **Resources** - What infrastructure the service needs
2. **Lifecycle States** - The state machine for the service
3. **Transitions** - What happens when moving between states
4. **Policies** - Retention, deletion timing, backups, etc.

### Service State Machine

```
                    ┌─────────────────────────────────────────────────────────┐
                    │              Service Lifecycle                           │
                    └─────────────────────────────────────────────────────────┘

    Account Created                                              Account Deleted
          │                                                            │
          ▼                                                            ▼
    ┌───────────────┐     ┌───────────────┐                    ┌───────────────┐
    │NeedProvisioning│────▶│  Provisioning │                    │   Suspending  │
    └───────────────┘     └───────┬───────┘                    └───────┬───────┘
                                  │                                    │
                                  ▼                                    ▼
                          ┌───────────────┐                    ┌───────────────┐
                          │    Active     │───────────────────▶│   Suspended   │
                          └───────┬───────┘                    └───────┬───────┘
                                  │ ▲                                  │
                    Blueprint     │ │ Update                           │ Grace Period
                    Changed/Drift │ │ Complete                         │ Expired
                                  ▼ │                                  ▼
                          ┌───────────────┐                    ┌───────────────┐
                          │   Updating    │                    │  Terminating  │
                          └───────────────┘                    └───────┬───────┘
                                                                       │
                                                                       ▼
                                                               ┌───────────────┐
                                                               │  Terminated   │
                                                               └───────────────┘

    Cyclic: Active ◄─────► Updating (can happen multiple times)
```

### What Happens in Each State

| State | Trigger | Actions | Duration |
|-------|---------|---------|----------|
| **NeedProvisioning** | Account+Service created | Control plane detects, generates provisioning DAG | Minutes |
| **Provisioning** | DAG started | Create all resources defined in blueprint | Minutes-Hours |
| **Active** | Provisioning complete | Service operational, monitor for changes | Indefinite |
| **Updating** | Blueprint changed OR drift detected | Generate update DAG (create/update/delete resources) | Minutes-Hours |
| **Suspending** | Account deleted/suspended | Stop non-essential resources, keep data | Minutes |
| **Suspended** | Suspension complete | Minimal resources running, data retained | Days (grace period) |
| **Terminating** | Grace period expired | Execute retention policies per resource | **Months-Years** |
| **Terminated** | ALL resources + snapshots gone | Nothing remains, final state | Permanent |

### Terminating: A Long-Running State

**Key insight:** `Terminating` is not a quick transition - it's a **long-running state** where retention policies are actively being executed:

```
Terminating State Timeline (example):
══════════════════════════════════════════════════════════════════════════════►

Day 0          Day 7           Day 30          Day 365         Day 730
│              │               │               │               │
▼              ▼               ▼               ▼               ▼
┌──────────────┬───────────────┬───────────────┬───────────────┬──────────────┐
│ Enter        │ Storage       │ Database      │ DB Snapshot   │ All gone     │
│ Terminating  │ archived      │ snapshotted   │ deleted       │ → Terminated │
│              │ (7d policy)   │ (30d policy)  │ (1y policy)   │              │
└──────────────┴───────────────┴───────────────┴───────────────┴──────────────┘

Resources still "exist" in some form during Terminating:
- Live resources (within keep_for period)
- Snapshots (within snapshot_retention period)
- Archives (within archive_retention period)

Only when ALL resources reach "finally: delete" → Terminated
```

### Control Plane During Terminating

The control plane continues to monitor and execute retention policies:

```rust
// Pseudo-code: Control plane check during Terminating
fn check_terminating_service(service: &Service) -> Option<StateTransition> {
    let resources = get_all_resources(service);

    for resource in &resources {
        match resource.retention_state {
            RetentionState::Live { delete_at } if now() >= delete_at => {
                // Generate DAG: snapshot/archive this resource
                return Some(execute_retention_step(resource));
            }
            RetentionState::Snapshot { delete_at } if now() >= delete_at => {
                // Generate DAG: delete snapshot
                return Some(delete_snapshot(resource));
            }
            _ => continue,
        }
    }

    // Check if ALL resources are fully deleted
    if resources.iter().all(|r| r.retention_state == RetentionState::Deleted) {
        return Some(StateTransition::to(Terminated));
    }

    None // Still terminating, nothing to do right now
}
```

---

## Enhanced Blueprint Schema

A blueprint now defines resources **with lifecycle policies**:

```yaml
# blueprints/saas_platform.yaml
service: saas_platform
version: "2.0"

# Lifecycle configuration
lifecycle:
  # Grace period before hard deletion after account suspension
  suspension_grace_period: 30d

  # How often to check for drift
  drift_check_interval: 1h

  # States where the service is considered "healthy"
  healthy_states: [Active]

# Resource definitions with lifecycle policies
resources:
  - kind: Database
    name: main_db
    spec:
      engine: postgres
      version: "15"
      size: "{{ tier.db_size }}"

    # Lifecycle policy for this resource
    lifecycle:
      # When to create this resource
      create_on: [Provisioning]

      # When to delete this resource
      delete_on: [Terminating]

      # What to do on suspension (stop, keep, snapshot)
      on_suspend: keep

      # Retention policy after deletion trigger
      retention:
        keep_for: 30d           # Keep DB running for 30 days
        then: snapshot          # Then create snapshot
        snapshot_retention: 1y  # Keep snapshot for 1 year
        finally: delete         # Then delete everything

  - kind: StorageBucket
    name: assets
    spec:
      access: private
    lifecycle:
      create_on: [Provisioning]
      delete_on: [Terminating]
      on_suspend: keep
      retention:
        keep_for: 7d
        then: archive           # Move to cold storage
        archive_retention: 90d
        finally: delete

  - kind: Cache
    name: redis
    when: "{{ features.caching_enabled }}"
    spec:
      engine: redis
      size: small
    lifecycle:
      create_on: [Provisioning]
      delete_on: [Suspending]   # Delete immediately on suspension (ephemeral)
      on_suspend: delete
      retention: null           # No retention, delete immediately

  - kind: Application
    name: api
    spec:
      image: "myapp:{{ version }}"
      replicas: "{{ tier.replicas }}"
    depends_on: [main_db, assets]
    lifecycle:
      create_on: [Provisioning]
      delete_on: [Suspending]   # Stop app immediately
      on_suspend: stop          # Stop but don't delete (can restart)
      retention: null

  - kind: CronJob
    name: daily_backup
    spec:
      schedule: "0 2 * * *"
      task: backup_database
    depends_on: [main_db]
    lifecycle:
      create_on: [Provisioning]
      delete_on: [Suspending]
      on_suspend: stop
```

### Control Plane Reconciliation Loop

```
┌─────────────────────────────────────────────────────────────────────────┐
│                     Control Plane Reconciliation                         │
└─────────────────────────────────────────────────────────────────────────┘

  ┌─────────────────┐
  │  Scan Tenants   │◄──────────────────────────────────────────┐
  │  (periodic)     │                                           │
  └────────┬────────┘                                           │
           │                                                    │
           ▼                                                    │
  ┌─────────────────┐     ┌─────────────────┐                   │
  │ For each tenant │────▶│ Load Blueprint  │                   │
  │ + service       │     │ + Current State │                   │
  └─────────────────┘     └────────┬────────┘                   │
                                   │                            │
                                   ▼                            │
                          ┌─────────────────┐                   │
                          │ Evaluate State  │                   │
                          │ Transitions     │                   │
                          └────────┬────────┘                   │
                                   │                            │
              ┌────────────────────┼────────────────────┐       │
              │                    │                    │       │
              ▼                    ▼                    ▼       │
     ┌─────────────┐      ┌─────────────┐      ┌─────────────┐ │
     │ No Action   │      │ State Change│      │ Drift       │ │
     │ Needed      │      │ Detected    │      │ Detected    │ │
     └──────┬──────┘      └──────┬──────┘      └──────┬──────┘ │
            │                    │                    │        │
            │                    ▼                    ▼        │
            │           ┌─────────────────────────────────┐    │
            │           │ Generate DAG Based on:          │    │
            │           │ - Current state                 │    │
            │           │ - Target state                  │    │
            │           │ - Resource lifecycle policies   │    │
            │           │ - Retention rules               │    │
            │           └────────────┬────────────────────┘    │
            │                        │                         │
            │                        ▼                         │
            │           ┌─────────────────────────────────┐    │
            │           │ Submit DAG to Scheduler         │    │
            │           │ - Track execution               │    │
            │           │ - Update service state on       │    │
            │           │   completion                    │    │
            │           └────────────┬────────────────────┘    │
            │                        │                         │
            └────────────────────────┴─────────────────────────┘
```

### DAG Generation Per Transition

| From State | To State | DAG Actions |
|------------|----------|-------------|
| NeedProvisioning | Provisioning | Create all resources with `create_on: [Provisioning]` |
| Active | Updating | Create new, Update changed, Delete removed resources |
| Active | Suspending | Stop/Delete resources with `on_suspend: stop/delete` |
| Suspended | Terminating | Delete remaining, apply retention policies |
| Terminating | Terminated | Create final snapshots, delete all |

### Retention Policy Execution

```
Resource with retention policy:
  retention:
    keep_for: 30d
    then: snapshot
    snapshot_retention: 1y
    finally: delete

Timeline:
─────────────────────────────────────────────────────────────────────►
│                │                    │                    │
│ Delete         │ +30 days           │ +1 year            │
│ Triggered      │ Create Snapshot    │ Delete Snapshot    │
│                │ Delete Resource    │                    │
▼                ▼                    ▼                    ▼
[Resource Live]  [Snapshot Created]  [Snapshot Only]     [Gone]
```

---

## Current Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Current Model                             │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│   DagBuilder (compile-time)                                  │
│        │                                                     │
│        ▼                                                     │
│   ┌─────────────┐     ┌─────────────┐     ┌─────────────┐   │
│   │  Task A     │────▶│  Task B     │────▶│  Task C     │   │
│   │  (static)   │     │  (static)   │     │  (static)   │   │
│   └─────────────┘     └─────────────┘     └─────────────┘   │
│                                                              │
│   - Tasks defined at compile time                            │
│   - DAG structure fixed                                      │
│   - Registered in DagRegistry                                │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

**Limitations:**
- Can't generate tasks based on runtime data
- Can't adapt to per-tenant resource requirements
- No built-in reconciliation (desired vs actual state)

---

## Proposed Concept

### Service Blueprints

A **blueprint** defines what resources a service needs, independent of any specific tenant:

```yaml
# blueprints/saas_platform.yaml
service: saas_platform
version: "1.0"

resources:
  - kind: Database
    name: main_db
    spec:
      engine: postgres
      version: "15"
      size: "{{ tier.db_size }}"  # Parameterized

  - kind: StorageBucket
    name: assets
    spec:
      access: private

  - kind: Cache
    name: redis
    when: "{{ features.caching_enabled }}"  # Conditional
    spec:
      engine: redis
      size: small

  - kind: Application
    name: api
    spec:
      image: "myapp:{{ version }}"
      replicas: "{{ tier.replicas }}"
    depends_on: [main_db, assets]
```

### Runtime Instantiation

At runtime, the blueprint is instantiated for a specific tenant:

```
┌─────────────────────────────────────────────────────────────┐
│                    Proposed Model                            │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│   Blueprint (YAML)  +  Tenant Context  +  Actual State       │
│        │                    │                  │              │
│        └────────────────────┼──────────────────┘              │
│                             ▼                                 │
│                    ┌─────────────────┐                        │
│                    │  Reconciler     │                        │
│                    │  (diff engine)  │                        │
│                    └────────┬────────┘                        │
│                             │                                 │
│                             ▼                                 │
│                    ┌─────────────────┐                        │
│                    │  Plan (actions) │                        │
│                    │  - Create DB    │                        │
│                    │  - Update App   │                        │
│                    │  - Delete Cache │                        │
│                    └────────┬────────┘                        │
│                             │                                 │
│                             ▼                                 │
│                    ┌─────────────────┐                        │
│                    │  Dynamic DAG    │                        │
│                    │  (generated)    │                        │
│                    └─────────────────┘                        │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

---

## Key Concepts

### 1. Resource Types

Each resource `kind` maps to a set of task implementations:

```rust
trait ResourceHandler: Send + Sync {
    /// Resource kind (e.g., "Database", "StorageBucket")
    fn kind(&self) -> &str;

    // ─── Two-Level Verification ───────────────────────────────────────

    /// Level 1: Verify against internal state (DB)
    /// Fast, no external calls. Used for routine reconciliation.
    async fn verify_state(
        &self,
        tenant_id: &str,
        name: &str,
        db: &StateStore,
    ) -> Result<Option<ResourceState>>;

    /// Level 2: Verify against actual provider (cloud/on-prem)
    /// Slower, may incur API costs. Used for drift detection.
    async fn verify_provider(
        &self,
        tenant_id: &str,
        name: &str,
        provider: &dyn Provider,
    ) -> Result<Option<ProviderState>>;

    /// Compare state vs provider, detect drift
    fn detect_drift(
        &self,
        state: &ResourceState,
        provider: &ProviderState,
    ) -> Option<Drift>;

    // ─── Task Generation ──────────────────────────────────────────────

    /// Generate task for creating this resource
    fn create_task(&self, spec: &ResourceSpec) -> DynamicTask;

    /// Generate task for updating this resource
    fn update_task(&self, from: &ResourceState, to: &ResourceSpec) -> DynamicTask;

    /// Generate task for deleting this resource
    fn delete_task(&self, state: &ResourceState) -> DynamicTask;

    /// Generate task to repair drift (bring provider in sync with desired state)
    fn repair_drift_task(&self, drift: &Drift, desired: &Resource) -> DynamicTask;

    /// Rollback task (if supported)
    fn rollback_task(&self, spec: &ResourceSpec) -> Option<DynamicTask>;
}
```

### 1b. Core State Types

```rust
/// Internal state stored in our DB - what we believe exists
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceState {
    /// Tenant this resource belongs to
    pub tenant_id: String,

    /// Resource kind (e.g., "Database", "StorageBucket")
    pub kind: String,

    /// Resource name (unique within tenant + kind)
    pub name: String,

    /// Current status in lifecycle
    pub status: ResourceStatus,

    /// The spec that was used to create/update this resource
    pub applied_spec: serde_json::Value,

    /// Provider-specific identifier (e.g., AWS ARN, GCP resource ID)
    pub provider_id: Option<String>,

    /// When the resource was created
    pub created_at: DateTime<Utc>,

    /// Last time we verified this against the provider
    pub last_verified_at: Option<DateTime<Utc>>,

    /// Retention state (if in Terminating)
    pub retention: Option<RetentionState>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ResourceStatus {
    Creating,
    Active,
    Updating,
    Deleting,
    Deleted,
    Failed { error: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RetentionState {
    /// Resource is live, will be deleted/snapshotted at given time
    Live { delete_at: DateTime<Utc> },
    /// Snapshot exists, will be deleted at given time
    Snapshot { snapshot_id: String, delete_at: DateTime<Utc> },
    /// Archived to cold storage
    Archived { archive_id: String, delete_at: DateTime<Utc> },
    /// Fully deleted, nothing remains
    Deleted,
}

/// State retrieved directly from the provider (cloud/on-prem)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderState {
    /// Provider-specific identifier
    pub provider_id: String,

    /// Resource kind as known by provider
    pub kind: String,

    /// Current configuration in the provider
    pub current_spec: serde_json::Value,

    /// Provider-reported status
    pub status: ProviderStatus,

    /// Provider-specific metadata (tags, labels, etc.)
    pub metadata: serde_json::Value,

    /// When the provider says it was last modified
    pub last_modified: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ProviderStatus {
    /// Resource exists and is healthy
    Available,
    /// Resource is being created/updated
    Pending,
    /// Resource exists but is unhealthy
    Degraded { reason: String },
    /// Resource is being deleted
    Deleting,
    /// Resource doesn't exist (returned by verify_provider when not found)
    NotFound,
}

/// Desired state from blueprint instantiation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Resource {
    pub kind: String,
    pub name: String,
    pub spec: serde_json::Value,
    pub depends_on: Vec<String>,
    pub lifecycle: ResourceLifecycle,
}

/// Service lifecycle states (matches state machine diagram)
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ServiceState {
    NeedProvisioning,
    Provisioning,
    Active,
    Updating,
    Suspending,
    Suspended,
    Terminating,
    Terminated,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceLifecycle {
    pub create_on: Vec<ServiceState>,
    pub delete_on: Vec<ServiceState>,
    pub on_suspend: SuspendAction,
    pub retention: Option<RetentionPolicy>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SuspendAction {
    Keep,      // Keep running
    Stop,      // Stop but don't delete (can restart)
    Delete,    // Delete immediately
    Snapshot,  // Snapshot then stop
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionPolicy {
    pub keep_for: Duration,
    pub then: RetentionAction,
    pub snapshot_retention: Option<Duration>,
    pub archive_retention: Option<Duration>,
    pub finally: FinalAction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RetentionAction {
    Snapshot,
    Archive,
    Delete,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FinalAction {
    Delete,
    KeepForever,  // For compliance/legal holds
}
```

### 1c. Service State Management

The `ServiceResolver` manages service-level state for tenants - tracking lifecycle state, important dates, and determining what actions are needed.

```rust
/// A service instance for a specific tenant
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceInstance {
    /// Tenant identifier
    pub tenant_id: String,

    /// Service name (e.g., "saas_platform")
    pub service_name: String,

    /// Blueprint version this instance is running
    pub blueprint_version: String,

    /// Current lifecycle state
    pub state: ServiceState,

    /// Context used to instantiate the blueprint
    pub context: TenantContext,

    // ─── Important Timestamps ─────────────────────────────────────────

    /// When the service was created
    pub created_at: DateTime<Utc>,

    /// When provisioning completed (entered Active)
    pub provisioned_at: Option<DateTime<Utc>>,

    /// When suspension was triggered (account deleted/suspended)
    pub suspended_at: Option<DateTime<Utc>>,

    /// When grace period expires → transition to Terminating
    pub termination_scheduled_at: Option<DateTime<Utc>>,

    /// When terminating started
    pub terminating_started_at: Option<DateTime<Utc>>,

    /// When fully terminated (all resources + snapshots gone)
    pub terminated_at: Option<DateTime<Utc>>,

    // ─── Tracking ─────────────────────────────────────────────────────

    /// Last time the service was reconciled
    pub last_reconciled_at: Option<DateTime<Utc>>,

    /// Last time drift detection ran
    pub last_drift_check_at: Option<DateTime<Utc>>,

    /// Current executing DAG (if any)
    pub current_execution_id: Option<Uuid>,

    /// Number of resources in each status
    pub resource_counts: ResourceCounts,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ResourceCounts {
    pub total: usize,
    pub active: usize,
    pub creating: usize,
    pub updating: usize,
    pub deleting: usize,
    pub failed: usize,
    pub pending_retention: usize,  // In Terminating, awaiting deletion
}

/// Context for blueprint instantiation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantContext {
    pub tier: String,                          // "free", "pro", "enterprise"
    pub features: HashMap<String, bool>,       // Feature flags
    pub variables: HashMap<String, String>,    // Custom variables
    pub version: Option<String>,               // App version override
}

/// Service resolver for querying and managing service state
#[async_trait]
pub trait ServiceResolver: Send + Sync {
    /// Get the current state of a service for a tenant
    async fn get_service(
        &self,
        tenant_id: &str,
        service_name: &str,
    ) -> Result<Option<ServiceInstance>>;

    /// List all services for a tenant
    async fn list_tenant_services(
        &self,
        tenant_id: &str,
    ) -> Result<Vec<ServiceInstance>>;

    /// Find services that need attention (state transitions, reconciliation, etc.)
    async fn find_actionable_services(
        &self,
        criteria: ActionableCriteria,
    ) -> Result<Vec<ServiceInstance>>;

    /// Update service state
    async fn update_service_state(
        &self,
        tenant_id: &str,
        service_name: &str,
        new_state: ServiceState,
    ) -> Result<ServiceInstance>;

    /// Record a state transition with timestamp
    async fn record_transition(
        &self,
        tenant_id: &str,
        service_name: &str,
        transition: StateTransition,
    ) -> Result<()>;

    /// Get upcoming deadlines (grace period expiry, retention deletions)
    async fn get_upcoming_deadlines(
        &self,
        within: Duration,
    ) -> Result<Vec<ServiceDeadline>>;
}

/// Criteria for finding services that need action
#[derive(Debug, Clone)]
pub struct ActionableCriteria {
    /// Services not reconciled within this duration
    pub stale_after: Option<Duration>,

    /// Services in specific states
    pub in_states: Option<Vec<ServiceState>>,

    /// Services with grace period expiring within this duration
    pub grace_expiring_within: Option<Duration>,

    /// Services with retention actions due
    pub retention_due: bool,

    /// Services with failed resources
    pub has_failures: bool,

    /// Limit results
    pub limit: Option<usize>,
}

/// A recorded state transition
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateTransition {
    pub from_state: ServiceState,
    pub to_state: ServiceState,
    pub triggered_by: TransitionTrigger,
    pub execution_id: Option<Uuid>,  // DAG that performed the transition
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TransitionTrigger {
    AccountCreated,
    BlueprintChanged { from_version: String, to_version: String },
    DriftDetected { resource_count: usize },
    AccountSuspended,
    GracePeriodExpired,
    RetentionComplete,
    ManualIntervention { operator: String, reason: String },
}

/// Upcoming deadline for a service
#[derive(Debug, Clone)]
pub struct ServiceDeadline {
    pub tenant_id: String,
    pub service_name: String,
    pub deadline_type: DeadlineType,
    pub deadline_at: DateTime<Utc>,
    pub time_remaining: Duration,
}

#[derive(Debug, Clone)]
pub enum DeadlineType {
    /// Grace period expires, will transition to Terminating
    GracePeriodExpiry,
    /// Resource retention period expires, needs snapshot/archive/delete
    ResourceRetention { resource_name: String, action: RetentionAction },
    /// Snapshot retention expires, needs deletion
    SnapshotExpiry { resource_name: String },
    /// Archive retention expires, needs deletion
    ArchiveExpiry { resource_name: String },
    /// Scheduled drift check
    DriftCheckDue,
}
```

### 2. Dynamic Tasks

Unlike static tasks, dynamic tasks are generated at runtime:

```rust
struct DynamicTask {
    /// Unique name (e.g., "create_database_main_db")
    name: String,

    /// The resource this task operates on
    resource: ResourceRef,

    /// Action type
    action: Action,  // Create, Update, Delete

    /// Task implementation (boxed async fn)
    execute: Box<dyn TaskFn>,

    /// Dependencies (other task names)
    depends_on: Vec<String>,

    /// Rollback task (optional)
    rollback: Option<Box<dyn TaskFn>>,
}
```

### 3. Reconciliation Engine

```rust
struct Reconciler {
    handlers: HashMap<String, Box<dyn ResourceHandler>>,
    db: StateStore,
    provider: Box<dyn Provider>,
}

impl Reconciler {
    /// Generate a plan by comparing desired vs actual state
    async fn plan(
        &self,
        blueprint: &Blueprint,
        tenant_id: &str,
        context: &TenantContext,  // tier, features, etc.
        verification_level: VerificationLevel,
    ) -> Result<Plan> {
        let mut actions = Vec::new();

        // Instantiate blueprint with context (resolve {{ }} expressions)
        let desired = blueprint.instantiate(context)?;

        for resource in &desired.resources {
            let handler = self.handlers.get(&resource.kind)?;

            // Level 1: Always check internal state (fast)
            let db_state = handler.verify_state(tenant_id, &resource.name, &self.db).await?;

            // Level 2: Optionally verify against provider (slower, for drift detection)
            let action = if verification_level == VerificationLevel::Full {
                let provider_state = handler.verify_provider(
                    tenant_id,
                    &resource.name,
                    self.provider.as_ref(),
                ).await?;

                // Check for drift between DB and provider
                if let (Some(ref db), Some(ref prov)) = (&db_state, &provider_state) {
                    if let Some(drift) = handler.detect_drift(db, prov) {
                        actions.push(Action::RepairDrift { drift, resource: resource.clone() });
                        continue;
                    }
                }

                self.determine_action(&db_state, &resource)
            } else {
                // Fast path: trust DB state
                self.determine_action(&db_state, &resource)
            };

            actions.push(action);
        }

        // Check for resources to delete (in actual but not in desired)
        // ...

        Ok(Plan { actions })
    }

    fn determine_action(&self, actual: &Option<ResourceState>, desired: &Resource) -> Action {
        match actual {
            None => Action::Create(desired.clone()),
            Some(state) if state.needs_update(&desired.spec) => {
                Action::Update { from: state.clone(), to: desired.clone() }
            }
            Some(_) => Action::NoOp(desired.clone()),
        }
    }

    /// Generate a DAG from the plan
    fn generate_dag(&self, tenant_id: &str, plan: &Plan) -> Dag {
        let mut tasks = Vec::new();

        for action in &plan.actions {
            let handler = self.handlers.get(&action.resource().kind)?;

            let task = match action {
                Action::Create(r) => handler.create_task(&r.spec),
                Action::Update { from, to } => handler.update_task(from, &to.spec),
                Action::Delete(r) => handler.delete_task(r),
                Action::RepairDrift { drift, resource } => handler.repair_drift_task(drift, resource),
                Action::NoOp(_) => continue,
            };

            tasks.push(task);
        }

        // Build DAG respecting depends_on
        build_dag_from_tasks(tenant_id, tasks)
    }
}

/// Verification depth for reconciliation
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerificationLevel {
    /// Fast: Only check DB state (routine reconciliation)
    StateOnly,
    /// Full: Check both DB state AND provider (drift detection)
    Full,
}

/// Actions produced by the reconciliation plan
#[derive(Debug, Clone)]
pub enum Action {
    Create(Resource),
    Update { from: ResourceState, to: Resource },
    Delete(ResourceState),
    RepairDrift { drift: Drift, resource: Resource },
    NoOp(Resource),
}

/// Detected drift between DB state and provider state
#[derive(Debug, Clone)]
pub struct Drift {
    pub resource_kind: String,
    pub resource_name: String,
    pub db_state: ResourceState,
    pub provider_state: ProviderState,
    pub differences: Vec<DriftDifference>,
}

#[derive(Debug, Clone)]
pub struct DriftDifference {
    pub field: String,
    pub expected: serde_json::Value,  // from DB
    pub actual: serde_json::Value,    // from provider
}
```

---

## Architecture: Hybrid Model

### Key Insight: Both Paths Coexist

The current library features remain fully valid. We add a **second path** for dynamic DAGs while keeping static DAGs unchanged:

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Hybrid Model                                  │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│   Path A: Static DAGs (existing, unchanged)                          │
│   ─────────────────────────────────────────                          │
│   - Defined with #[dag] / #[task] macros                            │
│   - Registered in DagRegistry at startup                             │
│   - Scheduler dispatches by task_name                                │
│   - Worker looks up task in DagRegistry, executes                    │
│                                                                      │
│   Path B: Dynamic DAGs (new capability)                              │
│   ─────────────────────────────────────────                          │
│   - Generated at runtime from blueprints                             │
│   - Scheduler validates task kinds exist on workers                  │
│   - Task definition (kind + action + spec) sent with assignment      │
│   - Worker resolves handler by kind, executes with spec              │
│                                                                      │
│   Shared Infrastructure:                                             │
│   ─────────────────────────────────────────                          │
│   - Scheduler (orchestration, state management)                      │
│   - Executor (task dispatch, concurrency)                            │
│   - Worker (task execution)                                          │
│   - Events (TaskStarted, TaskCompleted, etc.)                        │
│   - State (DagExecution, TaskState)                                  │
│   - Storage (persistence)                                            │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

### Late Binding at Worker

The key difference is **where task resolution happens**:

```
Static DAG:
  Scheduler ──► "run task create_user" ──► Worker ──► DagRegistry.get("create_user")

Dynamic DAG:
  Scheduler ──► { kind: "Database", action: "Create", spec: {...} } ──► Worker ──► HandlerRegistry.get("Database")
```

### Minimal Changes to Orchestrator

| Component | Change | Impact |
|-----------|--------|--------|
| TaskAssignment | Add optional `task_definition` field | Backward compatible |
| Worker | Check for task_definition, route accordingly | Minor |
| Executor | Add `supported_task_kinds()` method | New method |
| Scheduler | Add DAG validation for dynamic tasks | New method |

### TaskAssignment Extension

```rust
// events.rs - Extended TaskAssignment
TaskAssignment {
    // Existing fields (unchanged)
    execution_id: Uuid,
    dag_name: String,
    task_id: Uuid,
    task_name: String,
    attempt_id: Uuid,
    attempt: u32,
    max_attempts: u32,
    payload: serde_json::Value,
    timestamp: DateTime<Utc>,

    // NEW: Optional task definition for dynamic tasks
    // - None = static task (lookup by task_name in DagRegistry)
    // - Some = dynamic task (resolve handler by kind)
    task_definition: Option<TaskDefinition>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskDefinition {
    /// Resource kind (e.g., "Database", "StorageBucket", "Application")
    pub kind: String,

    /// Action to perform
    pub action: ResourceAction,

    /// Resource specification (kind-specific)
    pub spec: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ResourceAction {
    Create,
    Update,
    Delete,
    Verify,
}
```

### Worker Execution Flow

```rust
impl Worker {
    async fn execute_assignment(&self, assignment: TaskAssignment) -> Result<Value> {
        match assignment.task_definition {
            // Path B: Dynamic task
            Some(def) => {
                let handler = self.handler_registry
                    .get(&def.kind)
                    .ok_or_else(|| WorkerError::UnknownKind(def.kind.clone()))?;

                handler.execute(def.action, def.spec).await
            }

            // Path A: Static task (existing behavior)
            None => {
                let task = self.dag_registry
                    .get_task(&assignment.dag_name, &assignment.task_name)?;

                task.execute(assignment.payload).await
            }
        }
    }
}
```

### Scheduler Validation

```rust
impl Scheduler {
    /// Submit a dynamic DAG for execution
    pub async fn run_dynamic(&self, dag: DynamicDag) -> DagResult<ExecutionId> {
        // 1. Validate all task kinds are supported
        self.validate_task_kinds(&dag).await?;

        // 2. Convert to internal DAG representation
        let internal_dag = dag.into_dag();

        // 3. Run using existing infrastructure
        self.run(&internal_dag).await
    }

    async fn validate_task_kinds(&self, dag: &DynamicDag) -> DagResult<()> {
        let supported = self.executor.supported_task_kinds().await?;

        for task in &dag.tasks {
            if !supported.contains(&task.definition.kind) {
                return Err(SchedulerError::UnsupportedTaskKind {
                    kind: task.definition.kind.clone(),
                    supported: supported.into_iter().collect(),
                });
            }
        }
        Ok(())
    }
}
```

### ResourceHandler Trait (Worker-side)

```rust
/// Handler for a specific resource kind.
/// Registered in Worker's HandlerRegistry.
#[async_trait]
pub trait ResourceHandler: Send + Sync {
    /// The resource kind this handler manages (e.g., "Database")
    fn kind(&self) -> &str;

    /// Execute an action on this resource type
    async fn execute(
        &self,
        action: ResourceAction,
        spec: serde_json::Value,
    ) -> Result<serde_json::Value, ResourceError>;
}

// Example implementation
struct DatabaseHandler {
    db_client: DbClient,
}

#[async_trait]
impl ResourceHandler for DatabaseHandler {
    fn kind(&self) -> &str { "Database" }

    async fn execute(&self, action: ResourceAction, spec: Value) -> Result<Value> {
        let db_spec: DatabaseSpec = serde_json::from_value(spec)?;

        match action {
            ResourceAction::Create => self.create_database(&db_spec).await,
            ResourceAction::Update => self.update_database(&db_spec).await,
            ResourceAction::Delete => self.delete_database(&db_spec).await,
            ResourceAction::Verify => self.verify_database(&db_spec).await,
        }
    }
}
```

### Components Outside Orchestrator

These are **not part of the orchestrator crate** but use it:

1. **Blueprint Parser** (separate crate/module)
   - Parse YAML resource definitions
   - Support templating
   - Validate against schemas

2. **Reconciler** (separate crate/module)
   - Compare desired vs actual state
   - Generate action plans
   - Build DynamicDag structures

3. **Resource State Store** (application layer)
   - Track actual state per tenant
   - Support verification queries

---

## Resolved Questions

### Q1: How to handle task execution without registry? **RESOLVED**

**Solution:** Worker has two registries:
- `DagRegistry` for static tasks (existing)
- `HandlerRegistry` for dynamic tasks (new)

Worker checks `task_definition` field:
- `None` → lookup in DagRegistry by task_name
- `Some` → lookup in HandlerRegistry by kind

### Q2: Hybrid approach? **RESOLVED**

**Solution:** Yes, both paths coexist. See "Architecture: Hybrid Model" section.
- Static DAGs: unchanged, use macros
- Dynamic DAGs: new capability, use blueprints

---

## Open Questions

### Q3: How to identify dynamic tasks uniquely?

**Context:** `TaskState` references task by name for persistence.

**Proposal:** Use naming convention: `{kind}_{action}_{resource_name}`
- Example: `Database_Create_main_db`
- Unique within a DAG execution
- Human readable in logs/UI

### Q4: Blueprint storage and versioning?

- Store blueprints in DB or filesystem?
- Version control for blueprints?
- How to handle blueprint changes for existing tenants?
- Should blueprints be immutable once deployed?

### Q5: Verification strategy? **RESOLVED**

**Decision:** Two-level verification integrated into ResourceHandler trait and Reconciler.

Two levels of verification in ResourceHandler:

```rust
#[async_trait]
trait ResourceHandler {
    fn kind(&self) -> &str;

    /// Level 1: Verify against internal state (DB)
    /// - Fast, no external calls
    /// - Used for: routine reconciliation, state checks
    async fn verify_state(
        &self,
        tenant_id: &str,
        name: &str,
        db: &StateStore,
    ) -> Result<Option<ResourceState>>;

    /// Level 2: Verify against actual provider (cloud/on-prem)
    /// - Slower, may incur API costs
    /// - Used for: drift detection, healing, audits
    async fn verify_provider(
        &self,
        tenant_id: &str,
        name: &str,
        provider: &dyn Provider,
    ) -> Result<Option<ProviderState>>;

    /// Compare state vs provider, detect drift
    async fn detect_drift(
        &self,
        state: &ResourceState,
        provider: &ProviderState,
    ) -> Option<Drift>;
}
```

**When to use each:**

| Scenario | State (DB) | Provider (Cloud) |
|----------|------------|------------------|
| Normal reconciliation loop | ✅ | ❌ |
| Periodic drift detection (hourly/daily) | ✅ | ✅ |
| Before critical operations | ✅ | ✅ |
| After DAG completion (verification) | ✅ | ✅ |
| User-triggered audit | ✅ | ✅ |
| Cost-sensitive environments | ✅ | Scheduled only |

**Drift scenarios:**

| DB State | Provider State | Situation | Action |
|----------|----------------|-----------|--------|
| Exists | Exists (same) | In sync | None |
| Exists | Exists (different) | **Drift** | Update or alert |
| Exists | Missing | **Orphaned state** | Recreate or clean DB |
| Missing | Exists | **Orphaned resource** | Import or delete |
| Missing | Missing | In sync | None |

### Q6: Worker capability discovery?

How does Scheduler know which task kinds a Worker supports?
- A) Workers advertise capabilities on connect
- B) Static configuration
- C) Scheduler queries workers on-demand

### Q7: Rollback for dynamic tasks?

Should ResourceHandler define rollback logic?
```rust
trait ResourceHandler {
    // ...
    fn rollback_action(&self, action: ResourceAction) -> Option<ResourceAction> {
        match action {
            ResourceAction::Create => Some(ResourceAction::Delete),
            ResourceAction::Delete => None,  // Can't undo
            _ => None,
        }
    }
}
```

---

## Example Flow

```
1. Tenant "acme-corp" signs up for "pro" tier

2. System loads blueprint:
   blueprints/saas_platform.yaml

3. Tenant context:
   { tier: "pro", features: { caching: true }, version: "1.2.0" }

4. Reconciler.plan() compares:
   Desired: [Database, StorageBucket, Cache, Application]
   Actual:  [] (new tenant)

5. Plan generated:
   - Create Database "main_db"
   - Create StorageBucket "assets"
   - Create Cache "redis"
   - Create Application "api" (depends on above)

6. DAG generated:

   ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
   │ create_db    │     │create_bucket │     │ create_cache │
   └──────┬───────┘     └──────┬───────┘     └──────┬───────┘
          │                    │                    │
          └────────────────────┼────────────────────┘
                               ▼
                      ┌──────────────┐
                      │  create_app  │
                      └──────────────┘

7. Scheduler executes DAG

8. State persisted:
   - Resource states saved to DB
   - Execution history recorded
```

---

## Comparison with Existing Tools

| Tool | Approach | Our Differentiator |
|------|----------|-------------------|
| Terraform | Static HCL → Plan → Apply | Dynamic per-tenant, integrated with app |
| Pulumi | Code generates plan | YAML blueprints, no SDK needed |
| Crossplane | K8s CRDs | Not K8s dependent |
| Temporal | Workflow-as-code | Declarative blueprints |

---

## Next Steps (if pursued)

1. **Prototype Blueprint Parser** - Simple YAML with basic templating
2. **Define ResourceHandler trait** - Start with 1-2 resource types
3. **Prototype Reconciler** - Basic diff logic
4. **Evaluate execution model** - How to run dynamic tasks
5. **Design state schema** - How to persist resource state per tenant

---

## References

- [Terraform Internals](https://developer.hashicorp.com/terraform/internals)
- [Crossplane Composition](https://docs.crossplane.io/latest/concepts/compositions/)
- [CUE Language](https://cuelang.org/)
- [KCL Language](https://kcl-lang.io/)
