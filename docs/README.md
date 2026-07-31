# ritmo — design documents

DAG-based task orchestration library. Provides scheduling, execution, and state management for complex workflows.

## Overview

- [architecture.md](./architecture.md) - High-level architecture overview

The orchestrator is a generic DAG executor that supports:
- Static DAGs defined with `#[dag]` / `#[task]` macros
- Dynamic DAGs generated from blueprints at runtime
- Task retry with exponential backoff
- Rollback coordination for failed DAGs
- Crash recovery and state persistence

## Architecture Decision Records (ADR)

| Document | Description |
|----------|-------------|
| [003-orchestrator](./adr/003-orchestrator.md) | Core orchestrator architecture, event model, scheduler/executor separation |

## Design Documents

| Document | Description |
|----------|-------------|
| [001-dag-types](./designs/001-dag-types.md) | DAG definition types and macro-based registration |
| [002-storage-backend](./designs/002-storage-backend.md) | Storage backend abstraction (PostgreSQL, in-memory) |
| [003-scheduler](./designs/003-scheduler.md) | Scheduler implementation - tick loop, state management |
| [003-scheduler-testing](./designs/003-scheduler-testing.md) | Scheduler testing scenarios and strategies |
| [004-task-idempotency-rollback](./designs/004-task-idempotency-rollback.md) | Task-level idempotency and rollback validation |
| [005-executor](./designs/005-executor.md) | Executor trait and LocalExecutor implementation |
| [006-k8s-executor](./designs/006-k8s-executor.md) | Kubernetes Jobs executor (planned) |
| [007-task-io](./designs/007-task-io.md) | Task input/output model and typed extractors |
| [008-playground](./designs/008-playground.md) | Playground CLI for testing orchestrator |
| [009-scheduler-transactions](./designs/009-scheduler-transactions.md) | Transactional state updates, worker state machine |
| [010-rollback-orchestration](./designs/010-rollback-orchestration.md) | DAG-level rollback coordination |
| [011-cancellation](./designs/011-cancellation.md) | DAG cancellation (cooperative + forceful) |

## Ideations

| Document | Description |
|----------|-------------|
| [001-dynamic-resource-orchestration](./ideations/001-dynamic-resource-orchestration.md) | Dynamic resource orchestration with blueprints, service lifecycle management, retention policies |

## References

_Service-specific external documentation._
