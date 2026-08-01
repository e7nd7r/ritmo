# ritmo — design documents

These are the working design records behind ritmo. They are kept as written:
each one captures the problem, the alternatives weighed, and the decision taken
at that point in time. Where a design was later superseded, the newer document
says so rather than the older one being rewritten.

Start with [architecture.md](./architecture.md) for the high-level picture.

## Architecture Decision Records

| Document | Description |
|----------|-------------|
| [003-orchestrator](./adr/003-orchestrator.md) | Core architecture, event model, scheduler/executor separation |

## Designs

| Document | Description |
|----------|-------------|
| [001-dag-types](./designs/001-dag-types.md) | DAG definition types and macro-based registration |
| [002-storage-backend](./designs/002-storage-backend.md) | Storage backend abstraction (PostgreSQL, in-memory) |
| [003-scheduler](./designs/003-scheduler.md) | Scheduler implementation — tick loop, state management |
| [003-scheduler-testing](./designs/003-scheduler-testing.md) | Scheduler testing scenarios and strategies |
| [004-task-idempotency-rollback](./designs/004-task-idempotency-rollback.md) | Task-level idempotency and rollback validation |
| [005-executor](./designs/005-executor.md) | Executor trait and LocalExecutor implementation |
| [006-k8s-executor](./designs/006-k8s-executor.md) | Kubernetes Jobs executor (planned) |
| [007-task-io](./designs/007-task-io.md) | Task input/output model and typed extractors |
| [008-playground](./designs/008-playground.md) | Playground CLI for exercising the scheduler |
| [009-scheduler-transactions](./designs/009-scheduler-transactions.md) | Transactional state updates, worker state machine |
| [010-rollback-orchestration](./designs/010-rollback-orchestration.md) | DAG-level rollback coordination |
| [011-cancellation](./designs/011-cancellation.md) | DAG cancellation (cooperative + forceful) |
| [012-task-execution-model](./designs/012-task-execution-model.md) | Task execution model |
| [013-dep-extractor-wiring](./designs/013-dep-extractor-wiring.md) | Wiring `Dep<T>` extractors from DAG to worker |
| [014-run-command-fixes](./designs/014-run-command-fixes.md) | Playground `run` command corrections |
| [015-dag-visualization-tui](./designs/015-dag-visualization-tui.md) | DAG visualization TUI |
| [016-orchestrator-facade](./designs/016-orchestrator-facade.md) | `Orchestrator` facade and builder |
| [017-observability](./designs/017-observability.md) | Tracing spans and metrics instrumentation |
| [018-bench-command](./designs/018-bench-command.md) | Bench command (load generator) |
| [019-tick-scaling](./designs/019-tick-scaling.md) | Tick loop scaling and distributed scheduling |

## Ideations

Exploratory documents. These are not commitments.

| Document | Description |
|----------|-------------|
| [001-dynamic-resource-orchestration](./ideations/001-dynamic-resource-orchestration.md) | Blueprints, service lifecycle management, retention policies |
