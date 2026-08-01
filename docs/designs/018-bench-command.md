---
title: "DES-018: Bench Command (Load Generator)"
date: 2026-02-07
status: approved
iteration: 1
author: Esteban Dorador <me@estebandorador.dev>
tags: [design, orchestrator, playground, benchmarking, load-testing, performance, fast-rich]
priority: high
related_adrs: []
related_designs: [DES-008, DES-017]
trackId: F8
changelog:
  - 2026-02-07 (v1): Initial draft
---

# DES-018: Bench Command (Load Generator)

## Overview

Replace the original "test suites" concept (DES-008 §11) with a **`bench` command** — a load generator that submits DAG executions at a configurable, time-varying rate. Combined with the observability stack (DES-017 Phase 3), this lets developers stress the scheduler under controlled conditions and watch metrics in real-time on the Grafana dashboard.

The command accepts one or more DAG names. When multiple DAGs are specified, the generator **randomly picks one** for each submission. Since all orchestrator metrics carry the `dag` label, Grafana can filter per-DAG even in mixed runs — so metric consistency is preserved through label filtering, not workload restriction.

## Goals

1. Provide a CLI command to generate sustained load against the orchestrator scheduler
2. Support **rate scaling over time** via a scale factor (`--scale`)
3. Decouple bench (submission rate) from server config (executor concurrency) — each tuned independently
4. Support **multi-DAG runs** with random DAG selection per submission
5. Generate realistic random payloads using the `fake` crate (Rust faker library)
6. Produce clean, per-DAG-filterable metrics visible in Grafana
7. Run as a **pure gRPC client** — bench submits to a running playground server

## Non-Goals

- Correctness test suites (basic, recovery, concurrency, etc.) — those remain separate under the existing `test` command
- Chaos/failure injection — remains under the `chaos` command
- In-process (local mode) benchmarking — bench always targets a running gRPC server

---

## 1. Rate Model: Scale + Noise Composition

The submission rate is the composition of two independent functions:

```
rate(t) = max(1, base_rate × scale(t) × (1 + noise(t)))
```

Where:
- `base_rate` = initial DAGs/minute (`--rate`)
- `scale(t)` = **trend function** — how overall load grows over time (default: constant)
- `noise(t)` = **variability function** — oscillation layered on top (default: none)
- `max(1, ...)` = rate never drops below 1 DAG/min

This separates two concerns:
- **"How does load grow?"** → scale function
- **"How much does it fluctuate?"** → noise function

### Scale Functions (trend)

The scale function `s(t)` returns a multiplier ≥ 1 that controls the overall trajectory.

| Function | Formula | Description |
|----------|---------|-------------|
| `constant` | `s(t) = 1` | Flat rate throughout (default) |
| `linear:P` | `s(t) = 1 + (P − 1) × t/d` | Linear ramp from 1× to P× |
| `exp:P` | `s(t) = P^(t/d)` | Exponential growth from 1× to P× |

Where `P` = peak multiplier, `d` = duration.

**Examples:**

```
--scale constant         # 10/min stays 10/min
--scale linear:5         # 10/min → 50/min linearly
--scale exp:10           # 10/min → 100/min exponentially
```

### Noise Functions (variability)

The noise function `n(t)` returns a value in `[-A, +A]` that adds oscillation around the scale curve.

| Function | Formula | Description |
|----------|---------|-------------|
| `none` | `n(t) = 0` | No variability (default) |
| `sine:A:P` | `n(t) = A × sin(2π × t / P)` | Smooth oscillation, amplitude A, period P |
| `sawtooth:A:P` | `n(t) = A × (2 × (t%P)/P − 1)` | Ramp-up-then-drop, amplitude A, period P |
| `spike:M:P` | `n(t) = M` for 2s every P, else 0 | Sharp burst of M× every P seconds |
| `random:A` | `n(t) = A × rand(−1, 1)` | Uniform random jitter ±A |

Where `A` = amplitude (fraction, e.g. 0.3 = ±30%), `P` = period, `M` = spike multiplier.

**Examples:**

```
--noise sine:0.3:30s       # ±30% smooth wave, 30s period
--noise sawtooth:0.5:60s   # ramps ±50% every 60s then drops
--noise spike:2:45s        # 2× burst for 2s every 45s
--noise random:0.2         # ±20% random jitter per submission
```

### Composition Examples

```
                   scale(t)     noise(t)           Result
                   ────────     ────────           ──────
constant + none    ________     ________           ________
                                                   (flat)

linear:5 + none       /         ________              /
                     /                               /
                   /                               /
                                                   (clean ramp)

linear:3 + sine   /            ∿∿∿∿∿∿∿           /∿∿∿
                 /                               /∿∿
               /                               /∿
                                               (ramp with waves)

constant + spike   ________    _╻__╻__╻_        _╻__╻__╻_
                                                (flat with bursts)

exp:10 + random       /|       ░░░░░░░░░           ░/|░
                    / |                          ░/ |░
                  /   |                        ░/   |░
                                               (exponential with jitter)
```

### Cumulative Submission Model

The rate generator uses a **cumulative approach** rather than sleep-based intervals. On each 100ms tick:

```
expected(t) = ∫₀ᵗ rate(τ) / 60 dτ
deficit     = expected(t) - actual_sent
```

If `deficit ≥ 1`, that many submissions are pushed into the dispatch channel. This self-corrects for timing jitter and handles bursty noise functions naturally.

Closed-form integrals for scale functions (noise is applied per-tick, not integrated):

| Scale | ∫₀ᵗ scale(τ) dτ |
|---|---|
| `constant` | `t` |
| `linear:P` | `t + (P−1) × t² / (2d)` |
| `exp:P` | `d × (P^(t/d) − 1) / ln(P)` |

---

## 2. CLI Interface

```
playground bench <dag>... [options]

REQUIRED:
  <dag>...                 One or more DAG names (e.g., simple_pipeline diamond fanout)
                           When multiple DAGs are given, each submission picks one at random.

RATE CONTROL:
  --rate <n>               Base submission rate in DAGs/minute (default: 10)
  --duration <dur>         Bench duration (e.g., 1m, 5m, 30m) (default: 1m)
  --scale <fn>             Scale function for trend (default: constant)
                           constant | linear:<peak> | exp:<peak>
  --noise <fn>             Noise function for variability (default: none)
                           none | sine:<amp>:<period> | sawtooth:<amp>:<period>
                           spike:<mult>:<period> | random:<amp>

BURST MODE (alternative to rate control):
  --burst <n>              Submit N DAGs as fast as possible, then wait for completion

SERVER (bench always targets a running gRPC server):
  --host <addr>            Server host (default: localhost)
  --port <n>               Server gRPC port (default: 50051)
  --max-parallelism <n>    Concurrent gRPC dispatcher tasks (default: num CPUs)

INPUTS:
  --inputs <path>          JSONL file with {dag, data} entries (overrides positional DAGs)
                           Each line: {"dag": "simple_pipeline", "data": {"key": "val"}}
                           Cycles through entries; DAG distribution = entry frequency
                           Without --inputs, faker payloads are generated automatically.

OUTPUT:
  --live                   Print live stats to stderr (rate, completed, failed, p50/p95)
  --summary                Print summary report at end (default: on)
  --json                   Output summary as JSON
```

### Examples

```bash
# Terminal 1: Start the server (with observability for Grafana)
just playground-server --otlp-endpoint http://localhost:4317

# Terminal 2: Run bench against it
# ─────────────────────────────────────────────

# Constant load: 10 simple_pipeline/min for 5 minutes
just playground-bench simple_pipeline --rate 10 --duration 5m

# Linear ramp from 10 to 50/min over 5 minutes
just playground-bench diamond --rate 10 --scale linear:5 --duration 5m

# Exponential ramp to 10× — find the breaking point
just playground-bench simple_pipeline --rate 5 --scale exp:10 --duration 10m

# Constant rate with sine wave variability (±30%, 30s period)
just playground-bench diamond --rate 20 --noise sine:0.3:30s --duration 5m

# Linear ramp with random jitter — realistic traffic
just playground-bench simple_pipeline --rate 10 --scale linear:3 --noise random:0.2 --duration 5m

# Constant rate with periodic spikes (3× burst every 45s)
just playground-bench fanout --rate 10 --noise spike:3:45s --duration 5m

# Multi-DAG: randomly pick between 3 DAG types each submission
just playground-bench simple_pipeline diamond fanout --rate 20 --duration 5m

# Multi-DAG with ramp + noise (faker payloads are automatic)
just playground-bench simple_pipeline diamond typed_io \
  --rate 10 --scale linear:5 --noise sine:0.3:20s --duration 10m

# Burst: submit 100 DAGs ASAP, measure completion
just playground-bench fanout --burst 100

# Inputs file: DAG + payload per line (cycles through, controls DAG distribution)
# workload.jsonl:
#   {"dag": "simple_pipeline", "data": {"name": "Alice"}}
#   {"dag": "simple_pipeline", "data": {"name": "Bob"}}
#   {"dag": "diamond", "data": {"priority": "high"}}
just playground-bench --rate 10 --duration 5m --inputs workload.jsonl

# Different concurrency? Restart the server with a different config:
# just playground-server --concurrency 2 --otlp-endpoint http://localhost:4317
```

---

## 3. Architecture

### Module Structure

```
apps/ritmo-playground/src/
├── bench/
│   ├── mod.rs          # bench command entry point + gRPC client setup
│   ├── rate.rs         # scale functions, noise functions, rate(t) composition
│   ├── runner.rs       # submission loop + DAG pool random selection
│   ├── stats.rs        # per-DAG stats, fast-rich live display + summary tables
│   └── inputs.rs       # payload generation (fixed, faker, file)
├── cli/mod.rs          # add Bench command variant
└── main.rs             # wire bench command
```

### Concurrent Pipeline (runner.rs)

The bench uses a **3-stage concurrent pipeline** connected by channels to decouple rate generation from gRPC dispatch:

```
┌──────────────┐   bounded    ┌──────────────┐   unbounded   ┌──────────────┐
│    Rate      │   channel    │  Dispatcher  │   channel     │    Stats     │
│   Generator  │ ──────────►  │   Pool       │ ──────────►   │  Collector   │
│   (1 task)   │  (dag,       │  (N tasks)   │  (exec_id,    │  (1 task)    │
│              │   payload)   │              │   dag, dur,   │              │
│  cumulative  │              │  ScheduleDAG │   status)     │  fast-rich   │
│  rate(t)     │              │  GetStatus   │               │  live table  │
│  tick: 100ms │              │  via gRPC    │               │  + summary   │
└──────────────┘              └──────────────┘               └──────────────┘
```

The bench command is a **pure gRPC client** — it does not run a scheduler or executor. The server must be started separately (e.g., `just playground-server`).

#### Stage 1: Rate Generator (1 tokio task)

Runs on a fixed 100ms tick. Each tick:
1. Compute `expected(t)` — cumulative submissions that should exist by time `t`
2. Compute `deficit = expected(t) - actual_sent`
3. For each unit of deficit: pick a random DAG, generate a payload, send `(dag, payload)` into the dispatch channel
4. After `--duration` elapses, close the channel (signals dispatchers to drain)

```
expected(t) = ∫₀ᵗ rate(τ)/60 dτ

rate(t) = max(1, base_rate × scale(t) × (1 + noise(t)))
```

The cumulative approach self-corrects: if a tick takes longer than 100ms, the next tick sends a larger batch to catch up.

#### Stage 2: Dispatcher Pool (N tokio tasks, `--max-parallelism N`, default: num CPUs)

Each dispatcher:
1. Receives `(dag, payload)` from the channel
2. Calls `ScheduleDAG` via gRPC — records `submit_time`
3. Polls `GetStatus` until execution reaches a terminal state (completed/failed/cancelled)
4. Sends `(exec_id, dag, duration, status)` to the stats channel

Multiple dispatchers parallelize gRPC calls. At high rates, a single dispatcher would bottleneck on round-trip latency — N dispatchers keep the pipeline flowing. Default is `std::thread::available_parallelism()` (num CPUs).

#### Stage 3: Stats Collector (1 tokio task)

Receives completion events from dispatchers:
- Tracks per-DAG and overall: submitted, completed, failed, cancelled
- Records end-to-end latency (submit_time → terminal state)
- Computes running p50, p95, p99
- Updates `fast-rich` live display every 5 seconds
- After all dispatchers finish, renders the final summary

#### Backpressure

The dispatch channel is **bounded** (default capacity: 64). If all dispatchers are busy with slow gRPC calls:
- Channel fills up → rate generator blocks on send
- The achieved rate falls behind the target rate
- Stats report shows `actual rate < target rate` — this IS the benchmark result
- A warning is logged: `[warn] backpressure: dispatch channel full, rate generator stalled`

This is the correct behavior: backpressure means the server can't keep up, which is exactly what we're measuring.

#### Burst Mode Behavior

In burst mode (`--burst N`), the rate generator pushes all N submissions into the channel immediately (no rate limiting). The `--max-parallelism` dispatcher tasks consume them concurrently. The bench completes when all N executions reach a terminal state.

### Stats Collector (stats.rs)

Tracks per-bench-run (client-side measurements):
- Total submitted / completed / failed / cancelled (per DAG + overall)
- Submission rate: target vs actual (actual < target = backpressure detected)
- End-to-end latency: min, max, mean, p50, p95, p99 (submit → terminal state)
- Channel depth: peak and average (backpressure indicator)
- Time to first completion
- Total wall-clock time

Server-side metrics (tick duration, executor utilization, task-level stats) are visible in Grafana — the bench CLI focuses on what the client observes.

### Input Sources (inputs.rs)

The rate generator needs two things per submission: **which DAG** and **what payload**. Three input modes:

| Mode | DAG Selection | Payload | Use Case |
|------|--------------|---------|----------|
| Positional DAGs (default) | Random from args | Faker-generated | General benchmarking |
| `--inputs <path>` | From file entries | From file entries | Reproducible workloads |

Faker payloads are the default when using positional DAGs — no flag needed. DAGs with typed inputs would fail on empty `{}`, so faker ensures every run produces valid data out of the box.

#### Inputs File (`--inputs <path>`)

A JSONL file where each line specifies both the DAG and its payload:

```jsonl
{"dag": "simple_pipeline", "data": {"name": "Alice", "amount": 100}}
{"dag": "simple_pipeline", "data": {"name": "Bob", "amount": 200}}
{"dag": "simple_pipeline", "data": {"name": "Charlie", "amount": 50}}
{"dag": "diamond", "data": {"priority": "high"}}
{"dag": "typed_io", "data": {"value": 42}}
```

The generator cycles through entries in order. DAG distribution is controlled by entry frequency — in the example above, `simple_pipeline` gets 60% of submissions, `diamond` 20%, `typed_io` 20%.

When using `--inputs`, positional DAG args are not required.

#### Faker Payloads (default)

Uses the [`fake`](https://crates.io/crates/fake) crate to generate random but realistic JSON payloads. Each submission gets a unique payload:

```json
{
  "id": "a3f8c2e1-...",
  "name": "Dr. Sarah Mitchell",
  "email": "sarah.mitchell@example.com",
  "amount": 4523.87,
  "priority": "high",
  "tags": ["urgent", "billing"],
  "timestamp": "2026-02-07T14:32:00Z"
}
```

DAGs can optionally register a `PayloadSchema` for richer faker data. DAGs without a schema get a default object with `id`, `name`, `value`, and `timestamp` fields.

---

## 4. Burst Mode

An alternative to rate-based load:

```bash
# Burst single DAG
just playground-bench diamond --burst 100

# Burst across multiple DAGs (100 total, randomly distributed)
just playground-bench simple_pipeline diamond fanout --burst 100
```

Burst mode submits all N DAGs as fast as possible (no rate limiting), then waits for all executions to complete. With multiple DAGs, each submission randomly picks from the pool. Useful for:
- Measuring peak throughput
- Finding maximum scheduler capacity
- Quick smoke tests

The summary reports total wall-clock time and effective throughput (DAGs/minute achieved).

---

## 5. Terminal Output with `fast-rich`

Uses [`fast-rich`](https://crates.io/crates/fast-rich) (Rust port of Python's Rich) for beautiful terminal output: styled text, tables, panels, progress bars, and live display.

### Live Stats Display

When `--live` is enabled (default for TTY), uses `fast-rich` **Live display** for flicker-free real-time updates:

```rust
use fast_rich::prelude::*;

let console = Console::new();
let mut table = Table::new();
table.add_column("Metric");
table.add_column("Value");
// Update rows every 5s with current stats...
console.print_renderable(&table);
```

Renders a live-updating table:

```
┌──────────────┬───────────────────────────┐
│ Metric       │ Value                     │
├──────────────┼───────────────────────────┤
│ Elapsed      │ 2m30s                     │
│ Rate         │ 28/min (target: 30)       │
│ Submitted    │ 75                        │
│ Completed    │ 61                        │
│ Failed       │ 2                         │
│ DAG p50/p95  │ 1.2s / 3.4s              │
└──────────────┴───────────────────────────┘
```

Updated every 5 seconds via live display (no flicker). Does not interfere with `--json` output on stdout.

---

## 6. Summary Report

Rendered using `fast-rich` **Panel** + **Table** components:

```
╭──────────────────── Bench Summary ────────────────────╮
│  DAGs: simple_pipeline, diamond, fanout               │
│  Duration: 5m00s │ Rate: 10/min │ Server: :50051      │
│  Scale: linear:5 │ Noise: sine:0.3:20s                │
╰──────────────────────────────────────────────────────╯

┌─────────────────┬──────────┬───────────┬────────┬───────┬───────┐
│ DAG             │ Submitted│ Completed │ Failed │  p50  │  p95  │
├─────────────────┼──────────┼───────────┼────────┼───────┼───────┤
│ simple_pipeline │       52 │   51 (98%)│      1 │ 0.9s  │ 1.8s  │
│ diamond         │       49 │   48 (98%)│      1 │ 1.4s  │ 3.2s  │
│ fanout          │       49 │   48 (98%)│      1 │ 2.1s  │ 4.7s  │
├─────────────────┼──────────┼───────────┼────────┼───────┼───────┤
│ [bold]Total     │      150 │  147 (98%)│      3 │       │       │
└─────────────────┴──────────┴───────────┴────────┴───────┴───────┘

┌──────────────────┬──────────────────────────┐
│ Throughput       │                          │
├──────────────────┼──────────────────────────┤
│ Peak rate        │ 50/min (at t=5m00s)      │
│ Effective        │ 29.4/min completed       │
│ Avg latency      │ 1.5s (schedule → done)   │
└──────────────────┴──────────────────────────┘

Executor utilization is visible in Grafana (server-side metric).
```

When a single DAG is specified, the per-DAG table collapses to a single row.

With `--json`, tables are skipped and a JSON object is emitted to stdout for programmatic consumption.

---

## 7. justfile Commands

```just
# Run a bench (usage: just playground-bench <dag> [options])
playground-bench *args:
    cargo run -p ritmo-playground -- bench {{args}}

# Run a bench with Postgres storage
playground-bench-pg *args: playground-ensure-db
    cargo run -p ritmo-playground -- bench --db {{playground_db}} {{args}}
```

---

## 8. Observability Integration

The bench command does NOT add new metrics — it leverages the existing metrics from DES-017 Phase 1:

| What to Watch | Metric | Grafana Panel |
|---|---|---|
| Submission rate | `orchestrator_dag_started_total` rate | DAGs Started/Completed/Failed |
| Scheduler health | `orchestrator_tick_duration_seconds` p95 | Tick Duration |
| Task throughput | `orchestrator_task_completed_total` rate | Task Throughput |
| Saturation | `orchestrator_executor_running_tasks` | Executor Utilization |
| DAG latency | `orchestrator_dag_duration_seconds` p50/p95 | DAG Duration |

Recommended workflow (3 terminals):

```bash
# Terminal 1: Start observability stack
just playground-observability-up

# Terminal 2: Start server with OTLP export
just playground-server --otlp-endpoint http://localhost:4317

# Terminal 3: Run bench
just playground-bench simple_pipeline diamond \
  --rate 10 --scale linear:5 --noise sine:0.3:20s --duration 5m
```

Then open Grafana at `localhost:3000` and watch metrics in real-time. Compare runs by varying scale/noise functions, `--rate`, or restarting the server with different `--concurrency`.

---

## 9. DAGs for Benchmarking

Existing DAGs suited for different benchmark profiles:

| DAG | Shape | Tasks | Good For |
|-----|-------|-------|----------|
| `simple_pipeline` | Linear (3 tasks) | 3 | Baseline throughput |
| `diamond` | Parallel branches + join | 4 | Concurrency stress |
| `fanout` | Wide fan-out/fan-in | 12 | Executor saturation |
| `slow` | Sequential slow tasks | 3 | Long-running stability |
| `flaky` | Random failures | 3 | Error rate under load |
| `typed_io` | Typed data flow | 3 | Payload variation |
| `data_processing` | Multi-stage transform | 4 | Data-heavy workloads |

No new DAGs are needed. Mix and match for realistic workloads:

```bash
# Lightweight mix (fast DAGs)
just playground-bench simple_pipeline diamond --rate 30 --scale linear:5 --duration 5m

# Heavy mix (executor-saturating)
just playground-bench fanout slow diamond --rate 10 --scale linear:3 --duration 10m

# Error-prone mix (test failure handling under load)
just playground-bench simple_pipeline flaky failing_pipeline --rate 20 --duration 5m
```

---

## 10. Implementation Plan

### Phase 1: Core bench command (this PR)

1. Add `fake`, `rand`, and `fast-rich` crate dependencies
2. Add `Bench` variant to CLI with all flags (multi-DAG positional args)
3. Implement `bench/rate.rs` — scale functions, noise functions, cumulative rate model
4. Implement `bench/inputs.rs` — faker payload generation + JSONL file strategy
5. Implement `bench/runner.rs` — 3-stage concurrent pipeline (rate generator → dispatchers → stats collector) with bounded channel
6. Implement `bench/stats.rs` — per-DAG collection, live display, summary report (using `fast-rich` tables/panels)
7. Wire into `main.rs`
8. Add justfile commands
9. Manual verification with Grafana dashboard

### Phase 2: Enhancements (future)

- Per-DAG custom `PayloadSchema` registrations for richer faker data
- `--compare` mode: run two configs back-to-back and diff results
- Export bench results to JSON for CI regression tracking
- Grafana annotations marking bench start/end times
