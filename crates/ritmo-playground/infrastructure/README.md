# Orchestrator Playground Infrastructure

Docker Compose configuration for the orchestrator playground services.

## Services

| Service | Image | Port | Description |
|---------|-------|------|-------------|
| postgres | postgres:18-alpine | 5434 | PostgreSQL database for scheduler state |
| nats | nats:2.10 | 4222, 8222 | NATS messaging with JetStream |
| alloy | grafana/alloy | 4317, 4318 | OTLP receiver (observability profile) |
| loki | grafana/loki:3.0.0 | 3100 | Log storage (observability profile) |
| tempo | grafana/tempo | 3200 | Trace storage (observability profile) |
| prometheus | prom/prometheus | 9090 | Metrics scraping (observability profile) |
| grafana | grafana/grafana:11.0.0 | 3000 | Dashboard UI (observability profile) |

## Quick Start

```bash
# Start all services
docker compose up -d

# Verify services are healthy
docker compose ps

# Check NATS health
curl http://localhost:8222/healthz
```

## Connection Details

### PostgreSQL

```
Host: localhost
Port: 5434
Database: playground_dev
User: playground
Password: playground_dev

Connection string:
postgres://playground:playground_dev@localhost:5434/playground_dev
```

### NATS

```
Client URL: nats://localhost:4222
Monitoring: http://localhost:8222
JetStream: enabled
```

## Usage with Playground

```bash
# Run with database connection
DATABASE_URL=postgres://playground:playground_dev@localhost:5434/playground_dev \
  cargo run -p orchestrator-playground -- run simple_pipeline

# Run with NATS (pub/sub mode)
DATABASE_URL=postgres://playground:playground_dev@localhost:5434/playground_dev \
NATS_URL=nats://localhost:4222 \
  cargo run -p orchestrator-playground -- pubsub
```

## Observability Stack

The observability services run under the `observability` Docker Compose profile.

### Start the Stack

```bash
# From repo root
just playground-observability-up

# Or directly
cd apps/orchestrator-playground/infrastructure
docker compose --profile observability up -d
```

### Start the Playground with OTLP Export

```bash
# Start the server with OTLP trace export to Alloy
just playground-server --otlp-endpoint http://localhost:4317

# Schedule a DAG to generate telemetry
just playground-grpc-schedule simple_pipeline
```

### Access the UIs

| Service | URL | Notes |
|---------|-----|-------|
| Grafana | http://localhost:3000 | Auto-login as admin, pre-loaded dashboard |
| Prometheus | http://localhost:9090 | Check targets at /targets |
| Tempo | http://localhost:3200 | Trace storage API |
| Loki | http://localhost:3100 | Log storage API |

### Verify

```bash
# Check Prometheus is scraping the playground
curl -s localhost:9090/api/v1/targets | jq '.data.activeTargets[].health'

# Check playground metrics
curl localhost:8080/metrics
```

### Stop the Stack

```bash
just playground-observability-down
```

## Cleanup

```bash
# Stop services
docker compose down

# Stop and remove volumes (deletes data)
docker compose down -v
```
