# Orchestrator Playground Infrastructure

Docker Compose configuration for the orchestrator playground services.

## Services

| Service | Image | Port | Description |
|---------|-------|------|-------------|
| postgres | postgres:18-alpine | 5434 | PostgreSQL database for scheduler state |
| nats | nats:2.10 | 4222, 8222 | NATS messaging with JetStream |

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

## Cleanup

```bash
# Stop services
docker compose down

# Stop and remove volumes (deletes data)
docker compose down -v
```
