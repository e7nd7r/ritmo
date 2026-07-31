# ritmo development commands
#
# Usage: just <command>

default: check

# Playground Postgres URL
playground_db := "postgres://playground:playground_dev@localhost:5434/playground_dev"

# =============================================================================
# Verification
# =============================================================================

# Format, lint, build and test — matches CI
check: fmt-check clippy build test

# Check formatting
fmt-check:
    cargo fmt --all -- --check

# Apply formatting
fmt:
    cargo fmt --all

# Lint with warnings as errors
clippy:
    cargo clippy --all-targets --all-features -- -D warnings

# Build all crates
build:
    cargo build --all-targets

# Run unit tests
test:
    cargo test --all --no-fail-fast

# Run integration tests (requires the playground database)
test-integration: playground-ensure-db
    DATABASE_URL={{playground_db}} cargo test -p ritmo --features integration

# Build documentation
doc:
    cargo doc --no-deps --all-features --open

# =============================================================================
# Playground infrastructure
# =============================================================================

# Ensure playground-postgres container is running (reuses existing)
playground-ensure-db:
    @docker start playground-postgres 2>/dev/null || \
        docker run -d \
            --name playground-postgres \
            -e POSTGRES_USER=playground \
            -e POSTGRES_PASSWORD=playground_dev \
            -e POSTGRES_DB=playground_dev \
            -p 5434:5432 \
            --health-cmd "pg_isready -U playground" \
            --health-interval 5s \
            --health-timeout 5s \
            --health-retries 5 \
            postgres:18-alpine
    @echo "Waiting for playground-postgres to be healthy..."
    @until docker inspect --format='{{"{{"}}.State.Health.Status{{"}}"}}' playground-postgres 2>/dev/null | grep -q healthy; do sleep 1; done

# Apply migrations to the playground database
playground-migrate: playground-ensure-db
    sqlx migrate run --source crates/ritmo/migrations --database-url {{playground_db}}

# Start playground NATS + Postgres
playground-up: playground-ensure-db
    cd crates/ritmo-playground/infrastructure && docker compose up -d nats

# Stop playground infrastructure
playground-down:
    @docker stop playground-nats 2>/dev/null; docker rm playground-nats 2>/dev/null; true
    @docker stop playground-postgres 2>/dev/null; docker rm playground-postgres 2>/dev/null; true

# Stop playground infrastructure and remove volumes
playground-clean: playground-down
    @docker volume rm playground_postgres_data 2>/dev/null; true

# View playground NATS logs
playground-logs-nats:
    docker logs -f playground-nats

# View playground Postgres logs
playground-logs-db:
    docker logs -f playground-postgres

# =============================================================================
# Observability stack
# =============================================================================

# Start observability stack (Grafana, Prometheus, Tempo, Loki, Alloy)
playground-observability-up:
    cd crates/ritmo-playground/infrastructure && docker compose --profile observability up -d

# Stop observability stack
playground-observability-down:
    cd crates/ritmo-playground/infrastructure && docker compose --profile observability down

# View observability stack logs
playground-observability-logs:
    cd crates/ritmo-playground/infrastructure && docker compose --profile observability logs -f

# =============================================================================
# Playground CLI (in-memory storage)
# =============================================================================

# List available DAGs
playground-list:
    cargo run -p ritmo-playground -- list

# Run a DAG (usage: just playground-run <dag_name> [--payload '{}'])
playground-run *args:
    cargo run -p ritmo-playground -- run {{args}}

# Get execution status (usage: just playground-status <execution_id>)
playground-status id:
    cargo run -p ritmo-playground -- status {{id}}

# View execution history
playground-history *args:
    cargo run -p ritmo-playground -- history {{args}}

# Run a bench (usage: just playground-bench <dag> [options])
playground-bench *args:
    cargo run -p ritmo-playground -- bench {{args}}

# Start gRPC server with in-memory storage
playground-server *args:
    cargo run -p ritmo-playground -- server {{args}}

# Run in pub/sub mode with in-memory storage
playground-pubsub *args:
    cargo run -p ritmo-playground -- pubsub {{args}}

# =============================================================================
# Playground CLI (Postgres storage)
# =============================================================================

# List available DAGs (Postgres)
playground-list-pg: playground-ensure-db
    cargo run -p ritmo-playground -- list --db {{playground_db}}

# Run a DAG with Postgres (usage: just playground-run-pg <dag_name> [--payload '{}'])
playground-run-pg *args: playground-ensure-db
    cargo run -p ritmo-playground -- run --db {{playground_db}} {{args}}

# Get execution status from Postgres (usage: just playground-status-pg <execution_id>)
playground-status-pg id: playground-ensure-db
    cargo run -p ritmo-playground -- status --db {{playground_db}} {{id}}

# View execution history from Postgres
playground-history-pg *args: playground-ensure-db
    cargo run -p ritmo-playground -- history --db {{playground_db}} {{args}}

# Run a bench with Postgres storage
playground-bench-pg *args: playground-ensure-db
    cargo run -p ritmo-playground -- bench --db {{playground_db}} {{args}}

# Start gRPC server with Postgres storage
playground-server-pg *args: playground-ensure-db
    cargo run -p ritmo-playground -- server --db {{playground_db}} {{args}}

# Run in pub/sub mode with Postgres storage
playground-pubsub-pg *args: playground-ensure-db
    cargo run -p ritmo-playground -- pubsub --db {{playground_db}} {{args}}

# =============================================================================
# gRPC client (requires the playground server running)
# =============================================================================

# gRPC: List DAGs
playground-grpc-list:
    grpcurl -plaintext -import-path crates/ritmo-playground/proto -proto playground.proto localhost:50051 playground.Orchestrator/ListDAGs

# gRPC: Schedule a DAG (usage: just playground-grpc-schedule <dag_name> [payload])
playground-grpc-schedule dag payload='{}':
    grpcurl -plaintext -import-path crates/ritmo-playground/proto -proto playground.proto -d '{"dag_name": "{{dag}}", "payload": "{{payload}}"}' localhost:50051 playground.Orchestrator/ScheduleDAG

# gRPC: Get execution status (usage: just playground-grpc-status <execution_id>)
playground-grpc-status id:
    grpcurl -plaintext -import-path crates/ritmo-playground/proto -proto playground.proto -d '{"execution_id": "{{id}}"}' localhost:50051 playground.Orchestrator/GetStatus

# gRPC: Cancel execution (usage: just playground-grpc-cancel <execution_id>)
playground-grpc-cancel id:
    grpcurl -plaintext -import-path crates/ritmo-playground/proto -proto playground.proto -d '{"execution_id": "{{id}}"}' localhost:50051 playground.Orchestrator/CancelExecution

# gRPC: Resume execution (usage: just playground-grpc-resume <execution_id>)
playground-grpc-resume id:
    grpcurl -plaintext -import-path crates/ritmo-playground/proto -proto playground.proto -d '{"execution_id": "{{id}}"}' localhost:50051 playground.Orchestrator/ResumeExecution
