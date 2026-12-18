# Cronos Project Context

## Architecture & Tooling
*   **System**: Decentralized work-coordination engine, at-least-once execution.
*   **Stack**: Go >=1.25, PostgreSQL >=17 (datastore only, no external lock managers), Docker Compose (local single-node cluster MVP).
*   **Execution**: Single modular binary (`cronos --role=api`, `cronos --role=worker`). Traps `SIGTERM`/`SIGINT` for graceful shutdown.
*   **Observability**: OpenTelemetry tracing (Jaeger via OTLP), structured JSON logging (`slog`). Root Trace ID = `workflow_id`. Logs enriched with Trace/Span IDs.
*   **API Framework**: `net/http`. Contract auto-generated from code annotations using `swaggo` into `api/swagger.json` and `api/swagger.yaml`, which are committed and never hand-edited (see Generate API Contract below). No manual YAML maintenance.
*   **Migrations**: Numbered SQL files (e.g., `001_initial_schema.sql`, manual `N_down.sql` for rollback).

## Core Invariants & Constraints
*   **Concurrency**: Postgres row-level locks strictly enforced via `SELECT ... FOR UPDATE SKIP LOCKED`.
*   **Leases**: No two workers possess a valid lease simultaneously. Terminal commits require optimistic revalidation (`UPDATE ... WHERE id = X AND lease_token = Y AND worker_id = Z AND expires_at > NOW()`). Rejects commit if 0 rows updated.
*   **State Machines**: 
    *   **Workflow**: `Pending`, `Succeeded`, `Failed`.
    *   **Task**: `Pending`, `Eligible`, `Claimed`, `Succeeded`, `Failed`.
*   **Excluded Scope**: Multi-tenancy, AuthN/AuthZ, exact-once processing (tasks must be idempotent), dynamic auto-scaling, conditional branching (failure cascades deterministically).

## API Gateway (`--role=api`)
*   **Endpoints**:
    *   `POST /api/v1/workflows`: JSON DAG submission. Requires `Idempotency-Key` (UUID) header (returns 200 OK with existing representation on duplicate).
    *   `GET /api/v1/workflows/{id}`: Query workflow/task statuses.
    *   `GET /api/v1/health`: Readiness probe.
*   **Validation**: Synchronous cycle detection via DFS (recursion stack tracker).
*   **Limits**: Max Node Count = 10,000, Max DAG Depth = 50, Max payload field size = 256KB. [AMBIGUITY: Exact DB enforcement or API body limit for the 256KB constraint is not specified].

## Worker Daemon (`--role=worker`)
*   **Task Acquisition**: Reactive via PostgreSQL `LISTEN task_eligible`. Wakes on `NOTIFY`.
*   **Fallback Sweep**: Sweeps for eligible tasks every `LISTEN_FALLBACK_SWEEP_SECONDS` (default 30s) for disconnect safety.
*   **Connection Segregation**: Must maintain a dedicated DB micro-pool strictly for heartbeats and commits, fully isolated from task acquisition pool.
*   **Execution Context**: Payloads bound to a heartbeat-derived `context.Context`. Auto-cancels if heartbeat fails or lease is lost.
*   **HTTP Client Requirements**: Outgoing webhooks must use heartbeat-derived context, jittered exponential backoff for 5xx errors, and inject `Idempotency-Key` header (`task_id` + `attempt_count`).
*   **Graceful Shutdown**: Stops accepting claims, waits up to `SHUTDOWN_TIMEOUT_SECONDS` for in-flight tasks to drain, commits, then exits.
*   **Heartbeats**: Worker issues `UPDATE tasks SET expires_at ...` every `HEARTBEAT_INTERVAL_SECONDS`.

## Background Routines (Worker Daemon)
*   **Active Reaper**: Goroutine running every `REAPER_INTERVAL_SECONDS` (default 1s). Reverts `Claimed` tasks where `expires_at < NOW()` to `Eligible` (`lease_token=NULL`, `worker_id=NULL`), limits 1000 per sweep, issues `NOTIFY`.
*   **BackoffScheduler**: Goroutine running every 1s. Transitions `Eligible` tasks where `next_eligible_at <= NOW()`, issues `NOTIFY`.
*   **DAG Evaluation (Triggered on Success)**: Unlocks dependent tasks where all prereqs are `Succeeded`, advances them to `Eligible`, issues `NOTIFY`. Advances Workflow status.
*   **Failure Cascading**: Reaching `MAX_TASK_ATTEMPTS` transitions Task to `Failed`. Immediately cascades `Failed` state to all dependent tasks recursively and marks Workflow `Failed`.

## Retry & Backoff Logic
*   **Backoff Formula**: `next_eligible_at` = `NOW() + INTERVAL '? minutes'` where minutes = `2 ^ attempt_count`.
*   **Threshold**: If `attempt_count >= MAX_TASK_ATTEMPTS`, task is poisoned -> state `Failed`.

## Database Schema & Indexes (PostgreSQL)
*   `workflows`: `id` (UUID PK), `idempotency_key` (UUID UK), `status`, `created_at`, `updated_at`.
*   `tasks`: `id` (UUID PK), `workflow_id` (UUID FK to workflows), `name`, `payload` (JSONB), `result_payload` (JSONB), `state`, `worker_id`, `lease_token` (UUID), `expires_at`, `next_eligible_at`, `attempt_count`, `created_at`, `updated_at`.
*   `task_edges`: `prereq_id` (UUID FK to tasks), `dependent_id` (UUID FK to tasks), PK(`prereq_id`, `dependent_id`).
*   **Required Indexes**:
    *   `idx_tasks_eligible_claim`: `tasks(state, next_eligible_at, created_at)`
    *   `idx_tasks_claim_expiry`: `tasks(expires_at) WHERE state = 'Claimed'`
    *   `idx_task_edges_dependent`: `task_edges(dependent_id)`
    *   `idx_tasks_compaction_check`: `tasks(workflow_id) WHERE state != 'Succeeded'`

## Env Configuration Vars
*   `DATABASE_URL`, `DB_MAX_OPEN_CONNS`
*   `API_HOST`, `API_PORT`
*   `LISTEN_FALLBACK_SWEEP_SECONDS`, `LEASE_TTL_SECONDS`, `HEARTBEAT_INTERVAL_SECONDS`, `MAX_TASK_ATTEMPTS`, `SHUTDOWN_TIMEOUT_SECONDS`, `REAPER_INTERVAL_SECONDS`
*   `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_NAME`
*   `LOG_LEVEL`, `LOG_FORMAT`

## Important Commands & Workflows
*   **Unit Tests**: `go test -v -short -race ./...`
*   **Integration Tests**: `go test -v -tags=integration,concurrency -race ./...`
*   **Chaos Tests**: `go test -v -tags=chaos -race ./...` (requires Toxiproxy)
*   **Run Stack**: `docker compose up -d`
*   **Generate API Contract**: `go run github.com/swaggo/swag/cmd/swag@v1.16.6 init -d cmd/cronos,internal/api -g main.go -o api --outputTypes json,yaml` (`-d` lists the packages holding annotations, so a handler added outside `internal/api` must be added to `-d`).
*   **CI Pipeline Constraints**: Relies on `golangci-lint`, `govulncheck`, `gosec`.
