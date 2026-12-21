# Cronos Project Context

## Architecture & Tooling
*   **System**: Decentralized work-coordination engine with at-least-once execution of Tasks.
*   **Stack**: Go, minimum Go 1.26; PostgreSQL, minimum PostgreSQL 18, as the Datastore (no external lock manager); Docker Compose for the local single-node deployment (`01_architecture_and_stack_decision_record.md`).
*   **Execution**: One `cronos` binary with two roles, `cronos --role=api` and `cronos --role=worker`. Both trap `SIGTERM`/`SIGINT` for graceful shutdown.
*   **Observability**: OpenTelemetry tracing exported over OTLP to Jaeger 2, and structured JSON logging (`slog`). A Workflow's root Trace ID is derived from its `workflow_id`; log entries carry `trace_id` and `span_id` (`05_system_architecture_design.md` §8).
*   **API Framework**: `net/http`. The contract is generated from code annotations with `swaggo` into `api/swagger.json` and `api/swagger.yaml`, which are committed and never hand-edited (see Generate API Contract below).
*   **Migrations**: Files in `migrations/` named `NNN_<name>_up.sql` and `NNN_<name>_down.sql`, applied in pairs; today `001_initial_schema_up.sql` and `001_initial_schema_down.sql` (`08_database_schema_definition.md`).

## Core Invariants & Constraints
*   **Concurrency**: PostgreSQL row-level locks through `SELECT ... FOR UPDATE SKIP LOCKED`.
*   **Leases**: No two Workers hold a valid Lease on one Task at the same time. Every commit revalidates the Lease (`UPDATE ... WHERE id = X AND lease_token = Y AND worker_id = Z AND expires_at > NOW()`) and is rejected if it changes 0 rows.
*   **State Machines**:
    *   **Workflow Status**: `Pending`, `Succeeded`, `Failed`.
    *   **Task State**: `Pending`, `Eligible`, `Claimed`, `Succeeded`, `Failed`.
*   **Excluded Scope**: Multi-tenancy, AuthN/AuthZ, exactly-once processing (Tasks must be idempotent), dynamic auto-scaling, conditional branching (failure cascades deterministically).

## API Gateway (`--role=api`)
*   **Endpoints**:
    *   `POST /api/v1/workflows`: JSON DAG submission. Requires an `Idempotency-Key` (UUID) header; a repeated key returns 200 OK with the stored Workflow's current state.
    *   `GET /api/v1/workflows/{id}`: the Workflow Status and the Task State of each Task.
    *   `GET /api/v1/health`: readiness probe.
*   **Validation**: Synchronous cycle detection by depth-first search with a recursion-stack marker.
*   **Limits**: Stated in `07_technical_design_document.md` §12: a Workflow MUST NOT exceed 10,000 Tasks or a prerequisite chain of 50 Tasks; a Task `payload` MUST NOT exceed 262,144 bytes (256 KiB), enforced by the API Gateway with HTTP 400; a request body MUST NOT exceed 268,435,456 bytes (256 MiB), enforced by the API Gateway with HTTP 413.

## Worker Daemon (`--role=worker`)
*   **Task Acquisition**: Reactive through PostgreSQL `LISTEN task_eligible`; wakes on `NOTIFY`.
*   **Fallback Sweep**: Starts a claim attempt every `LISTEN_FALLBACK_SWEEP_SECONDS` (default 30 s) in case notifications are missed.
*   **Connection Segregation**: A dedicated Heartbeat pool carries Lease renewals and commits, isolated from the Main pool that claims Tasks.
*   **Execution Context**: Each execution is bound to a heartbeat-derived `context.Context`, cancelled when a renewal fails or the Lease is lost.
*   **HTTP Client**: Outgoing webhooks run under the heartbeat-derived context, retry 5xx answers with jittered exponential backoff, and send an `Idempotency-Key` header of the form `<task id>_<attempt_count>`.
*   **Graceful Shutdown**: Stops claiming, waits up to `SHUTDOWN_TIMEOUT_SECONDS` for in-flight executions and their commits, then exits.
*   **Heartbeats**: The Worker runs `UPDATE tasks SET expires_at ...` every `HEARTBEAT_INTERVAL_SECONDS`.

## Background Routines (Worker Daemon)
*   **Active Reaper**: Runs every `REAPER_INTERVAL_SECONDS` (default 1 s). Returns `Claimed` Tasks whose `expires_at < NOW()` to `Eligible` (`lease_token` and `worker_id` set to NULL), at most 1,000 per step, and notifies each one.
*   **BackoffScheduler**: Runs every second. Sends a `task_eligible` notification for each `Eligible` Task whose `next_eligible_at <= NOW()`; it writes no row.
*   **DAG Evaluation (on a success commit)**: Advances `Pending` dependents whose prerequisites have all `Succeeded` to `Eligible` and notifies each one; sets the Workflow Status to `Succeeded` when its last Task succeeds.
*   **Failure Cascading**: A failed attempt at or above `MAX_TASK_ATTEMPTS` sets the Task `Failed`, cascades `Failed` to every `Pending` or `Eligible` transitive dependent, and sets the Workflow Status to `Failed`.

## Retry & Backoff Logic
*   **Backoff Formula**: `next_eligible_at` = the commit's `NOW()` + 2^`attempt_count` minutes.
*   **Threshold**: When `attempt_count >= MAX_TASK_ATTEMPTS`, the Task becomes `Failed`.

## Database Schema & Indexes (PostgreSQL)
*   `workflows`: `id` (UUID PK), `idempotency_key` (UUID UK), `status`, `created_at`, `updated_at`.
*   `tasks`: `id` (UUID PK), `workflow_id` (UUID FK to workflows), `name`, `payload` (JSONB), `result_payload` (JSONB), `state`, `worker_id`, `lease_token` (UUID), `expires_at`, `next_eligible_at`, `attempt_count`, `created_at`, `updated_at`.
*   `task_edges`: `prereq_id` (UUID FK to tasks), `dependent_id` (UUID FK to tasks), PK(`prereq_id`, `dependent_id`).
*   **Indexes**:
    *   `idx_tasks_eligible_claim`: `tasks(state, next_eligible_at, created_at)`
    *   `idx_tasks_claim_expiry`: `tasks(expires_at) WHERE state = 'Claimed'`
    *   `idx_task_edges_dependent`: `task_edges(dependent_id)`
    *   `idx_tasks_compaction_check`: `tasks(workflow_id) WHERE state != 'Succeeded'`

## Env Configuration Vars
Names, defaults and validation rules: `09_environment_configuration_template.md`.
*   `DATABASE_URL`, `DB_MAX_OPEN_CONNS`
*   `API_HOST`, `API_PORT`
*   `LISTEN_FALLBACK_SWEEP_SECONDS`, `LEASE_TTL_SECONDS`, `HEARTBEAT_INTERVAL_SECONDS`, `MAX_TASK_ATTEMPTS`, `SHUTDOWN_TIMEOUT_SECONDS`, `REAPER_INTERVAL_SECONDS`
*   `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_NAME`
*   `LOG_LEVEL`, `LOG_FORMAT`

## Important Commands & Workflows
*   **Unit Tests**: `go test -v -short -race ./...`
*   **Integration and Concurrency Tests**: `go test -v -tags=integration,concurrency -race ./...` (needs PostgreSQL at `DATABASE_URL`)
*   **Chaos Tests**: `go test -v -tags=chaos -race ./...`; no test file carries the `chaos` build tag, so this runs only the untagged tests.
*   **Run Stack**: `docker compose up -d`
*   **Generate API Contract**: `swag init -d cmd/cronos,internal/api -g main.go -o api --outputTypes json,yaml`, run with the `swag` version pinned in the API Contract Check job of `11_ci_cd_pipeline_configuration.yaml`. `-d` lists the packages holding annotations, so a handler added outside `internal/api` must be added to `-d`.
*   **CI Gates**: `golangci-lint`, unit, integration and concurrency, chaos and contract checks, `govulncheck` and `gosec` (`11_ci_cd_pipeline_configuration.yaml`).
