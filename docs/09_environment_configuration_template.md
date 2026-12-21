# Environment Configuration Template

Both roles of the `cronos` binary read their configuration from environment variables once, at startup (`internal/config/config.go`). The template is `.env.example` at the repository root, reproduced below; copy it to `.env` before running Docker Compose or the binary on the host. Docker Compose reads `.env` for `cronos-api` and `cronos-worker` and replaces three values with in-network ones: `DATABASE_URL` (`postgres://user:password@postgres:5432/cronos?sslmode=disable`), `OTEL_EXPORTER_OTLP_ENDPOINT` (`http://jaeger:4317`) and `API_HOST` (`0.0.0.0`).

```env
# These values are for running cronos directly on the host. Docker Compose overrides DATABASE_URL, OTEL_EXPORTER_OTLP_ENDPOINT and API_HOST with in-network values; everything else passes through.
# ==========================================
# Datastore (PostgreSQL)
# ==========================================
# Required by both roles; startup fails if empty. Host runs reach the Compose database on 127.0.0.1:5432 with its dev credentials.
DATABASE_URL=postgres://user:password@localhost:5432/cronos?sslmode=disable

# Main pool limit per process, not cluster-wide. Every process also has a fixed 5-connection pool for heartbeats and commits, so peak use is (value + 5) × process count; compare it with PostgreSQL's max_connections.
DB_MAX_OPEN_CONNS=50

# ==========================================
# API Gateway (role=api)
# ==========================================
# Bind address. 0.0.0.0 listens on all interfaces; 127.0.0.1 keeps a host run off the network. Compose always sets 0.0.0.0, which port publishing needs.
API_HOST=0.0.0.0

# Listen port. Compose also uses it for the published port (127.0.0.1 only) and the health check. Change it here, not with `export`: a shell variable would move only the published port.
API_PORT=8080

# ==========================================
# Worker Daemon (role=worker)
# ==========================================
# Workers claim on LISTEN/NOTIFY, and also try a claim this often regardless. That bounds how long a missed notification (e.g. after a dropped connection) can delay an Eligible Task.
LISTEN_FALLBACK_SWEEP_SECONDS=30

# How long a lease lasts without a heartbeat, by the Datastore's clock. When it lapses, the Active Reaper returns the Task to Eligible, so a crashed Worker's Task waits up to this plus REAPER_INTERVAL_SECONDS.
LEASE_TTL_SECONDS=30

# How often a Worker renews its lease while a Task runs. Must be less than LEASE_TTL_SECONDS / 2 (checked at startup), so even a slow renewal lands before the lease lapses.
HEARTBEAT_INTERVAL_SECONDS=10

# Total runs per Task, including the first; 1 disables retries. Earlier failures retry after a 2^attempt-minute backoff; a failure on the last attempt marks the Task Failed, along with its dependents and Workflow.
MAX_TASK_ATTEMPTS=3

# On SIGTERM/SIGINT a Worker stops claiming and gives its running Task this long before cancelling it.
# Keep it below stop_grace_period in docker-compose.yml (30s), or Docker kills the process first; raise both together.
SHUTDOWN_TIMEOUT_SECONDS=15

# ==========================================
# Observability: traces (OTLP to Jaeger) and logs
# ==========================================

# OTLP gRPC trace endpoint, as http(s)://host[:port] with no path. Empty turns export off; unset means http://localhost:4317.
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317

# service.name on every span from both roles; Jaeger lists the traces under it.
OTEL_SERVICE_NAME=cronos

LOG_LEVEL=info
LOG_FORMAT=json

# ==========================================
# Active Reaper (returns lapsed leases to Eligible)
# ==========================================
REAPER_INTERVAL_SECONDS=1
```

## Configuration Variable Reference

Loading rules, enforced by `config.Load` before either role starts:

- A variable that is unset or set to an empty string takes its default, except `OTEL_EXPORTER_OTLP_ENDPOINT`, where an empty string turns trace export off.
- `DATABASE_URL` has no default. Surrounding whitespace is trimmed; an empty value stops startup with `config: DATABASE_URL is required`.
- Integer variables are parsed as base-10 integers; a value that does not parse stops startup with `config: <NAME>: <parse error>`.
- Every check in the table below runs at startup, and the first one that fails stops the process with the error shown; the process exits with status 1.

| Variable | Type | Default | Required | Startup check (error on failure) | Description | Differs-by-environment |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `DATABASE_URL` | String | none | Yes | Non-empty after trimming (`config: DATABASE_URL is required`). | PostgreSQL connection string used by both roles for Datastore operations. `.env.example` sets `postgres://user:password@localhost:5432/cronos?sslmode=disable` for host runs against the Compose PostgreSQL. | **Dev:** the `.env.example` value (host run) or the Compose override (in Compose).<br>**Test:** the PostgreSQL that `DATABASE_URL` names; integration tests are skipped when it is unset, and some create and drop their own database, so the role needs `CREATEDB`.<br>**Prod:** a managed PostgreSQL cluster URI with strict TLS/SSL enforcement and connection pooling. |
| `DB_MAX_OPEN_CONNS` | Integer | `50` | No | Greater than 0 (`config: DB_MAX_OPEN_CONNS must be greater than 0`). | Open-connection limit of each process's main `database/sql` pool. Every process also opens a second pool of exactly 5 connections for heartbeats and commits, so peak connections are (`DB_MAX_OPEN_CONNS` + 5) × process count. | **Dev:** `50`.<br>**Test:** `10`.<br>**Prod:** `100`-`500` depending on provisioned PostgreSQL resources, keeping (value + 5) × process count below `max_connections`. |
| `API_HOST` | String | `0.0.0.0` | No | None. | Address the API Gateway binds to. | **Dev:** `0.0.0.0`, or `127.0.0.1` to keep a host run off the network; Compose always sets `0.0.0.0`.<br>**Test:** `127.0.0.1`.<br>**Prod:** `0.0.0.0` (required for Docker port publishing). |
| `API_PORT` | Integer | `8080` | No | 1 to 65535 (`config: API_PORT must be between 1 and 65535`). | Port the API Gateway listens on. Compose also uses it for the published port (`127.0.0.1` only) and the health check. | **Dev/Test:** `8080`.<br>**Prod:** `8080` internally, mapped to `443` via a reverse proxy. |
| `LISTEN_FALLBACK_SWEEP_SECONDS` | Integer | `30` | No | Greater than 0 (`config: LISTEN_FALLBACK_SWEEP_SECONDS must be greater than 0`). | Interval, in seconds, of the Worker's fallback claim attempt for `Eligible` Tasks whose `LISTEN`/`NOTIFY` notification was missed (for example after a dropped connection). Primary acquisition is reactive via PostgreSQL `LISTEN`/`NOTIFY`. | **Dev:** `30`.<br>**Test:** `2` (to validate fallback behavior quickly).<br>**Prod:** `30`-`60` (safety net only; `LISTEN`/`NOTIFY` handles normal flow). |
| `LEASE_TTL_SECONDS` | Integer | `30` | No | Greater than 0 (`config: LEASE_TTL_SECONDS must be greater than 0`). | Lease duration, in seconds, by the Datastore's clock. A Task stays `Claimed` until its Lease lapses without a heartbeat; the Active Reaper then returns it to `Eligible`, so a crashed Worker's Task waits up to `LEASE_TTL_SECONDS` + `REAPER_INTERVAL_SECONDS`. | **Dev:** `30`.<br>**Test:** `3` (to validate expiry and reclamation quickly).<br>**Prod:** `30`-`60` (calibrated to the 99th percentile execution time of the heaviest payload). |
| `HEARTBEAT_INTERVAL_SECONDS` | Integer | `10` | No | Greater than 0 (`config: HEARTBEAT_INTERVAL_SECONDS must be greater than 0`), and `HEARTBEAT_INTERVAL_SECONDS` MUST be less than `LEASE_TTL_SECONDS` / 2, compared without integer division (`config: HEARTBEAT_INTERVAL_SECONDS must be less than LEASE_TTL_SECONDS / 2`). | Interval, in seconds, at which a Worker renews the Lease of the Task it is running with an `UPDATE ... SET expires_at`. A failed renewal or a lost Lease cancels the heartbeat-derived `context.Context` the execution runs under. | **Dev:** `10`.<br>**Test:** `1` (with a 3-second Lease).<br>**Prod:** `10`. |
| `MAX_TASK_ATTEMPTS` | Integer | `3` | No | Greater than 0 (`config: MAX_TASK_ATTEMPTS must be greater than 0`). | Total runs per Task, including the first; `1` disables retries. Each claim increments `attempt_count`. A failed run with `attempt_count` below this value returns the Task to `Eligible` after a backoff of 2^`attempt_count` minutes; a failed run at or above this value marks the Task `Failed`, along with its dependents and its Workflow. | **Dev:** `3`.<br>**Test:** `1` (fail fast) or `3` (to exercise retries).<br>**Prod:** `3`-`5` to absorb transient third-party API failures. |
| `SHUTDOWN_TIMEOUT_SECONDS` | Integer | `15` | No | Greater than 0 (`config: SHUTDOWN_TIMEOUT_SECONDS must be greater than 0`). | Drain bound, in seconds, after `SIGTERM`/`SIGINT`. The Worker stops claiming and gives its running Task this long before cancelling it; the API Gateway gives in-flight requests this long to finish. Keep it below the Compose `stop_grace_period` of 30 seconds, or Docker kills the process first. | **Dev:** `15`.<br>**Test:** `3`.<br>**Prod:** `15`, or higher together with `stop_grace_period`. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | String | `http://localhost:4317` | No | Empty, or an `http` or `https` URL with a host, an optional port from 1 to 65535, and no path (other than `/`), query, fragment or user information (`config: OTEL_EXPORTER_OTLP_ENDPOINT must be an http or https URL with a host, an optional port and no path, query, fragment or user information`; the value is never echoed). | OTLP gRPC endpoint for exporting traces to Jaeger. An empty value turns export off; spans are still created and incoming trace context is still continued. | **Dev:** `http://localhost:4317` (host run) or `http://jaeger:4317` (Compose override).<br>**Test:** `http://localhost:4317`, or empty.<br>**Prod:** a managed Jaeger/OTLP collector endpoint. |
| `OTEL_SERVICE_NAME` | String | `cronos` | No | None. | `service.name` on every span from both roles; Jaeger lists the traces under it. | **Dev/Test/Prod:** `cronos`. |
| `LOG_LEVEL` | String | `info` | No | One of `debug`, `info`, `warn`, `error` (`config: LOG_LEVEL must be one of: debug, info, warn, error`). | Minimum level of the stdout application log. | **Dev:** `debug`.<br>**Test:** `debug` or `error`.<br>**Prod:** `info` or `warn`. |
| `LOG_FORMAT` | String | `json` | No | One of `text`, `json` (`config: LOG_FORMAT must be one of: text, json`). | Log record encoding. | **Dev:** `text` (terminal readability).<br>**Test:** `text`.<br>**Prod:** `json` (for log aggregators). |
| `REAPER_INTERVAL_SECONDS` | Integer | `1` | No | Greater than 0 (`config: REAPER_INTERVAL_SECONDS must be greater than 0`). | Interval, in seconds, at which each Worker's Active Reaper returns Tasks with lapsed Leases to `Eligible`. | **Dev/Test:** `1`.<br>**Prod:** `5`-`10`. |
