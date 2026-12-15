# Environment Configuration Template

```env
# ==========================================
# Datastore Configuration
# ==========================================
# PostgreSQL connection string for the primary Datastore.
# Used by API Gateway and Worker Daemon.
# Database connection string used by all Go processes for Datastore operations.
# Traced: FR-09
DATABASE_URL=postgres://user:password@localhost:5432/cronos?sslmode=disable

# Strict connection pool limits to prevent exhaustion during high-frequency concurrent operations.
# Traced: NFR-03
DB_MAX_OPEN_CONNS=50

# ==========================================
# API Gateway Configuration
# ==========================================
# The network interface the API Gateway REST service binds to.
# Traced: FR-10
API_HOST=0.0.0.0

# The port number the API Gateway listens on for REST traffic.
# Traced: FR-10
API_PORT=8080

# ==========================================
# Worker Execution Tuning
# ==========================================
# Fallback sweep interval (in seconds) for the Worker to check for Eligible Tasks
# that may have been missed by LISTEN/NOTIFY (e.g., due to connection drops).
# This is a safety net; primary acquisition is via PostgreSQL LISTEN/NOTIFY.
# Traced: NFR-11
LISTEN_FALLBACK_SWEEP_SECONDS=30

# Default time-to-live (in seconds) for a Task lease before it expires.
# Dictates how long a Task can remain in 'Claimed' state without a heartbeat.
# Traced: FR-03, FR-04
LEASE_TTL_SECONDS=30

# Interval (in seconds) at which the Worker Daemon renews its lease via Datastore heartbeat.
# Must strictly be less than half of LEASE_TTL_SECONDS to account for network skew.
# Traced: FR-05
HEARTBEAT_INTERVAL_SECONDS=10

# Maximum number of attempt_count retries before a Task permanently transitions to 'Failed' (poisoned).
# Traced: FR-19
MAX_TASK_ATTEMPTS=3

# Maximum time (in seconds) to wait for in-flight Tasks to drain on SIGTERM/SIGINT.
# Traced: NFR-10
SHUTDOWN_TIMEOUT_SECONDS=15

# ==========================================
# Observability (OpenTelemetry + Jaeger)
# ==========================================
# Traced: NFR-04

# OTLP exporter endpoint for OpenTelemetry traces (Jaeger).
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317

# OTel service name for trace identification.
OTEL_SERVICE_NAME=cronos

# Traced: NFR-04
LOG_LEVEL=info
# Traced: NFR-04
LOG_FORMAT=json

# ==========================================
# Active Reaper Execution Tuning
# ==========================================
# Traced: FR-04
REAPER_INTERVAL_SECONDS=1
```

## Configuration Variable Reference

| Variable | Type | Default | Required | Description | Differs-by-environment |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `DATABASE_URL` | String | `postgres://user:password@localhost:5432/cronos?sslmode=disable` | Yes | PostgreSQL connection string used by all Go processes for Datastore operations. | **Dev:** Localhost DB with `sslmode=disable`.<br>**Test:** Ephemeral DB instance per test suite.<br>**Prod:** Managed PostgreSQL cluster URI, with strict TLS/SSL enforcement and connection pooling. |
| `API_HOST` | String | `0.0.0.0` | No | Network interface the API Gateway REST service binds to. | **Dev:** `127.0.0.1` or `0.0.0.0`.<br>**Test:** `127.0.0.1` (to prevent port exposure).<br>**Prod:** `0.0.0.0` (required for Docker/Kubernetes routing). |
| `API_PORT` | Integer | `8080` | No | Network port for the API Gateway. | **Dev/Test:** `8080`.<br>**Prod:** `8080` internally, mapped to `443` via reverse proxy/ingress. |
| `LISTEN_FALLBACK_SWEEP_SECONDS` | Integer | `30` | No | Interval (in seconds) for the Worker to perform a fallback sweep for `Eligible` tasks that may have been missed by `LISTEN`/`NOTIFY` (e.g., due to connection drops). Primary acquisition is reactive via PostgreSQL `LISTEN`/`NOTIFY`. | **Dev:** `30`.<br>**Test:** `2` (to rapidly validate fallback behavior).<br>**Prod:** `30`-`60` (safety net only; `LISTEN`/`NOTIFY` handles normal flow). |
| `LEASE_TTL_SECONDS` | Integer | `30` | No | Maximum duration (in seconds) a Task can remain `Claimed` without a heartbeat before the Worker's Active Reaper forcibly reverts it to `Eligible`. | **Dev:** `30`.<br>**Test:** `3` (to validate expiry/reclamation paths rapidly).<br>**Prod:** `30`-`60` (calibrated to the 99th percentile execution time of the heaviest payload). |
| `HEARTBEAT_INTERVAL_SECONDS` | Integer | `10` | No | Frequency (in seconds) the Worker Daemon issues an `UPDATE expires_at` statement for its `Claimed` Tasks. Also determines the heartbeat-derived `context.Context` cancellation latency. | **Dev:** `10`.<br>**Test:** `1`.<br>**Prod:** `10` (must mathematically remain well below `LEASE_TTL_SECONDS / 2`). |
| `MAX_TASK_ATTEMPTS` | Integer | `3` | No | Threshold limit for `attempt_count`. If exceeded, the Worker treats the Task as poisoned and transitions state to `Failed`. | **Dev:** `3`.<br>**Test:** `1` (fail fast) or `3` (to test retry logic explicitly).<br>**Prod:** `3`-`5` to account for transient third-party API instability. |
| `SHUTDOWN_TIMEOUT_SECONDS` | Integer | `15` | No | Maximum time (in seconds) the Worker waits for in-flight Task executions to drain after receiving `SIGTERM`/`SIGINT` before forcing exit. | **Dev:** `15`.<br>**Test:** `3`.<br>**Prod:** `30` (calibrated to longest expected payload execution time). |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | String | `http://localhost:4317` | No | OTLP gRPC endpoint for exporting OpenTelemetry traces to Jaeger. Set to an empty value to turn trace export off; spans are still created and incoming trace context is still continued. | **Dev:** `http://localhost:4317`.<br>**Test:** `http://localhost:4317` (Jaeger via Testcontainers or Docker Compose).<br>**Prod:** Managed Jaeger/OTLP collector endpoint. |
| `OTEL_SERVICE_NAME` | String | `cronos` | No | Service name tag for all OTel traces. | **Dev/Test/Prod:** `cronos`. |
| `LOG_LEVEL` | String | `info` | No | Dictates the verbosity of stdout application logs. | **Dev:** `debug` (for granular execution traces).<br>**Test:** `debug` or `error` (to reduce CI log spam).<br>**Prod:** `info` or `warn` (to minimize log ingestion costs). |
| `LOG_FORMAT` | String | `json` | No | Output format of standard logging strings. | **Dev:** `text` (for terminal readability).<br>**Test:** `text`.<br>**Prod:** `json` (for automated parsing by log aggregators). |
| `REAPER_INTERVAL_SECONDS` | Integer | `1` | No | Frequency at which the active reaper checks for lapsed tasks. | **Dev:** `1`.<br>**Test:** `1`.<br>**Prod:** `5`-`10`. |
| `DB_MAX_OPEN_CONNS` | Integer | `50` | No | Strict database/sql connection pool limit to prevent connection exhaustion. | **Dev:** `50`.<br>**Test:** `10`.<br>**Prod:** `100`-`500` depending on provisioned DB resources. |
