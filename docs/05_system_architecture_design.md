# System Architecture Design

## 1. Architectural Overview

The Cronos System Architecture relies on a decentralized, stateless processing model coordinated strictly through a transactional relational Datastore. This design intentionally omits message brokers or external distributed-lock managers in favor of PostgreSQL's robust concurrency controls and `LISTEN`/`NOTIFY` IPC for reactive task acquisition, avoiding additional infrastructure dependencies while delivering a highly available, at-least-once task execution engine. To minimize operational complexity, the API and Worker components are collapsed into a single modular Go binary that boots specific roles via CLI flags (`cronos --role=api`, `cronos --role=worker`). The binary traps `SIGTERM`/`SIGINT` for graceful shutdown, draining in-flight Tasks before exit. The entire architecture is deployable as a single local Docker Compose unit including a Jaeger container for distributed tracing (NFR-07).

## 2. Component Inventory & Responsibilities

To ensure independent testability, replaceability, and extensibility, the system is partitioned into discrete logical components. While packaged and deployed as a single unified Go binary to eliminate orchestration complexity, these components are decoupled internally: handlers depend on small interfaces (`WorkflowSubmitter`, `WorkflowReader` in `internal/api`), and each Datastore step of the Worker depends on a narrow interface that `*sql.DB` satisfies, so tests substitute fakes for PostgreSQL.

*   **API Gateway (Logical Role: `api`):**
    *   **Responsibilities:** Exposes synchronous REST API endpoints via `net/http` to receive JSON Workflow definitions (FR-09), perform acyclic dependency validation (FR-01), enforce the submission limits stated in `07_technical_design_document.md` §12 (FR-26, FR-27), and serve Workflow and Task State queries (FR-10) and a health endpoint (FR-23). In the submission transaction, it advances Tasks without prerequisites from `Pending` to `Eligible` and issues one `NOTIFY task_eligible` per such Task (FR-02, FR-09).
    *   **Extensibility:** HTTP handlers call the Workflow service through the `WorkflowSubmitter` and `WorkflowReader` interfaces; the service opens its own read-committed transaction on the Datastore.
*   **Worker Daemon (Logical Role: `worker`):**
    *   **Responsibilities:** An independent, event-driven compute process that listens for `Eligible` Task notifications via PostgreSQL `LISTEN`/`NOTIFY` (FR-13) on a dedicated connection, with a fallback claim attempt every `LISTEN_FALLBACK_SWEEP_SECONDS` (NFR-11). It acquires exclusive Leases (FR-03), periodically heartbeats the Datastore to extend Lease validity (FR-05), executes the Task's idempotent outgoing HTTP webhook bound to a heartbeat-derived `context.Context` with automatic cancellation (FR-07, NFR-09, NFR-10), and commits the outcome using lease revalidation (FR-06): `Succeeded` with the execution result (FR-22), `Eligible` with a retry backoff while attempts remain (FR-19), or `Failed` on the last attempt. The success commit, in its own transaction, advances `Pending` dependents whose prerequisites have all succeeded to `Eligible` with one `NOTIFY task_eligible` each (FR-02) and sets the Workflow `Succeeded` once all its Tasks have succeeded (FR-24); the terminal-failure commit cascades `Failed` to every `Pending` or `Eligible` downstream Task and sets the Workflow `Failed` (FR-11, FR-24). Two background goroutines run beside the claim loop: the Active Reaper, which every `REAPER_INTERVAL_SECONDS` returns `Claimed` Tasks with expired Leases to `Eligible` and notifies `task_eligible` for each (FR-04), and the BackoffScheduler, which once a second notifies `task_eligible` for each `Eligible` Task whose retry backoff has elapsed. It traps `SIGTERM`/`SIGINT` for graceful shutdown (NFR-10). To ensure reliability under load, each process keeps two connection pools: the main pool (`DB_MAX_OPEN_CONNS`) for claims and scans, and a fixed 5-connection pool reserved for heartbeats and commits, so claim traffic cannot starve them.
    *   **Extensibility:** Task execution is an outgoing HTTP webhook described by the Task's `payload` (`webhookSender` in `internal/worker`), kept separate from the claim, heartbeat and commit steps of the Lease lifecycle.
*   **Datastore (PostgreSQL):**
    *   **Responsibilities:** The singular source of truth for Workflow structures, Task States, and Leases. It enforces ACID transactions, provides relational integrity, and explicitly handles concurrent Lease acquisitions via `SELECT ... FOR UPDATE SKIP LOCKED`.
*   **Observability Stack (OpenTelemetry + Structured JSON Logging):**
    *   **Responsibilities:** OpenTelemetry SDK maps `workflow_id` to the OTel root Trace ID and wraps Task executions in Spans, exported via OTLP to a local Jaeger container (NFR-04). Structured JSON logs (`slog`) supplement tracing for operational debugging. Span names, attributes and log correlation fields are listed in §8.

## 3. Component & Deployment Diagram

The following Mermaid diagram shows the Docker Compose deployment (`docker-compose.yml`): its four services, the `pgdata` volume, every `depends_on` edge, and the network links between services. `cronos-api` and `cronos-worker` run the same `cronos:local` image, built from the `Dockerfile`, with `--role=api` and `--role=worker`; Compose starts three `cronos-worker` replicas. The deploy override `deploy/compose.deploy.yml` adds no services: it only makes `cronos-api` and `cronos-worker` run the published image named by `CRONOS_IMAGE`.

```mermaid
flowchart TD
    Client([API Client])

    subgraph Compose["Docker Compose project cronos"]
        API["cronos-api\ncronos --role=api\nREST API, swaggo OpenAPI"]
        Worker["cronos-worker x3\ncronos --role=worker\nLISTEN/NOTIFY, claim, execute, commit,\nActive Reaper, BackoffScheduler"]
        DB[("postgres\nPostgreSQL Datastore")]
        Jaeger["jaeger\nDistributed Tracing"]
        Vol[("pgdata volume")]
    end

    Client -->|"POST /api/v1/workflows, GET /api/v1/workflows/{id}, GET /api/v1/health on 127.0.0.1:API_PORT"| API

    API -->|"SQL: insert Workflow and Tasks, NOTIFY task_eligible, status queries"| DB
    Worker <-->|"LISTEN task_eligible, SKIP LOCKED claim, heartbeat, commit"| DB
    API -.->|"OTLP traces, port 4317"| Jaeger
    Worker -.->|"OTLP traces, port 4317"| Jaeger
    DB --- Vol

    API ==>|"depends_on: service_healthy"| DB
    API ==>|"depends_on: service_started"| Jaeger
    Worker ==>|"depends_on: service_healthy"| DB
    Worker ==>|"depends_on: service_started"| Jaeger

    classDef go fill:#00ADD8,stroke:#000,stroke-width:2px,color:#fff;
    classDef db fill:#336791,stroke:#000,stroke-width:2px,color:#fff;
    classDef trace fill:#F5A623,stroke:#000,stroke-width:2px,color:#000;

    class API,Worker go;
    class DB,Vol db;
    class Jaeger trace;
```

Host ports are bound to `127.0.0.1` only: `API_PORT` (default `8080`) on `cronos-api`, `5432` on `postgres`, and `4317` (OTLP) and `16686` (Jaeger UI) on `jaeger`. `postgres` is healthy only after its init hook has applied the migrations (`08_database_schema_definition.md` §1).

## 4. Full Task Lifecycle Sequence Diagram

The Task States are `Pending`, `Eligible`, `Claimed`, `Succeeded` and `Failed` (`internal/task/state.go`); the Workflow Statuses are `Pending`, `Succeeded` and `Failed` (`internal/workflow/store.go`). There is no other state. The two state diagrams show every transition the code performs; the sequence diagram traces one Task from submission through execution to a terminal state, in the order the code runs each step.

```mermaid
stateDiagram-v2
    [*] --> Pending: submission inserts the Task
    Pending --> Eligible: no prerequisites (submission transaction), or all prerequisites Succeeded (success commit of the last one)
    Pending --> Failed: a prerequisite failed terminally (cascade)
    Eligible --> Claimed: claim (FOR UPDATE SKIP LOCKED), attempt_count + 1
    Eligible --> Failed: a prerequisite failed terminally (cascade)
    Claimed --> Succeeded: success commit with a live Lease
    Claimed --> Eligible: failure commit while attempts remain (next_eligible_at = NOW() + 2^attempt_count minutes)
    Claimed --> Eligible: Active Reaper, Lease expired
    Claimed --> Failed: failure commit on the last attempt
    Succeeded --> [*]
    Failed --> [*]
```

```mermaid
stateDiagram-v2
    [*] --> Pending: submission
    Pending --> Succeeded: success commit leaves every Task of the Workflow Succeeded
    Pending --> Failed: a Task of the Workflow failed terminally
    Succeeded --> [*]
    Failed --> [*]
```

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant API as API Gateway
    participant DB as PostgreSQL Datastore
    participant Worker as Worker Daemon
    participant Hook as Webhook receiver

    Client->>API: POST /api/v1/workflows (Idempotency-Key header, JSON body)
    API->>DB: SELECT Workflow by idempotency_key
    alt Key already stored
        API-->>Client: 200 OK (existing Workflow)
    else New key
        API->>API: Validate graph and limits (FR-01, FR-26)
        API->>DB: BEGIN; INSERT Workflow (Pending), Tasks (Pending), task_edges (FR-09)
        API->>DB: UPDATE Tasks without prerequisites to Eligible; NOTIFY task_eligible per Task (FR-02)
        API->>DB: COMMIT
        API-->>Client: 201 Created (Workflow, Location header)
    end

    DB-->>Worker: NOTIFY task_eligible (or fallback sweep tick)
    Worker->>DB: Claim: oldest due Eligible Task FOR UPDATE SKIP LOCKED, set Claimed, worker_id, lease_token, expires_at, attempt_count + 1 (FR-03)

    par Heartbeat (FR-05), every HEARTBEAT_INTERVAL_SECONDS
        Worker->>DB: UPDATE tasks SET expires_at = NOW() + TTL WHERE id AND lease_token AND worker_id
    and Execution (FR-07), bound to the heartbeat-derived context
        Worker->>Hook: HTTP request from the payload, with Idempotency-Key
        Hook-->>Worker: Response
    end

    alt Webhook succeeded (FR-06, FR-22)
        Worker->>DB: BEGIN; UPDATE Task to Succeeded with result_payload WHERE lease_token, worker_id match AND expires_at > NOW()
        Worker->>DB: Lock Workflow row; UPDATE ready Pending dependents to Eligible; NOTIFY task_eligible per Task (FR-02)
        Worker->>DB: UPDATE Workflow to Succeeded if every Task Succeeded (FR-24); COMMIT
    else Webhook failed, attempts remain (FR-19)
        Worker->>DB: BEGIN; UPDATE Task to Eligible, next_eligible_at = NOW() + 2^attempt_count minutes, same Lease guard; NOTIFY task_eligible; COMMIT
    else Webhook failed, last attempt (FR-11)
        Worker->>DB: BEGIN; UPDATE Task to Failed, same Lease guard
        Worker->>DB: Lock Workflow row; UPDATE Pending/Eligible downstream Tasks to Failed; UPDATE Workflow to Failed (FR-24); COMMIT
    else Lease lost or execution cancelled
        Worker->>Worker: Skip the commit, or the guarded UPDATE matches 0 rows; discard the result
        Note right of Worker: The Active Reaper returns the expired Claimed Task to Eligible (FR-04)
    end
```

## 5. Atomicity and No-Double-Ownership Invariant

**Explicit Invariant (NFR-01):** *Two Workers can never simultaneously possess a valid Lease for the same Task, and no terminal state commit can succeed if the committing Worker's Lease has expired.*

This invariant is rigorously guaranteed by the Datastore acting as the serialization point:
1.  **Atomic Acquisition:** A Worker pulling an `Eligible` Task uses `SELECT ... FOR UPDATE SKIP LOCKED`. PostgreSQL places an exclusive row-level lock on the selected Task. Concurrent Workers inherently skip this locked row, preventing double-read before the acquiring Worker atomically transitions it to `Claimed` with a unique `lease_token`.
2.  **Optimistic Revalidation on Commit:** When a Worker attempts to commit a Task's outcome (`Succeeded`, `Failed`, or `Eligible` for a retry), it does not rely solely on its local memory. The commit is executed as an atomic SQL update: `UPDATE tasks SET state = 'Succeeded' ... WHERE id = X AND lease_token = Y AND worker_id = Z AND expires_at > NOW()`. If the Lease expired, or the Active Reaper reclaimed the Task (clearing `lease_token` and `worker_id` and setting it `Eligible`), the `UPDATE` affects zero rows. The Worker detects this and cleanly discards its result (FR-06).

## 6. Throughput Scaling Characteristics

The system is designed to prevent coordination bottlenecks from growing worse than linearly as Workers are added (FR-15, NFR-03):
*   **O(1) Task Acquisition:** Workers do not coordinate with each other. By leveraging `SKIP LOCKED`, concurrent acquisition queries from $N$ Worker Daemons bypass rows currently locked by other Workers instead of waiting on them. Workers wait on `LISTEN` and wake on `NOTIFY` instead of polling for work; the only periodic queries are the fallback claim attempt (`LISTEN_FALLBACK_SWEEP_SECONDS`), the BackoffScheduler scan (once a second) and the Active Reaper (`REAPER_INTERVAL_SECONDS`). Throughput scales linearly with PostgreSQL connection capacity and IO throughput.
*   **Embedded Active Reaper:** Reaping logic runs as a background goroutine in the Worker, avoiding a separate coordination bottleneck.
*   **Decoupled State Machine:** The Datastore simply acts as a ledger. Complex state machines are not evaluated within database triggers; Go processes execute the logic, limiting Datastore load to pure indexed read/write operations.

## 7. Architecture-Level Failure Handling

The architecture inherently tolerates distributed systems failures without manual intervention:
*   **Worker Crash (NFR-02):** If a Worker Daemon crashes mid-execution, its heartbeats cease. The `expires_at` timestamp in the Datastore elapses. The Active Reaper of any running Worker then finds the expired Lease, resets the Task to `Eligible` and notifies `task_eligible`. Another Worker safely re-acquires it.
*   **Network Partition:** If a Worker is isolated from the Datastore, its next heartbeat renewal fails, which cancels the heartbeat-derived `context.Context` and so the in-flight webhook. The Worker does not commit a cancelled execution. Any commit that does reach the Datastore after the Lease has expired matches zero rows, because the Datastore's clock decides `expires_at > NOW()`.
*   **Process Termination (SIGTERM/SIGINT):** On receipt of a termination signal, the Worker stops claiming new Tasks. The running Task's execution and heartbeats continue for up to `SHUTDOWN_TIMEOUT_SECONDS`; an execution still running then is cancelled and not committed, and its Lease expires for the Active Reaper. The process then exits. This prevents zombie executions and ensures Lease invariants are maintained (NFR-10).
*   **Clock Skew:** Distributed clock synchronization is entirely avoided. The system relies *exclusively* on the Datastore's internal clock for evaluating `NOW()` and `expires_at`. Workers calculate heartbeat intervals relative to their own tick, and match their unique `lease_token` and `worker_id` to ensure they are extending their own Lease, entirely neutralizing clock skew risks between nodes.

## 8. Observability Approach

Satisfying NFR-04, observability is built into the architecture using OpenTelemetry distributed tracing supplemented by structured JSON logging:
*   **Distributed Tracing:** Both roles integrate the OpenTelemetry SDK with instrumentation scope `cronos` and resource attributes `service.name` (from `OTEL_SERVICE_NAME`) and `cronos.role` (`api` or `worker`). The `workflow_id` UUID is mapped to the OTel root Trace ID at Workflow submission: all 16 bytes become the Trace ID, and bytes 8 to 15 the root Span ID (`internal/tracing/workflow_trace.go`). All traces are exported via OTLP gRPC to the endpoint in `OTEL_EXPORTER_OTLP_ENDPOINT` (the local Jaeger container in Docker Compose); an empty endpoint turns export off. On process shutdown each role flushes and then shuts down tracing within a fixed 500 ms bound (`shutdownBound`, `internal/tracing/provider.go`; not configurable); if either step fails it logs one WARN entry `tracing shutdown failed` with `reason` `timeout` (the bound expired) or `export_error`, never the endpoint or the error text, and the exit status is unchanged.
*   **Span names:** `workflow submission` (API; the span that created a Workflow is the root of its trace), `task claim` (one claim attempt), `lease renewal` (one renewal), `webhook execution` (client span covering all HTTP tries of one execution), `task commit` (one commit), `DAG evaluation` (child of its `task commit` span). Each API request has one server span named `<method> <route>` (for example `POST /api/v1/workflows`), or `HTTP request` when no route matched (404, 405); it continues the caller's W3C `traceparent`.
*   **Span attributes:** `cronos.workflow_id`, `cronos.task_id`, `cronos.attempt` (`attempt_count` at claim), `cronos.worker_id`, `cronos.outcome`, `cronos.trigger` (`wake` or `sweep`), `cronos.request_id`, `cronos.commit.path` (`success`, `retry` or `terminal`), `cronos.evaluation.kind` (`success` or `failure`), `cronos.evaluation.tasks_changed`, `cronos.workflow.succeeded`, `cronos.submission.result` (`created` or `replayed`), `cronos.workflow.task_count`, `cronos.webhook.tries`; request spans also carry `http.request.method`, `http.route` and `http.response.status_code`, and a 5xx response sets error status `HTTP <code>`. Paths, queries, headers, bodies and payloads are never recorded.
*   **Structured Logging:** Both roles emit `slog` logs in the format `LOG_FORMAT` selects (`json` by default). Every entry logged on a traced context carries top-level `trace_id` and `span_id` (W3C hex); these keys are reserved. Each API request logs `request started` and `request completed` (with `method`, `path`, `status`, `duration` and `request_id`). Worker lifecycle entries carry an `outcome` attribute, the same text as the matching span's `cronos.outcome`: a claim attempt is `claimed`, `none`, `failed` or `stopped`; an execution is `success`, `permanent_failure`, `transient_failure` or `cancelled`; a commit is `committed`, `rejected` (Lease lost, result discarded), `failed` or `skipped`. A `lease renewal` span's `cronos.outcome` is `renewed`, `lease_lost`, `failed` or `cancelled` (the heartbeat context ended first, so the result is ignored).
*   **Correlation:** A unique `workflow_id` serves as both the Datastore correlation key (`tasks.workflow_id`) and the OTel root Trace ID. It is generated upon Workflow submission and propagated through the Datastore to the Worker executing the Task; Worker log entries for a Task carry `task_id` and `workflow_id`. Every API request gets a fresh `X-Request-ID` response header, logged as `request_id` and recorded as `cronos.request_id`; an inbound `X-Request-ID` is ignored.
