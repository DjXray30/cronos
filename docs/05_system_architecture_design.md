# System Architecture Design

## 1. Architectural Overview

The Cronos System Architecture relies on a decentralized, stateless processing model coordinated strictly through a transactional relational Datastore. This design intentionally omits message brokers or external distributed-lock managers in favor of PostgreSQL's robust concurrency controls and `LISTEN`/`NOTIFY` IPC for reactive task acquisition, satisfying the single-developer MVP constraint while delivering a highly available, at-least-once task execution engine. To minimize operational complexity, the API and Worker components are collapsed into a single modular Go binary that boots specific roles via CLI flags (`cronos --role=api`, `cronos --role=worker`). The binary traps `SIGTERM`/`SIGINT` for graceful shutdown, draining in-flight Tasks before exit. The entire architecture is deployable as a single local Docker Compose unit including a Jaeger container for distributed tracing (NFR-07).

## 2. Component Inventory & Responsibilities

To ensure independent testability, replaceability, and extensibility, the system is partitioned into discrete logical components. While packaged and deployed as a single unified Go binary to eliminate orchestration complexity, these components are fully decoupled internally. In particular, the Datastore interaction layer is isolated behind interfaces, allowing the lock/lease mechanism to be mocked during testing or swapped in the future.

*   **API Gateway (Logical Role: `api`):**
    *   **Responsibilities:** Exposes synchronous REST API endpoints via `net/http` to receive JSON Workflow definitions (FR-09), perform acyclic dependency validation (FR-01) and enforce strict byte-size limits (e.g., 256KB) for payload fields, and serve Workflow/Task state queries (FR-10). In the submission transaction, it advances Tasks without prerequisites from `Pending` to `Eligible` and issues one `NOTIFY task_eligible` per such Task (FR-02, FR-09).
    *   **Extensibility:** Evaluates and ingests HTTP requests; delegates persistence to a `DatastoreRepository` interface.
*   **Worker Daemon (Logical Role: `worker`):**
    *   **Responsibilities:** An independent, event-driven compute process that listens for `Eligible` Task notifications via PostgreSQL `LISTEN`/`NOTIFY` (FR-13). It acquires exclusive Leases (FR-03), periodically heartbeats the Datastore to extend Lease validity (FR-05), executes idempotent outgoing HTTP Webhooks bound to a heartbeat-derived `context.Context` with automatic cancellation (FR-07, NFR-10), securely commits the terminal state (`Succeeded` or `Failed`) and persists execution results (FR-22) using a lease revalidation token (FR-06). It traps `SIGTERM`/`SIGINT` for graceful shutdown (NFR-10). It also embeds an Active Reaper, BackoffScheduler, and DAG evaluation goroutines to revert expired `Claimed` Tasks to `Eligible` (FR-04), advance `Pending` tasks to `Eligible`, aggregate Workflow statuses (FR-24), and issue `NOTIFY` upon eligibility transitions. To ensure reliability under load, it segregates database connection pools, reserving a dedicated micro-pool strictly for heartbeats and commits, isolated from the task acquisition pool.
    *   **Extensibility:** Task execution logic is abstracted behind a `Worker` interface, separating the lease-lifecycle state machine from the actual business logic payload.
*   **Datastore (PostgreSQL):**
    *   **Responsibilities:** The singular source of truth for Workflow structures, Task states, and Leases. It enforces ACID transactions, provides relational integrity, and explicitly handles concurrent Lease acquisitions via `SELECT ... FOR UPDATE SKIP LOCKED`.
*   **Observability Stack (OpenTelemetry + Structured JSON Logging):**
    *   **Responsibilities:** OpenTelemetry SDK maps `workflow_id` to the OTel root Trace ID and wraps Task executions in Spans, exported via OTLP to a local Jaeger container (NFR-04). Structured JSON logs (`slog`) supplement tracing for operational debugging. Every Task execution generates traces with correlated IDs, queryable in the Jaeger UI.

## 3. Component & Deployment Diagram

The following Mermaid diagram illustrates the containerized deployment topology and logical component interactions:

```mermaid
flowchart TD
    subgraph Docker Compose Network
        subgraph Single Go Binary Deployments
            API["API Gateway\nREST / swaggo OpenAPI"]
            Worker1["Worker Daemon 1\nLISTEN/NOTIFY, Execute, Reclaim"]
            Worker2["Worker Daemon 2\nLISTEN/NOTIFY, Execute, Reclaim"]
        end
        DB[(PostgreSQL\nDatastore)]
        Jaeger["Jaeger\nDistributed Tracing"]
    end

    Client([API Client]) -->|Submit Workflow JSON| API
    Client -->|Query Status| API

    API -->|Insert Pending Tasks| DB
    Worker1 <-->|LISTEN/NOTIFY / SKIP LOCKED / Heartbeat / Commit| DB
    Worker2 <-->|LISTEN/NOTIFY / SKIP LOCKED / Heartbeat / Commit| DB
    API -.->|OTLP Traces| Jaeger
    Worker1 -.->|OTLP Traces| Jaeger
    Worker2 -.->|OTLP Traces| Jaeger

    classDef go fill:#00ADD8,stroke:#000,stroke-width:2px,color:#fff;
    classDef db fill:#336791,stroke:#000,stroke-width:2px,color:#fff;
    classDef trace fill:#F5A623,stroke:#000,stroke-width:2px,color:#000;
    
    class API,Worker1,Worker2 go;
    class DB db;
    class Jaeger trace;
```

## 4. Full Unit Lifecycle Sequence Diagram

This diagram traces a Task from submission through execution to a terminal state, including heartbeat renewals and lease revalidation upon commit.

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant API as API Gateway
    participant DB as PostgreSQL Datastore
    participant Worker as Worker Daemon

    Client->>API: POST /api/v1/workflows (JSON)
    API->>API: Validate Acyclic Dependencies (FR-01)
    API->>DB: INSERT Tasks as Pending (FR-09)
    API->>DB: UPDATE Tasks without prerequisites to Eligible; NOTIFY task_eligible (same transaction, FR-02)
    DB-->>API: Success
    API-->>Client: 201 Created (Workflow ID)

    loop Background Evaluation (FR-02, FR-11)
        Worker->>DB: Scan for Succeeded prerequisites
        DB-->>Worker: Return ready Tasks
        Worker->>DB: UPDATE Task to Eligible; NOTIFY task_eligible
    end

    loop Reactive Task Acquisition (FR-13)
        Worker->>DB: LISTEN task_eligible (block until NOTIFY)
        DB-->>Worker: NOTIFY received
        Worker->>DB: SELECT ... FOR UPDATE SKIP LOCKED
        DB-->>Worker: Return 1 Eligible Task, row locked
        Worker->>DB: UPDATE Task to Claimed, set lease_token, set expires_at, set worker_id (FR-03)
        Worker->>Worker: Begin Task Execution (FR-07) bound to heartbeat context.Context
        
        par Heartbeat Loop (FR-05)
            loop Every HEARTBEAT_INTERVAL_SECONDS
                Worker->>DB: UPDATE tasks SET expires_at=... WHERE id=task_id AND lease_token=my_token AND worker_id=my_worker_id
            end
        and Execution
            Worker->>Worker: Process Payload
        end
        
        alt Commit Success (FR-06)
            Worker->>DB: UPDATE tasks SET state='Succeeded' WHERE id=task_id AND lease_token=my_token AND worker_id=my_worker_id AND expires_at > NOW()
            DB-->>Worker: Row updated (Commit Success)
            Worker->>DB: Evaluate DAG -> Unlock dependents
        else Commit Failure due to Lease Expiry (NFR-02)
            Worker->>DB: UPDATE tasks SET state='Succeeded' WHERE id=task_id AND lease_token=my_token AND worker_id=my_worker_id AND expires_at > NOW()
            DB-->>Worker: 0 rows updated (Commit Rejected)
            Worker->>Worker: Rollback / Discard Result
            Note right of Worker: Active Reaper goroutine will independently <br/>revert expired Claimed task to Eligible (FR-04)
        end
    end
```

## 5. Atomicity and No-Double-Ownership Invariant

**Explicit Invariant (NFR-01):** *Two Workers can never simultaneously possess a valid Lease for the same Task, and no terminal state commit can succeed if the committing Worker's Lease has expired.*

This invariant is rigorously guaranteed by the Datastore acting as the serialization point:
1.  **Atomic Acquisition:** A Worker pulling an `Eligible` Task uses `SELECT ... FOR UPDATE SKIP LOCKED`. PostgreSQL places an exclusive row-level lock on the selected Task. Concurrent Workers inherently skip this locked row, preventing double-read before the acquiring Worker atomically transitions it to `Claimed` with a unique `lease_token`.
2.  **Optimistic Revalidation on Commit:** When a worker attempts to transition a Task to a terminal state (`Succeeded` or `Failed`), it does not rely solely on its local memory. The commit is executed as an atomic SQL update: `UPDATE tasks SET state = 'Succeeded' WHERE id = X AND lease_token = Y AND expires_at > NOW()`. If the lease expired and the Active Reaper reclaimed it (changing the `lease_token` or state), the `UPDATE` affects zero rows. The Worker detects this and cleanly discards its result (FR-06).

## 6. Throughput Scaling Characteristics

The system is designed to prevent coordination bottlenecks from growing worse than linearly as Workers are added (FR-15, NFR-03):
*   **O(1) Task Acquisition:** Workers do not coordinate with each other. By leveraging `SKIP LOCKED`, concurrent acquisition queries from $N$ Worker Daemons instantaneously bypass rows currently locked by other Workers. Workers sleep on `LISTEN` and wake reactively via `NOTIFY`, eliminating idle polling IO. Throughput scales linearly with PostgreSQL connection capacity and IO throughput.
*   **Embedded Active Reaper:** Reaping logic runs as a background goroutine in the Worker, avoiding a separate coordination bottleneck.
*   **Decoupled State Machine:** The Datastore simply acts as a ledger. Complex state machines are not evaluated within database triggers; Go processes execute the logic, limiting Datastore load to pure indexed read/write operations.

## 7. Architecture-Level Failure Handling

The architecture inherently tolerates distributed systems failures without manual intervention:
*   **Worker Crash (NFR-02):** If a Worker Daemon crashes mid-execution, its heartbeats cease. The `expires_at` timestamp in the Datastore elapses. The Active Reaper subsequently sweeps the table, identifies the expired Lease, and resets the Task to `Eligible`. Another Worker safely re-acquires it.
*   **Network Partition:** If a Worker is isolated from the Datastore, its heartbeats will fail, triggering automatic `cancel()` on the heartbeat-derived `context.Context` to terminate the in-flight payload. When the partition resolves, if the Worker attempts to commit its work, the optimistic `UPDATE` (requiring `expires_at > NOW()`) will reject the commit because the Datastore's clock indicates the Lease expired.
*   **Process Termination (SIGTERM/SIGINT):** On receipt of a termination signal, the Worker traps `SIGTERM`/`SIGINT`, cancels the root context, waits for in-flight Task executions to drain (up to a configurable shutdown timeout), and then exits cleanly. This prevents zombie executions and ensures lease invariants are maintained (NFR-10).
*   **Clock Skew:** Distributed clock synchronization is entirely avoided. The system relies *exclusively* on the Datastore's internal clock for evaluating `NOW()` and `expires_at`. Workers calculate heartbeat intervals relative to their own tick, and use a unique `lease_token` to ensure they are extending their own lock, entirely neutralizing clock skew risks between nodes.

## 8. Observability Approach

Satisfying NFR-04, observability is built into the architecture using OpenTelemetry distributed tracing supplemented by structured JSON logging:
*   **Distributed Tracing:** The Go API and Worker binaries integrate the OpenTelemetry SDK. The `workflow_id` is mapped to the OTel root Trace ID at Workflow submission. Each Task execution is wrapped in a child Span. All traces are exported via OTLP to a local Jaeger container running in Docker Compose.
*   **Structured Logging:** The Go API and Worker binaries emit JSON-formatted logs (`slog`), enriched with Trace ID and Span ID for correlation.
*   **Correlation:** A unique `workflow_id` serves as both the database-level correlation key and the OTel root Trace ID. It is generated upon Workflow submission and propagated through the Datastore to the Worker executing the Task, explicitly linking all lifecycle events for a specific workflow across distributed trace spans and log streams.
