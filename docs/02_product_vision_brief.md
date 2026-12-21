# Product Vision Brief

## Problem Statement and Target Use Case

**Problem Statement:**
Organizations often need to execute interdependent background tasks (e.g., ETL pipelines, report generation, data synchronization) across multiple nodes for scalability and fault tolerance. Traditional orchestration engines introduce centralized bottlenecks, complex infrastructure footprints, and steep learning curves. Conversely, relying on lightweight queues often leads to double-execution faults or race conditions when dealing with strict acyclic dependencies. There is a need for a lightweight, decentralized coordination engine that guarantees at-least-once execution and mutual exclusion without requiring a centralized decision-maker or complex distributed consensus protocols.

**Target Use Case:**
A single developer or small engineering team needs to orchestrate a nightly data processing Workflow comprising hundreds of discrete, idempotent Tasks with complex acyclic dependencies. They require a system where multiple stateless Worker processes can concurrently pull Eligible Tasks, hold exclusive Leases on them, and execute them safely. If a Worker crashes mid-execution, the system must automatically recover the Task and re-assign it, ensuring all dependencies are respected before proceeding to downstream Tasks. The entire system must be deployable as a self-contained unit (e.g., via Docker Compose) without external cloud dependencies.

## Goals and Explicit Non-Goals

**Goals:**
* Deliver a decentralized work-coordination engine (Cronos) that guarantees at-least-once execution of interdependent Tasks.
* Enforce strict mutually exclusive Leases using PostgreSQL transactional row-locking (`SELECT ... FOR UPDATE SKIP LOCKED`).
* Run an Active Reaper (returning Tasks with expired Leases to Eligible) and a BackoffScheduler (announcing Tasks whose retry backoff has elapsed) as background goroutines within the Worker daemon, and evaluate the DAG inside each commit transaction to advance Tasks from Pending to Eligible; issue PostgreSQL `NOTIFY` to wake sleeping Workers when Tasks become Eligible.
* Expose a synchronous REST API (`swaggo`-generated OpenAPI) for programmatic Workflow submission and status observation.
* Ensure operational simplicity with a single local Docker Compose deployment (API Gateway, Workers, Datastore, Jaeger).
* Produce a production-grade, observable system using OpenTelemetry distributed tracing (Jaeger) supplemented by structured JSON logging, mapping `workflow_id` to the OTel root Trace ID.
* Trap `SIGTERM`/`SIGINT` for graceful shutdown and bind Task payload executions to a heartbeat-derived `context.Context` with automatic cancellation.

**Explicit Non-Goals:**
* Exactly-once processing guarantees (Tasks must be idempotent).
* Conditional Task branching or dynamic workflow modifications based on execution outcomes.
* Multi-tenancy, authentication (AuthN), or authorization (AuthZ) mechanisms.
* A web-based UI or visual dashboard for Workflow monitoring (API only).
* Dynamic, auto-scaling Worker pools based on queue depth.
* Integration with external message brokers (e.g., Kafka, RabbitMQ) or distributed lock services (e.g., Redis).

## Measurable Success Metrics

1. **Throughput:** System coordinates and executes a Workflow of 1,000 Tasks across 5 concurrent local Worker processes in under 60 seconds.
2. **Concurrency Safety:** Zero double-execution faults observed during a 2-hour stress test with 10 Workers competing for 100 Highly-Eligible Tasks.
3. **Fault Recovery:** 100% of Tasks assigned to a simulated crashed Worker (killed process) are recovered and successfully executed by a healthy Worker within 30 seconds of Lease expiration.
4. **API Latency:** 95th percentile (p95) response time for Workflow submission (JSON payload) and acyclic dependency validation remains under 200ms.
5. **Observability:** 100% of executed Tasks generate correctly correlated OpenTelemetry traces visible in the Jaeger UI, with `workflow_id` mapped to the OTel root Trace ID.

## 60-Day Milestone Roadmap

| Milestone | Day Range | Deliverable | Depends-On | Status |
| :--- | :--- | :--- | :--- | :--- |
| **M1: Datastore & Schema** | Days 1-10 | PostgreSQL instance via Docker Compose; SQL schema for Workflows, Tasks, and Leases; robust index definitions. | None | Delivered |
| **M2: API & Submission** | Days 11-20 | Go `net/http` REST API; `swaggo` code-annotated OpenAPI generation; JSON parsing; DFS with recursion stack tracker for acyclic dependency validation. | M1 | Delivered |
| **M3: DAG Evaluation & Reaper** | Days 21-30 | Embed the Active Reaper and the BackoffScheduler as background goroutines in the Worker daemon; DAG evaluation inside the success and terminal-failure commit transactions, advancing dependents to `Eligible` or cascading `Failed`. | M1, M2 | Delivered |
| **M4: Worker Daemon & Leases** | Days 31-45 | Go Worker process; PostgreSQL `LISTEN`/`NOTIFY` reactive task acquisition; atomic Lease acquisition (`SKIP LOCKED`); heartbeat/renewal logic; heartbeat-derived `context.Context` binding; `SIGTERM`/`SIGINT` graceful shutdown; execution stubs. | M1, M3 | Delivered |
| **M5: Observability Stack** | Days 46-52 | OpenTelemetry SDK integration; Jaeger container in Docker Compose; `workflow_id` → OTel Trace ID mapping; Task execution Spans; structured JSON logging (`slog`). | M2, M3, M4 | Delivered |
| **M6: Testing & Validation** | Days 53-60 | E2E test suite; simulated Worker crash recovery tests; Toxiproxy-based deterministic chaos tests (network partitions, lease expiry, fencing token validation); NFR-09 resilient HTTP client tests; graceful shutdown validation; local horizontal scaling demonstration; project documentation. | M1, M2, M3, M4, M5 | Partially delivered |

Day ranges are the original plan, not actual dates. M6 is Partially delivered: its Toxiproxy-based deterministic chaos tests do not exist. The CI Chaos Tests job starts Toxiproxy, but no test file carries the `chaos` build tag, so no test drives a network partition. Every other deliverable of M1 to M6 is in the repository.

## Top Technical and Schedule Risks

**Risk 1: Datastore Lock Contention (Technical)**
* *Description:* Heavy concurrent polling by multiple Workers could induce severe lock contention or deadlocks in PostgreSQL, degrading overall throughput.
* *Mitigation:* Replace active polling with PostgreSQL `LISTEN`/`NOTIFY` for reactive task acquisition. Workers wait on `LISTEN` and wake when notified; the only periodic queries are the fallback claim attempt, the BackoffScheduler scan and the Active Reaper. Strictly optimize indexes on `state` and `expires_at`, and ensure transactions are kept extremely brief (only for Lease acquisition and state transition, not execution).

**Risk 2: Goroutine Leaks in Go Daemons (Technical)**
* *Description:* Improper management of concurrent polling loops or Lease heartbeat routines could lead to goroutine leaks, causing memory exhaustion in the Worker.
* *Mitigation:* Strictly enforce `context.Context` propagation with rigorous cancellation paths for all long-running operations and explicitly track goroutine lifecycles using `sync.WaitGroup`.

**Risk 3: Scope Creep in Dependency Validation (Schedule)**
* *Description:* Attempting to build a highly optimized or overly complex graph evaluation engine could consume disproportionate time, jeopardizing the 60-day deadline.
* *Mitigation:* Constrain the Workflow submission to a maximum size (10,000 Tasks and a DAG depth of 50, as `07_technical_design_document.md` §12 states) and implement a simple, proven acyclic verification algorithm (like DFS with recursion stack tracker) running synchronously on submission.

## Portfolio-Value Summary

The Cronos project serves as a definitive showcase of advanced distributed systems engineering. By solving the complex problem of decentralized task coordination using only a standard transactional Datastore (PostgreSQL) with reactive `LISTEN`/`NOTIFY` task acquisition, the project highlights a deep understanding of optimistic concurrency control, atomicity, and Lease-based mutual exclusion. The architectural choice to rely on event-driven Workers demonstrates competency in designing highly available, horizontally scalable, and fault-tolerant state machines. The integration of OpenTelemetry distributed tracing (Jaeger) visually proves concurrent execution of branch tasks across multiple Workers. The CI pipeline provisions Toxiproxy for deterministic network-fault (chaos) tests, though no test in the repository drives it yet. Graceful shutdown via `SIGTERM`/`SIGINT` traps and heartbeat-derived `context.Context` cancellation demonstrate production-grade operational maturity. Implemented in Go, the system proves proficiency with modern concurrency primitives and cloud-native binary deployment patterns.
