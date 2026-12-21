# Software Requirements Specification

## 1. Scope Statement

This document defines the Software Requirements Specification (SRS) for Cronos, a decentralized, dependency-aware work-coordination engine. The system guarantees at-least-once execution of interdependent tasks without centralized orchestration bottlenecks or double-execution faults. The scope encompasses a robust, production-grade MVP achievable by a single developer within a 60-day portfolio deadline. It strictly targets single-cluster deployments, omitting enterprise-scale features like dynamic auto-scaling, multi-tenancy, AuthN/AuthZ, and custom message brokers in favor of standard relational database concurrency control.

## 2. Canonical Glossary

- **Task:** The smallest, discrete, and idempotent block of executable logic submitted to the system.
- **Workflow:** A validated, acyclic directed graph of Tasks defining execution order and prerequisites.
- **Worker:** An independent, event-driven compute process, woken by PostgreSQL `LISTEN`/`NOTIFY` and by a periodic fallback sweep, that acquires Leases on Eligible Tasks and executes them, advances dependent Tasks to Eligible when all their prerequisites have succeeded, and returns Tasks whose Leases have expired to Eligible.
- **Lease:** A time-bound, mutually exclusive claim that one Worker holds on one Task, identified by a lease token and an expiry time, which prevents concurrent double-execution.
- **Datastore:** The shared, transactional persistence layer serving as the singular source of truth for Workflow structures, Task States, and Leases.
- **Task State:** The lifecycle phase of a Task (strictly limited to: Pending, Eligible, Claimed, Succeeded, Failed).
- **Workflow Status:** The lifecycle phase of a Workflow (strictly limited to: Pending, Succeeded, Failed).
- **API Gateway:** The stateless HTTP ingress (the `api` role of the `cronos` binary) that synchronously validates and accepts Workflow submissions and answers Workflow status and health queries.

## 3. Functional Requirements

### Dependency/Cycle Validation

- **FR-01:** The system shall synchronously reject JSON Workflow definitions containing circular dependencies, exceeding a Maximum DAG Depth of 50 levels, or exceeding a Maximum Node Count of 10,000 Tasks on submission.

### Eligibility Computation

- **FR-02:** The Worker shall evaluate Task dependencies and advance a Task with prerequisites from Pending to Eligible state only when all prerequisite Tasks reach the Succeeded state. The API Gateway shall advance Tasks without prerequisites from Pending to Eligible state in the submission transaction, issuing one `task_eligible` notification per such Task.

### Ownership/Lease Lifecycle

- **FR-03:** The Datastore shall grant a time-bound, mutually exclusive Lease to exactly one Worker attempting to claim an Eligible Task, rejecting all concurrent claims.
- **FR-04:** The Worker's Active Reaper shall identify Claimed Tasks whose Lease time has expired and transition them back to the Eligible state for reclamation.
- **FR-05:** Workers executing a Claimed Task shall periodically heartbeat the Datastore to extend their Lease expiration timestamp prior to expiry.
- **FR-25:** The Datastore shall persistently track the identity (`worker_id`) of the Worker holding an active Lease for observability and debugging.

### Commit/Idempotency Contract

- **FR-06:** The Datastore shall reject any Task state transition commit (e.g., to Succeeded or Failed) if the submitting Worker's Lease has expired.
- **FR-07:** The system shall safely rely on idempotent outgoing HTTP Webhooks to enforce at-least-once delivery during Worker crash recovery without double-execution faults.
- **FR-08:** (Deferred) Exactly-once processing guarantees are out of scope; the system relies strictly on Task idempotency.
- **FR-18:** The system shall enforce workflow submission idempotency via an `Idempotency-Key` header and database unique constraint to prevent duplicate submissions.

### State-Transition and Retry Tracking

- **FR-09:** The system shall persist Workflows and their constituent Tasks durably upon initial API submission: the Workflow in Pending state, Tasks with prerequisites in Pending state, and Tasks without prerequisites in Eligible state, advanced from Pending in the submission transaction with one `task_eligible` notification per such Task.
- **FR-10:** The system shall expose a synchronous REST API endpoint to query and return the current state of a Workflow and all its Tasks.
- **FR-19:** The system shall implement retry delays and exponential backoff limits for failed Tasks before re-eligibility.
- **FR-20:** Retired
- **FR-21:** Retired
- **FR-22:** The system shall support capturing and persisting execution result outputs upon Task success.
- **FR-23:** The system shall expose a `GET /api/v1/health` endpoint for API health observability and readiness probes.
- **FR-24:** The system shall aggregate Task outcomes and transition the parent Workflow status to `Succeeded` when all Tasks complete successfully, or `Failed` if any Task fails.

### Failure Propagation and Conditional Branching

- **FR-11:** The Worker shall deterministically cascade prerequisite failures by transitioning all dependent Tasks to the Failed state.
- **FR-12:** (Deferred) Dynamic conditional branching of Workflows based on specific error payloads is explicitly excluded from the MVP.

### Reactive Task Acquisition

- **FR-13:** Workers shall receive `Eligible` Task notifications via PostgreSQL `LISTEN`/`NOTIFY` and acquire Tasks using `SELECT ... FOR UPDATE SKIP LOCKED` without relying on active polling or a centralized dispatcher.
- **FR-14:** (Deferred) Pulling Eligible Tasks from a custom event-driven message broker is deferred in favor of PostgreSQL `LISTEN`/`NOTIFY`.

### Scaling

- **FR-15:** The system shall support multiple concurrent Worker Daemons executing safely via transactional concurrency control.
- **FR-16:** Retired
- **FR-17:** (Deferred) Dynamic auto-scaling of Worker Daemons based on queue depth is out of scope for the MVP.

### Submission Size Limits

- **FR-26:** The system shall synchronously reject any Workflow submission in which a Task's `payload`, serialized as JSON, exceeds 262,144 bytes (256 KiB).
- **FR-27:** The API Gateway shall not read more than 268,435,456 bytes (256 MiB) of any request body, and shall reject a request whose body exceeds that limit with HTTP 413.

## 4. Non-Functional Requirements

### Correctness/Consistency

- **NFR-01:** The system shall guarantee strict serializability for Lease acquisition, preventing double-execution faults during high-concurrency contention.

### Availability / Reliability

- **NFR-02:** The system shall ensure Tasks assigned to a crashed Worker are recovered and made available for re-execution within 30 seconds of Lease expiration.
- **NFR-09:** The Worker Daemon shall implement a resilient HTTP client with context-aware timeouts, jittered exponential backoff for 5xx errors, and deterministic Idempotency-Key header injection for all outgoing Task webhooks.
- **NFR-10:** The Worker Daemon shall trap `SIGTERM`/`SIGINT` signals for graceful shutdown, draining in-flight Task executions before exit. All Task payload executions shall be bound to a heartbeat-derived `context.Context` with automatic cancellation on heartbeat failure.
- **NFR-11:** The system shall implement resilience against transient PostgreSQL `LISTEN`/`NOTIFY` disconnects via a periodic fallback sweep for `Eligible` Tasks.

### Performance and Scalability

- **NFR-03:** The system shall coordinate and execute a Workflow of 1,000 Tasks across 5 concurrent local Worker processes in under 60 seconds, maintaining a p95 API latency of < 200ms for submission validation. (Target sized for a solo portfolio deployment).
- **NFR-12:** The system shall exhibit zero double-execution faults during a 2-hour stress test with 10 Workers competing for 100 highly-eligible Tasks.

### Observability

- **NFR-04:** 100% of executed Tasks shall generate OpenTelemetry distributed traces, with `workflow_id` mapped to the OTel root Trace ID. Individual Task executions shall be wrapped in Spans visible in the Jaeger UI. Structured JSON logging (`slog`) supplements tracing for operational debugging.
- **NFR-05:** (Deferred) A visual Web UI dashboard for Workflow monitoring is deferred; observability relies on OpenTelemetry tracing (Jaeger), structured JSON logging, and the API.

### Security

- **NFR-06:** (Deferred) Multi-tenancy, authentication, and authorization mechanisms are explicitly deferred; the system operates within a trusted network perimeter.
- **NFR-08:** The system shall enforce automated application security testing (AST) and dependency vulnerability scanning in the CI/CD pipeline.

### Maintainability

- **NFR-07:** The system shall be deployable as a single, self-contained local Docker Compose unit to minimize operational overhead and ensure reproducible deployments.

## 5. Architectural Constraints

Constraints are strictly drawn from `01_architecture_and_stack_decision_record.md`:

- **Concurrency Control:** PostgreSQL transactional row-locking (`SELECT ... FOR UPDATE SKIP LOCKED`).
- **Runtime & API:** Go (Golang) leveraging the standard `net/http` library.
- **Datastore:** PostgreSQL enforcing relational state and JSONB payloads.
- **API Contract:** RESTful HTTP with `swaggo`-generated OpenAPI specification (code-annotated).
- **Containerization:** Docker Compose for local, single-node cluster orchestration (includes Jaeger).
- **Observability Stack:** OpenTelemetry Distributed Tracing (Jaeger) + Structured JSON Logging (`slog`).
- **Chaos Testing:** Toxiproxy for deterministic network partition simulation.

## 6. Assumptions

- Refer to `00_scope_and_assumptions_ledger.md`, Section 4 (Ambiguity Resolutions) for explicit assumptions regarding the stateless nature of Workers, single-tenant operation, durability requirements, and synchronous submission interfaces.

## 7. Traceability Matrix

| Requirement ID | Requirement Type | Covered User Story ID(s) | Category |
| :--- | :--- | :--- | :--- |
| FR-01 | Functional | US-02 | Dependency/cycle validation |
| FR-02 | Functional | US-03 | Eligibility computation |
| FR-03 | Functional | US-06 | Ownership/lease lifecycle |
| FR-04 | Functional | US-08 | Ownership/lease lifecycle |
| FR-05 | Functional | US-09 | Ownership/lease lifecycle |
| FR-06 | Functional | US-07 | Commit/idempotency contract |
| FR-07 | Functional | US-10 | Commit/idempotency contract |
| FR-09 | Functional | US-01 | State-transition and retry tracking |
| FR-10 | Functional | US-11 | State-transition and retry tracking |
| FR-11 | Functional | US-04 | Failure propagation and conditional branching |
| FR-13 | Functional | US-05 | Reactive task acquisition |
| FR-15 | Functional | US-14 | Scaling |
| FR-18 | Functional | US-01 | Commit/idempotency contract |
| FR-19 | Functional | US-10 | State-transition and retry tracking |
| FR-22 | Functional | US-21 | State-transition and retry tracking |
| FR-23 | Functional | US-20 | Observability |
| FR-24 | Functional | US-19 | State-transition and retry tracking |
| FR-25 | Functional | US-06 | Ownership/lease lifecycle |
| FR-26 | Functional | US-02 | Submission limits |
| FR-27 | Functional | US-01 | Submission limits |
| NFR-01 | Non-Functional | US-06 | Correctness/consistency |
| NFR-02 | Non-Functional | US-08, US-10 | Availability |
| NFR-03 | Non-Functional | US-01, US-14 | Performance and scalability |
| NFR-04 | Non-Functional | US-11 | Observability |
| NFR-07 | Non-Functional | US-14 | Maintainability |
| NFR-08 | Non-Functional | US-14 | Security |
| NFR-09 | Non-Functional | US-10 | Availability |
| NFR-10 | Non-Functional | US-14 | Availability |
| NFR-11 | Non-Functional | US-10 | Availability |
| NFR-12 | Non-Functional | US-14 | Performance and scalability |

### Deferred/Out of Scope Requirements

| Requirement ID | Requirement Type | Covered User Story ID(s) | Category | Deferred Scope Item (`00` §5) |
| :--- | :--- | :--- | :--- | :--- |
| FR-08 | Functional | US-13 | Commit/idempotency contract | Exactly-Once Processing Guarantees |
| FR-12 | Functional | US-12 | Failure propagation and conditional branching | Conditional Task Branching |
| FR-14 | Functional | US-17 | Reactive task acquisition | Custom Event-Driven Message Brokers |
| FR-17 | Functional | US-18 | Scaling | Dynamic Worker Auto-Scaling |
| NFR-05 | Non-Functional | US-15 | Observability | Web UI / Dashboard |
| NFR-06 | Non-Functional | US-16 | Security | Multi-Tenancy & Auth |
| — | Scope item (no requirement) | — | Separate Audit Event Log (`task_events`) | Separate Audit Event Log (`task_events`) |
| — | Scope item (no requirement) | — | Nightly Compaction Cron / Cold-Storage Compaction | Nightly Compaction Cron / Cold-Storage Compaction |
| — | Scope item (no requirement) | — | Manual OpenAPI YAML Maintenance | Manual OpenAPI YAML Maintenance |
