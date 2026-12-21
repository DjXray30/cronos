# 1. Project Identity & Positioning

**Working Project Name:** Cronos

**Pitch:** A dependency-aware, distributed work-coordination engine that guarantees at-least-once execution of interdependent tasks without centralized orchestration bottlenecks or double-execution faults.

**Portfolio-Positioning Statement:** Cronos demonstrates advanced distributed systems engineering by solving the decentralized task coordination problem using lease-based concurrency control and optimistic locking. It highlights competencies in designing stateless, fault-tolerant worker execution, implementing idempotent state machines over transactional datastores, and concurrent task coordination through application-layer decentralization, explicitly championing leveraging robust RDBMS transactional guarantees to eliminate complex external lock managers (e.g., Redis/Zookeeper).

# 2. Canonical Terminology Glossary

- **Task:** The smallest, discrete, and idempotent block of executable logic submitted to the system.
- **Workflow:** A validated, acyclic directed graph of Tasks defining execution order and prerequisites.
- **Worker:** An independent, event-driven compute process, woken by PostgreSQL `LISTEN`/`NOTIFY` and by a periodic fallback sweep, that acquires Leases on Eligible Tasks and executes them, advances dependent Tasks to Eligible when all their prerequisites have succeeded, and returns Tasks whose Leases have expired to Eligible.
- **Lease:** A time-bound, mutually exclusive claim that one Worker holds on one Task, identified by a lease token and an expiry time, which prevents concurrent double-execution.
- **Datastore:** The shared, transactional persistence layer serving as the singular source of truth for Workflow structures, Task States, and Leases.
- **Task State:** The lifecycle phase of a Task (strictly limited to: Pending, Eligible, Claimed, Succeeded, Failed).
- **Workflow Status:** The lifecycle phase of a Workflow (strictly limited to: Pending, Succeeded, Failed).
- **API Gateway:** The stateless HTTP ingress (the `api` role of the `cronos` binary) that synchronously validates and accepts Workflow submissions and answers Workflow status and health queries.

# 3. Actor/Role Model

- **Client:** Submits Workflows for execution and queries their progression status via the API.
- **API Gateway:** Receives Client requests, validates each Workflow submission (structure, cycles, size limits) and stores the Workflow and its Tasks in one Datastore transaction, and answers Workflow status queries from the Datastore.
- **Worker:** Listens for Eligible Task notifications via PostgreSQL `LISTEN`/`NOTIFY`, acquires Leases, executes work payloads bound to a heartbeat-derived `context.Context` with automatic cancellation, heartbeats Leases to prove liveness, traps `SIGTERM`/`SIGINT` for graceful shutdown, attempts atomic state transitions upon completion, and evaluates Task dependencies to transition downstream Tasks from Pending to Eligible upon prerequisite success.
- **Datastore:** Persists state and provides the transactional guarantees that enforce mutually exclusive Leases and atomic state transitions: PostgreSQL row-level locks (`SELECT ... FOR UPDATE SKIP LOCKED`) on claim, a lease-token check on every heartbeat, and a lease-token and expiry check on every commit.

# 4. Ambiguity Resolutions

- **Worker Concurrency vs. Datastore Delegation:** "Many concurrent Worker Daemons without a centralized decision-maker" is deterministically resolved by making Workers entirely stateless and delegating all concurrency control, atomicity, and lease enforcement to the shared transactional Datastore.
- **Conditional Branching on Prerequisite Outcome:** Excluded from the MVP. Prerequisite failure deterministically cascades to permanently fail all dependent Tasks; advanced conditional branching based on specific error payloads is explicitly deferred.
- **Horizontal Scale Demonstration:** True multi-node scale will be architected-for (e.g., containerized Workers), but for the 60-day solo MVP, scaling is demonstrated via multiple concurrent processes running on a single local deployment cluster (e.g., Docker Compose).
- **Submission/Observation Interfaces:** The MVP will provide a synchronous REST API for Workflow submission (JSON payload) and a polling endpoint for status observation; no streaming, webhooks, or asynchronous event buses will be implemented.
- **Durability:** All Workflow structures and Task states must be durably persisted to the Datastore immediately upon submission or state transition; in-memory-only transient state is prohibited.
- **Authentication & Authorization:** Excluded from the MVP. The system will operate within a trusted network perimeter with no distinct AuthN/AuthZ mechanisms.
- **Multi-Tenancy:** Excluded from the MVP. The system assumes a single logical tenant; multi-tenant isolation schemas or resource quotas are deferred.

# 5. MVP and Deferred Scope

**MVP Feature List:**

- **JSON Workflow Submission:** Enables programmatic definition of DAGs; feasible to parse and validate within a few days.
- **Acyclic Dependency Validator:** Rejects circular dependencies on submission; structurally simple algorithm (DFS with recursion stack tracker) with high ROI for correctness.
- **Stateless Worker Daemon:** Evaluates and advances Task eligibility, acquires work reactively via PostgreSQL `LISTEN`/`NOTIFY`, heartbeats Leases, and binds payload execution to a heartbeat-derived `context.Context` with automatic cancellation on Lease loss or `SIGTERM`/`SIGINT` signals; leverages time-bound Leases and SQL transactions in the Datastore, avoiding complex distributed consensus coding.
- **Transactional Datastore Backend:** Handles ACID transactions and concurrency; robust, standard, and eliminates the need to write a custom persistence engine.
- **REST API Observation Endpoints:** Basic CRUD interfaces for observing Task States and Workflow Status; API contract auto-generated from Go code annotations via `swaggo`.

**Explicitly Deferred Scope:**

- **Conditional Task Branching:** Requires complex state-machine design; adds too much risk to the 60-day execution window.
- **Web UI / Dashboard:** Tangential to backend distributed systems competencies; pure API is sufficient for portfolio signaling.
- **Multi-Tenancy & Auth:** Unnecessary overhead for demonstrating core coordination mechanics.
- **Exactly-Once Processing Guarantees:** Theoretically prohibitive in distributed systems; the system relies strictly on at-least-once delivery and mandates idempotent Tasks.
- **Custom Event-Driven Message Brokers:** (e.g., Kafka); adds infrastructure complexity; PostgreSQL `LISTEN`/`NOTIFY` is sufficient for MVP scale.
- **Dynamic Worker Auto-Scaling:** Complex infrastructure orchestration; manual or fixed-pool scaling is adequate for the MVP.
- **Separate Audit Event Log (`task_events`):** Over-scoped for a 60-day portfolio project; state is tracked directly in the primary `tasks` and `workflows` tables.
- **Nightly Compaction Cron / Cold-Storage Compaction:** Unnecessary for MVP data volumes; PostgreSQL `autovacuum` is sufficient.
- **Manual OpenAPI YAML Maintenance:** Replaced by auto-generated API docs from Go code annotations (`swaggo`).

# 6. Global Constraints

- **Tooling:** Use modern, stable, 2026-standard tooling exclusively.
- **Complexity:** Simplicity over novelty; only introduce complexity if it provably improves engineering signal or fulfills a strict non-functional requirement.
- **Output Formats:** Markdown for documentation, YAML for CI/CD configuration, JSON for API payloads. The OpenAPI specification is auto-generated from `swaggo` code annotations (no manual YAML maintenance).
- **Formatting:** Zero conversational fluff; all artifacts must be strictly structural, objective, and directly implementable.
- **Consistency:** The Canonical Terminology Glossary defined herein binds all subsequent artifacts; deviations are strictly prohibited.
