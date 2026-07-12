# 1. Project Identity & Positioning

**Working Project Name:** Cronos
**Pitch:** A dependency-aware, distributed work-coordination engine that guarantees at-least-once execution of interdependent tasks without centralized orchestration bottlenecks or double-execution faults.
**Portfolio-Positioning Statement:** Cronos demonstrates advanced distributed systems engineering by solving the decentralized task coordination problem using lease-based concurrency control and optimistic locking. It highlights competencies in designing stateless, fault-tolerant worker execution, implementing idempotent state machines over transactional datastores, and concurrent task coordination through application-layer decentralization, explicitly championing leveraging robust RDBMS transactional guarantees to eliminate complex external lock managers (e.g., Redis/Zookeeper).

# 2. Canonical Terminology Glossary

*   **Task:** (Formerly "unit of work") The smallest, discrete, and idempotent block of executable logic submitted to the system.
*   **Workflow:** (Formerly "work composed of discrete units") A validated, acyclic directed graph of Tasks defining execution order and prerequisites.
*   **Worker:** (Formerly "executor") An independent, event-driven compute process that leases and executes eligible Tasks, woken reactively via PostgreSQL `LISTEN`/`NOTIFY`.
*   **Lease:** (Formerly "ownership lease") A time-bound, mutually exclusive lock acquired by a Worker on a specific Task to prevent concurrent double-execution.
*   **Datastore:** The shared, transactional persistence layer serving as the singular source of truth for Workflow structures, Task states, and Leases.
*   **Task State:** The lifecycle phase of a Task (strictly limited to: Pending, Eligible, Claimed, Succeeded, Failed).
*   **Workflow Status:** The lifecycle phase of a Workflow (strictly limited to: Pending, Succeeded, Failed).
*   **API Gateway:** The ingress point for Client interactions, responsible for routing requests to appropriate API endpoints.

# 3. Actor/Role Model

*   **Client:** Submits Workflows for execution and queries their progression status via the API.
*   **API Gateway:** Routes incoming Client requests, validates basic API payload structures, and forwards traffic to the core API services.
*   **Worker:** Listens for Eligible Task notifications via PostgreSQL `LISTEN`/`NOTIFY`, acquires Leases, executes work payloads bound to a heartbeat-derived `context.Context` with automatic cancellation, heartbeats Leases to prove liveness, traps `SIGTERM`/`SIGINT` for graceful shutdown, attempts atomic state transitions upon completion, and evaluates Task dependencies to transition downstream Tasks from Pending to Eligible upon prerequisite success.
*   **Datastore:** Persists state and provides transactional guarantees (e.g., optimistic concurrency control or row-level locks) to enforce mutually exclusive Leases and atomic state transitions.

# 4. Ambiguity Resolutions

*   **Worker Concurrency vs. Datastore Delegation:** "Many concurrent Worker Daemons without a centralized decision-maker" is deterministically resolved by making Workers entirely stateless and delegating all concurrency control, atomicity, and lease enforcement to the shared transactional Datastore.
*   **Conditional Branching on Prerequisite Outcome:** Excluded from the MVP. Prerequisite failure deterministically cascades to permanently fail all dependent Tasks; advanced conditional branching based on specific error payloads is explicitly deferred.
*   **Horizontal Scale Demonstration:** True multi-node scale will be architected-for (e.g., containerized Workers), but for the 60-day solo MVP, scaling is demonstrated via multiple concurrent processes running on a single local deployment cluster (e.g., Docker Compose).
*   **Submission/Observation Interfaces:** The MVP will provide a synchronous REST API for Workflow submission (JSON payload) and a polling endpoint for status observation; no streaming, webhooks, or asynchronous event buses will be implemented.
*   **Durability:** All Workflow structures and Task states must be durably persisted to the Datastore immediately upon submission or state transition; in-memory-only transient state is prohibited.
*   **Authentication & Authorization:** Excluded from the MVP. The system will operate within a trusted network perimeter with no distinct AuthN/AuthZ mechanisms.
*   **Multi-Tenancy:** Excluded from the MVP. The system assumes a single logical tenant; multi-tenant isolation schemas or resource quotas are deferred.

# 5. MVP and Deferred Scope

**MVP Feature List:**
*   **JSON Workflow Submission:** Enables programmatic definition of DAGs; feasible to parse and validate within a few days.
*   **Acyclic Dependency Validator:** Rejects circular dependencies on submission; structurally simple algorithm (DFS with recursion stack tracker) with high ROI for correctness.
*   **Stateless Worker Daemon:** Evaluates and advances Task eligibility, acquires work reactively via PostgreSQL `LISTEN`/`NOTIFY`, heartbeats leases, and binds payload execution to a heartbeat-derived `context.Context` with automatic cancellation on lease loss or `SIGTERM`/`SIGINT` signals; leverages standard database time-bound locks and SQL transactions, avoiding complex distributed consensus coding.
*   **Transactional Datastore Backend:** Handles ACID transactions and concurrency; robust, standard, and eliminates the need to write a custom persistence engine.
*   **REST API Observation Endpoints:** Basic CRUD interfaces for observing Task and Workflow status; API contract auto-generated from Go code annotations via `swaggo`.

**Explicitly Deferred Scope:**
*   **Conditional Task Branching:** Requires complex state-machine design; adds too much risk to the 60-day execution window.
*   **Web UI / Dashboard:** Tangential to backend distributed systems competencies; pure API is sufficient for portfolio signaling.
*   **Multi-Tenancy & Auth:** Unnecessary overhead for demonstrating core coordination mechanics.
*   **Exactly-Once Processing Guarantees:** Theoretically prohibitive in distributed systems; the system relies strictly on at-least-once delivery and mandates idempotent Tasks.
*   **Custom Event-Driven Message Brokers:** (e.g., Kafka); adds infrastructure complexity; PostgreSQL `LISTEN`/`NOTIFY` is sufficient for MVP scale.
*   **Dynamic Worker Auto-Scaling:** Complex infrastructure orchestration; manual or fixed-pool scaling is adequate for the MVP.
*   **Separate Audit Event Log (`task_events`):** Over-scoped for a 60-day portfolio project; state is tracked directly in the primary `tasks` and `workflows` tables.
*   **Nightly Compaction Cron / Cold-Storage Compaction:** Unnecessary for MVP data volumes; PostgreSQL `autovacuum` is sufficient.
*   **Manual OpenAPI YAML Maintenance:** Replaced by auto-generated API docs from Go code annotations (`swaggo`).

# 6. Global Constraints

*   **Tooling:** Use modern, stable, 2026-standard tooling exclusively.
*   **Complexity:** Simplicity over novelty; only introduce complexity if it provably improves engineering signal or fulfills a strict non-functional requirement.
*   **Output Formats:** Markdown for documentation, YAML for CI/CD configuration, JSON for API payloads. The OpenAPI specification is auto-generated from `swaggo` code annotations (no manual YAML maintenance).
*   **Formatting:** Zero conversational fluff; all artifacts must be strictly structural, objective, and directly implementable.
*   **Consistency:** The Canonical Terminology Glossary defined herein binds all subsequent artifacts; deviations are strictly prohibited.
