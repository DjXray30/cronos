# Database Schema Definition & Entity Relationship Diagram

## 1. DDL Schema Definition

This schema is designed for PostgreSQL, implementing row-level locking concurrency and incremental DAG state transitions as outlined in the Technical Design Document.

**Migrations.** The schema is created by `migrations/001_initial_schema_up.sql` and removed by `migrations/001_initial_schema_down.sql`. Migration files are named `NNN_<name>_up.sql` and `NNN_<name>_down.sql`, where `NNN` is a three-digit sequence number; every `_up` file has a `_down` file that reverses it. `001_initial_schema_down.sql` drops `task_edges`, `tasks` and `workflows`, in that order, and leaves the `uuid-ossp` extension in place.

**How Docker Compose applies them.** The `postgres` service mounts `./migrations` read-only at `/cronos/migrations` and mounts `deploy/postgres/apply-migrations.sh` as a PostgreSQL init hook. The hook runs only when the data volume is empty: it applies every `*_up.sql` file in byte-wise file-name order with `psql -v ON_ERROR_STOP=1`, stops at the first error, never runs a `_down` file, and after all files succeed writes the marker file `/var/lib/postgresql/cronos-schema-applied`. The service's health check requires that marker, so `cronos-api` and `cronos-worker` start only after the schema exists. A restart after a failed initialization skips the hook; recovery is `docker compose down -v`, which deletes the data volume.

The statements below are the contents of `001_initial_schema_up.sql`, with comments added.

```sql
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ==========================================
-- 1. Workflows
-- ==========================================
CREATE TABLE workflows (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    idempotency_key UUID UNIQUE NOT NULL, -- (FR-18)
    status VARCHAR(50) NOT NULL DEFAULT 'Pending', -- Pending, Succeeded, Failed (FR-10, FR-24)
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ==========================================
-- 2. Tasks
-- ==========================================
CREATE TABLE tasks (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    workflow_id UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE, -- Serves as the distributed tracing correlation ID (NFR-04)
    name VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}', -- (FR-07)
    result_payload JSONB, -- (FR-22)

    -- State and Concurrency
    state VARCHAR(50) NOT NULL DEFAULT 'Pending', -- Pending, Eligible, Claimed, Succeeded, Failed (FR-02)
    worker_id VARCHAR(255), -- (FR-25)
    lease_token UUID, -- (FR-03)
    expires_at TIMESTAMPTZ, -- (FR-04, FR-05)
    next_eligible_at TIMESTAMPTZ, -- (FR-19)

    -- Execution and Retry Metadata
    attempt_count INT NOT NULL DEFAULT 0, -- (FR-19)

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ==========================================
-- 3. Task Edges (Dependency Graph)
-- ==========================================
CREATE TABLE task_edges ( -- (FR-01, FR-11)
    prereq_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    dependent_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (prereq_id, dependent_id)
);
```

**Limits on persisted data and where they are enforced.**

* `tasks.payload`: a Task `payload` MUST NOT exceed 262,144 bytes (256 KiB), inclusive, measured on its raw JSON. The API Gateway enforces it before any write (`maxPayloadBytes`, `internal/workflow/service.go`); the column itself has no size constraint. The full request-handling rules are in `07_technical_design_document.md` §12.
* `tasks.name`: `VARCHAR(255)`. It holds the Task's `id` from the submission request, which must be non-empty and unique within the submission. The API Gateway enforces the column's limits synchronously, in the submission request and before anything is written to the Datastore: an `id` with an unpaired UTF-16 surrogate escape is rejected while the body is decoded, and one that contains a NUL character (`\u0000`) or is longer than 255 characters is rejected by `checkIdentifier` (`internal/workflow/storable.go`, which also rejects invalid UTF-8), each with HTTP 400 and `error_code` `bad-request` (`07_technical_design_document.md` §12). `Insert` repeats the check, so no such value reaches PostgreSQL inside a transaction.
* `tasks.worker_id`: `VARCHAR(255)`, enforced by PostgreSQL; the Worker also refuses to claim with an empty identity or one longer than 255 characters (`maxWorkerIdentityLength`, `internal/worker/claimer.go`).
* `workflows.idempotency_key`: `UUID UNIQUE NOT NULL`, enforced by PostgreSQL; a second submission with the same key returns the existing Workflow (`07_technical_design_document.md` §12).
* `tasks.state` and `workflows.status`: `VARCHAR(50)` with no check constraint; the application writes only the five Task States and three Workflow Statuses listed in the comments above.

## 2. Index Justifications for TDD Query Patterns

The following indexes exist *specifically* to support the query patterns defined in the Technical Design Document, eliminating sequential scans on critical operational paths.

```sql
-- Index A: Atomic-Claim Optimizer (FR-03, FR-13)
CREATE INDEX idx_tasks_eligible_claim 
ON tasks (state, next_eligible_at, created_at);
```

**Justification:** Supports the Worker `SELECT ... FOR UPDATE SKIP LOCKED` query. The composite index on `(state, next_eligible_at, created_at)` lets the planner find the oldest Eligible row whose `next_eligible_at` has passed with an index scan, with no sequential scan before the row is locked.

```sql
-- Index B: Reaper Lease Expiry Optimizer (FR-04)
CREATE INDEX idx_tasks_claim_expiry 
ON tasks (expires_at) 
WHERE state = 'Claimed';
```

**Justification:** Supports the Worker's Active Reaper goroutine (`WHERE state = 'Claimed' AND expires_at < NOW()`). This partial index covers only Claimed Tasks, so the search for expired Leases reads only those rows.

```sql
-- Index C: Eligibility-Recomputation Edge Lookup (FR-02, FR-11)
CREATE INDEX idx_task_edges_dependent 
ON task_edges (dependent_id);
```

**Justification:** Supports the cascading dynamic eligibility evaluation utilizing `NOT EXISTS (SELECT 1 FROM task_edges e JOIN tasks pt ON e.prereq_id = pt.id WHERE e.dependent_id = t.id AND pt.state != 'Succeeded')`. Allows instant discovery of prerequisite states without full table scans.

```sql
-- Index D: Workflow Completion Evaluation (FR-24)
CREATE INDEX idx_tasks_compaction_check 
ON tasks (workflow_id) 
WHERE state != 'Succeeded';
```

**Justification:** Supports the Workflow completion check in `07_technical_design_document.md` §2, step 3: `UPDATE workflows SET status = 'Succeeded' ... WHERE ... AND NOT EXISTS (SELECT 1 FROM tasks WHERE workflow_id = ... AND state != 'Succeeded')`. The partial index holds only a Workflow's Tasks that are not Succeeded, so the check reads those rows instead of scanning the Workflow's Tasks.

## 3. Entity Relationship Diagram

```mermaid
erDiagram
    workflows {
        UUID id PK
        UUID idempotency_key UK
        VARCHAR(50) status
        TIMESTAMPTZ created_at
        TIMESTAMPTZ updated_at
    }

    tasks {
        UUID id PK
        UUID workflow_id FK
        VARCHAR(255) name
        JSONB payload
        JSONB result_payload
        VARCHAR(50) state
        VARCHAR(255) worker_id
        UUID lease_token
        TIMESTAMPTZ expires_at
        TIMESTAMPTZ next_eligible_at
        INT attempt_count
        TIMESTAMPTZ created_at
        TIMESTAMPTZ updated_at
    }

    task_edges {
        UUID prereq_id PK, FK
        UUID dependent_id PK, FK
    }

    workflows ||--|{ tasks : "contains"
    tasks ||--o{ task_edges : "acts as prerequisite"
    tasks ||--o{ task_edges : "acts as dependent"
```
