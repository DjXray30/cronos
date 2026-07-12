# Database Schema Definition & Entity Relationship Diagram

## 1. DDL Schema Definition

This schema is designed for PostgreSQL, implementing row-level locking concurrency and incremental DAG state transitions as outlined in the Technical Design Document.

```sql
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ==========================================
-- 1. Workflows
-- ==========================================
CREATE TABLE workflows (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    idempotency_key UUID UNIQUE NOT NULL, -- (FR-18)
    status VARCHAR(50) NOT NULL DEFAULT 'Pending', -- Pending, Succeeded, Failed (FR-10, FR-24)
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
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
    expires_at TIMESTAMP WITH TIME ZONE, -- (FR-04, FR-05)
    next_eligible_at TIMESTAMP WITH TIME ZONE, -- (FR-19)
    
    -- Execution and Retry Metadata
    attempt_count INT NOT NULL DEFAULT 0, -- (FR-19)
    
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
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

## 2. Index Justifications for TDD Query Patterns

The following indexes exist *specifically* to support the query patterns defined in the Technical Design Document, eliminating sequential scans on critical operational paths.

```sql
-- Index A: Atomic-Claim Optimizer (FR-03, FR-13)
CREATE INDEX idx_tasks_eligible_claim 
ON tasks (state, next_eligible_at, created_at);
```
**Justification:** Supports the Worker `SELECT ... FOR UPDATE SKIP LOCKED` query. The composite index on `(state, next_eligible_at, created_at)` ensures the planner can fetch the oldest valid Eligible row instantly using an index-only scan, preventing sequential scans before locking for maximum throughput.

```sql
-- Index B: Reaper Lease Expiry Optimizer (FR-04)
CREATE INDEX idx_tasks_claim_expiry 
ON tasks (expires_at) 
WHERE state = 'Claimed';
```
**Justification:** Supports the Worker's Active Reaper goroutine (`WHERE state = 'Claimed' AND expires_at < NOW()`). This bounded partial index ensures that searching for expired leases requires negligible IO, preventing the reaper from degrading general database performance.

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
**Justification:** Supports the Workflow Completion Evaluation query (Section 2 of TDD) `SELECT ... FROM workflows w WHERE NOT EXISTS (SELECT 1 FROM tasks t WHERE t.workflow_id = w.id AND t.state != 'Succeeded')`. It enables $O(1)$ checks to determine if a workflow is entirely finalized by eliminating sequential scans for incomplete tasks.

## 3. Entity Relationship Diagram

```mermaid
erDiagram
    workflows {
        UUID id PK
        UUID idempotency_key UK
        VARCHAR status
        TIMESTAMP created_at
        TIMESTAMP updated_at
    }

    tasks {
        UUID id PK
        UUID workflow_id FK
        VARCHAR name
        JSONB payload
        JSONB result_payload
        VARCHAR state
        VARCHAR worker_id
        UUID lease_token
        TIMESTAMP expires_at
        TIMESTAMP next_eligible_at
        INT attempt_count
        TIMESTAMP created_at
        TIMESTAMP updated_at
    }

    task_edges {
        UUID prereq_id PK, FK
        UUID dependent_id PK, FK
    }

    workflows ||--|{ tasks : "contains"
    tasks ||--|{ task_edges : "acts as prerequisite"
    tasks ||--|{ task_edges : "acts as dependent"
```
