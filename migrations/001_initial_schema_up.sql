CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE workflows (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    idempotency_key UUID UNIQUE NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'Pending',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE tasks (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    workflow_id UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
    name VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}',
    result_payload JSONB,
    state VARCHAR(50) NOT NULL DEFAULT 'Pending',
    worker_id VARCHAR(255),
    lease_token UUID,
    expires_at TIMESTAMPTZ,
    next_eligible_at TIMESTAMPTZ,
    attempt_count INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE task_edges (
    prereq_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    dependent_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (prereq_id, dependent_id)
);

CREATE INDEX idx_tasks_eligible_claim ON tasks (state, next_eligible_at, created_at);
CREATE INDEX idx_tasks_claim_expiry ON tasks (expires_at) WHERE state = 'Claimed';
CREATE INDEX idx_task_edges_dependent ON task_edges (dependent_id);
CREATE INDEX idx_tasks_compaction_check ON tasks (workflow_id) WHERE state != 'Succeeded';
