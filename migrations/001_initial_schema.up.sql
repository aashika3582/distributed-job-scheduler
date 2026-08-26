-- Migration 001: Initial schema
-- Creates all tables for the distributed task scheduler.

BEGIN;

-- ============================================================================
-- ENUMS
-- ============================================================================

CREATE TYPE job_status AS ENUM (
    'pending',
    'queued',
    'scheduled',
    'assigned',
    'running',
    'completed',
    'failed',
    'cancelled',
    'dead_letter'
);

CREATE TYPE worker_status AS ENUM (
    'online',
    'draining',
    'offline'
);

CREATE TYPE execution_status AS ENUM (
    'running',
    'completed',
    'failed',
    'timeout'
);

CREATE TYPE scheduler_status AS ENUM (
    'active',
    'standby',
    'dead'
);

-- ============================================================================
-- TABLE: jobs
-- Source of truth for all job state. Redis mirrors queue ordering only.
-- ============================================================================

CREATE TABLE jobs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    payload         JSONB NOT NULL,
    queue           VARCHAR(128) NOT NULL DEFAULT 'default',
    priority        SMALLINT NOT NULL DEFAULT 5
                    CHECK (priority >= 1 AND priority <= 10),
    status          job_status NOT NULL DEFAULT 'pending',
    retry_count     INTEGER NOT NULL DEFAULT 0
                    CHECK (retry_count >= 0),
    max_retries     INTEGER NOT NULL DEFAULT 3
                    CHECK (max_retries >= 0),
    max_runtime_ms  BIGINT NOT NULL DEFAULT 300000
                    CHECK (max_runtime_ms > 0),
    scheduled_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_id        UUID,
    lease_expires_at TIMESTAMPTZ,
    assigned_worker UUID,
    result          JSONB,
    error_message   TEXT,
    tags            JSONB DEFAULT '[]'::JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_jobs_status ON jobs(status);
CREATE INDEX idx_jobs_queue ON jobs(queue);
CREATE INDEX idx_jobs_queue_status ON jobs(queue, status);
CREATE INDEX idx_jobs_scheduled_at ON jobs(scheduled_at);
CREATE INDEX idx_jobs_assigned_worker ON jobs(assigned_worker) WHERE assigned_worker IS NOT NULL;
CREATE INDEX idx_jobs_lease_expires ON jobs(lease_expires_at) WHERE lease_expires_at IS NOT NULL;
CREATE INDEX idx_jobs_pending_ready ON jobs(queue, priority ASC, scheduled_at ASC)
    WHERE status IN ('pending', 'queued');
CREATE INDEX idx_jobs_idempotency_key ON jobs(idempotency_key);
CREATE INDEX idx_jobs_created_at ON jobs(created_at);

-- ============================================================================
-- TABLE: workers
-- Source of truth for worker registration. Redis caches live state.
-- ============================================================================

CREATE TABLE workers (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    host            VARCHAR(255) NOT NULL,
    port            INTEGER NOT NULL CHECK (port > 0 AND port < 65536),
    status          worker_status NOT NULL DEFAULT 'online',
    capacity        INTEGER NOT NULL DEFAULT 10
                    CHECK (capacity > 0),
    current_load    INTEGER NOT NULL DEFAULT 0
                    CHECK (current_load >= 0),
    supported_queues JSONB NOT NULL DEFAULT '["*"]'::JSONB,
    last_heartbeat  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    registered_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    metadata        JSONB DEFAULT '{}'::JSONB,
    UNIQUE(host, port)
);

CREATE INDEX idx_workers_status ON workers(status);
CREATE INDEX idx_workers_last_heartbeat ON workers(last_heartbeat);

-- ============================================================================
-- TABLE: job_executions
-- Audit trail for every execution attempt. Append-only.
-- ============================================================================

CREATE TABLE job_executions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    worker_id       UUID NOT NULL REFERENCES workers(id),
    attempt         INTEGER NOT NULL CHECK (attempt >= 1),
    status          execution_status NOT NULL DEFAULT 'running',
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ,
    duration_ms     BIGINT CHECK (duration_ms >= 0),
    error_message   TEXT,
    error_stack     TEXT,
    metadata        JSONB DEFAULT '{}'::JSONB,

    UNIQUE(job_id, attempt)
);

CREATE INDEX idx_job_executions_job_id ON job_executions(job_id);
CREATE INDEX idx_job_executions_worker_id ON job_executions(worker_id);
CREATE INDEX idx_job_executions_status ON job_executions(status);
CREATE INDEX idx_job_executions_started_at ON job_executions(started_at);

-- ============================================================================
-- TABLE: dead_letter_jobs
-- Stores jobs that exceeded max retries. Source of truth for DLQ.
-- ============================================================================

CREATE TABLE dead_letter_jobs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID NOT NULL UNIQUE,
    idempotency_key VARCHAR(255) NOT NULL,
    queue           VARCHAR(128) NOT NULL,
    priority        SMALLINT NOT NULL,
    payload         JSONB NOT NULL,
    final_error     TEXT,
    retry_count     INTEGER NOT NULL,
    failure_reason  TEXT,
    original_created_at TIMESTAMPTZ NOT NULL,
    dlq_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    requeued        BOOLEAN NOT NULL DEFAULT FALSE,
    requeued_at     TIMESTAMPTZ
);

CREATE INDEX idx_dlq_job_id ON dead_letter_jobs(job_id);
CREATE INDEX idx_dlq_dlq_at ON dead_letter_jobs(dlq_at);
CREATE INDEX idx_dlq_requeued ON dead_letter_jobs(requeued) WHERE requeued = FALSE;

-- ============================================================================
-- TABLE: scheduler_leases
-- Used for leader election among scheduler instances.
-- ============================================================================

CREATE TABLE scheduler_leases (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    scheduler_id    VARCHAR(255) NOT NULL,
    is_leader       BOOLEAN NOT NULL DEFAULT FALSE,
    lease_acquired  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_expires   TIMESTAMPTZ NOT NULL,
    renewed_count   BIGINT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE(scheduler_id)
);

CREATE INDEX idx_scheduler_leases_leader ON scheduler_leases(is_leader) WHERE is_leader = TRUE;
CREATE INDEX idx_scheduler_leases_expires ON scheduler_leases(lease_expires);

-- ============================================================================
-- TABLE: audit_log
-- Immutable audit trail for critical state transitions.
-- ============================================================================

CREATE TABLE audit_log (
    id          BIGSERIAL PRIMARY KEY,
    job_id      UUID,
    event       VARCHAR(64) NOT NULL,
    old_status  job_status,
    new_status  job_status,
    details     JSONB DEFAULT '{}'::JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_audit_log_job_id ON audit_log(job_id);
CREATE INDEX idx_audit_log_event ON audit_log(event);
CREATE INDEX idx_audit_log_created_at ON audit_log(created_at);

-- ============================================================================
-- FUNCTION: update updated_at timestamp on jobs
-- ============================================================================

CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trigger_jobs_updated_at
    BEFORE UPDATE ON jobs
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

COMMIT;
