-- Live serving table queried by serving-api (GET /api/users/{id}/spend)
CREATE TABLE IF NOT EXISTS user_spend_serving (
    user_id            VARCHAR(64)    PRIMARY KEY,
    total_spend        NUMERIC(19, 4) NOT NULL DEFAULT 0.0000,
    order_count        BIGINT         NOT NULL DEFAULT 0,
    updated_by_version VARCHAR(16)    NOT NULL,
    last_event_ts      TIMESTAMPTZ    NOT NULL,
    updated_at         TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

-- Supports fast incident-window repair scans (WHERE updated_by_version = 'V2')
CREATE INDEX IF NOT EXISTS idx_user_spend_serving_version_updated
    ON user_spend_serving (updated_by_version, updated_at);

-- Idempotency ledger for Pipeline V1 to maintain idempotency
CREATE TABLE IF NOT EXISTS v1_processed_events (
                                                   event_id     VARCHAR(64) PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );

-- Isolated shadow state table maintained continuously by Pipeline V2
CREATE TABLE IF NOT EXISTS v2_shadow_state (
                                               user_id            VARCHAR(64)    PRIMARY KEY,
    total_spend        NUMERIC(19, 4) NOT NULL DEFAULT 0.0000,
    order_count        BIGINT         NOT NULL DEFAULT 0,
    updated_by_version VARCHAR(16)    NOT NULL DEFAULT 'V2',
    last_event_ts      TIMESTAMPTZ    NOT NULL,
    updated_at         TIMESTAMPTZ    NOT NULL DEFAULT NOW()
    );

-- Isolated shadow state table maintained continuously by Pipeline V1 (for live rollback)
CREATE TABLE IF NOT EXISTS v1_shadow_state (
                                               user_id            VARCHAR(64)    PRIMARY KEY,
    total_spend        NUMERIC(19, 4) NOT NULL DEFAULT 0.0000,
    order_count        BIGINT         NOT NULL DEFAULT 0,
    updated_by_version VARCHAR(16)    NOT NULL DEFAULT 'V1',
    last_event_ts      TIMESTAMPTZ    NOT NULL,
    updated_at         TIMESTAMPTZ    NOT NULL DEFAULT NOW()
    );

-- Rolling parity validation audit trail and incident detection
CREATE TABLE IF NOT EXISTS parity_audit_log (
                                                audit_id          BIGSERIAL      PRIMARY KEY,
                                                checked_at        TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    status            VARCHAR(32)    NOT NULL,
    v2_readiness      VARCHAR(32)    NOT NULL,
    v1_total_lag      BIGINT         NOT NULL DEFAULT 0,
    v2_total_lag      BIGINT         NOT NULL DEFAULT 0,
    users_compared    INT            NOT NULL DEFAULT 0,
    mismatched_users  INT            NOT NULL DEFAULT 0,
    mismatch_rate     DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    max_drift         NUMERIC(19, 4) NOT NULL DEFAULT 0.0000,
    total_spend_drift NUMERIC(19, 4) NOT NULL DEFAULT 0.0000,
    details           TEXT
    );

CREATE INDEX IF NOT EXISTS idx_parity_audit_log_checked_at
    ON parity_audit_log (checked_at DESC);

-- Desired-state control-plane table tracking active and historical stream migrations
CREATE TABLE IF NOT EXISTS migration_jobs (
                                              job_id                   VARCHAR(64) PRIMARY KEY,
    current_stage            VARCHAR(32) NOT NULL,
    desired_stage            VARCHAR(32) NOT NULL,
    healthy_streak_seconds   BIGINT      NOT NULL DEFAULT 0,
    required_streak_seconds  BIGINT      NOT NULL DEFAULT 15,
    status                   VARCHAR(32) NOT NULL,
    stage_entered_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_healthy_check_at    TIMESTAMPTZ,
    last_transition_reason   TEXT,
    last_rollback_duration_ms BIGINT,
    last_repaired_rows       INT,
    version                  BIGINT      NOT NULL DEFAULT 0,
    created_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_migration_current_stage
    CHECK (current_stage IN ('SHADOW', 'REVERSE_SHADOW', 'CLEANUP')),
    CONSTRAINT chk_migration_desired_stage
    CHECK (desired_stage IN ('SHADOW', 'REVERSE_SHADOW', 'CLEANUP')),
    CONSTRAINT chk_migration_status
    CHECK (status IN ('RUNNING', 'COMPLETED', 'ROLLED_BACK', 'FAILED', 'PAUSED'))
    );

CREATE INDEX IF NOT EXISTS idx_migration_jobs_status
    ON migration_jobs (status);