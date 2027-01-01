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
