-- 001_schema.sql
-- Core schema for pgqueue: multi-tenant fair SMS queue on PostgreSQL.

CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- 1. Accounts & QoS scheduling policies
CREATE TABLE IF NOT EXISTS accounts (
    id                  BIGINT PRIMARY KEY,
    name                TEXT NOT NULL UNIQUE,
    tier                TEXT NOT NULL DEFAULT 'standard',
    guaranteed_channels INT NOT NULL DEFAULT 0,
    max_channels        INT NOT NULL DEFAULT 3,
    burst_allowed       BOOLEAN NOT NULL DEFAULT TRUE,
    weight              NUMERIC(6, 2) NOT NULL DEFAULT 1.00,
    vtime               DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    last_dispatched_at  TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01T00:00:00Z',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_accounts_tier CHECK (tier IN ('standard', 'vip')),
    CONSTRAINT chk_accounts_channels CHECK (
        guaranteed_channels >= 0
        AND max_channels >= 1
        AND max_channels >= guaranteed_channels
    ),
    CONSTRAINT chk_accounts_weight CHECK (weight > 0)
) WITH (fillfactor = 80);

-- 2. Global sending channels pool (N rows = N concurrent SMS sends across all workers)
CREATE TABLE IF NOT EXISTS sending_channels (
    channel_id           INT PRIMARY KEY,
    dedicated_account_id BIGINT REFERENCES accounts(id) ON DELETE SET NULL,
    message_id           BIGINT,
    account_id           BIGINT,
    lane                 SMALLINT,
    worker_id            TEXT,
    lease_until          TIMESTAMPTZ,
    last_vtime           DOUBLE PRECISION NOT NULL DEFAULT 0.0
) WITH (fillfactor = 80);

-- 3. SMS queue & status table
-- lane:   1 = transactional (OTP / alerts), 2 = bulk (mass campaigns)
-- status: 'scheduled' | 'queued' | 'processing' | 'sent' | 'failed' | 'dead' | 'canceled'
CREATE TABLE IF NOT EXISTS sms_messages (
    id              BIGSERIAL PRIMARY KEY,
    account_id      BIGINT NOT NULL REFERENCES accounts(id),
    campaign_id     BIGINT,
    lane            SMALLINT NOT NULL DEFAULT 2,
    status          TEXT NOT NULL DEFAULT 'queued',
    phone           TEXT NOT NULL,
    body            TEXT NOT NULL,
    attempts        INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL DEFAULT 3,
    available_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    channel_id      INT,
    locked_by       TEXT,
    lease_until     TIMESTAMPTZ,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at         TIMESTAMPTZ,
    CONSTRAINT chk_sms_lane CHECK (lane IN (1, 2)),
    CONSTRAINT chk_sms_status CHECK (
        status IN ('scheduled', 'queued', 'processing', 'sent', 'failed', 'dead', 'canceled')
    )
);

-- Primary hot partial index: serves BOTH Loose Index Scan for active (lane, account_id)
-- AND exact O(log M) dequeue of the next ready message for the chosen tenant.
CREATE INDEX IF NOT EXISTS idx_sms_queued_lane_acct_id
    ON sms_messages (lane, account_id, id)
    WHERE status = 'queued';

-- Partial index for delayed sends and retry backoff promotion
CREATE INDEX IF NOT EXISTS idx_sms_scheduled_due
    ON sms_messages (available_at, id)
    WHERE status = 'scheduled';

-- Partial index for fast campaign pause / cancel
CREATE INDEX IF NOT EXISTS idx_sms_campaign_pending
    ON sms_messages (campaign_id)
    WHERE status IN ('queued', 'scheduled') AND campaign_id IS NOT NULL;

-- Partial index for fast reaper checks on in-flight leases
CREATE INDEX IF NOT EXISTS idx_sms_processing_lease
    ON sms_messages (lease_until)
    WHERE status = 'processing';

-- Partial index for fast per-account completion counts during reporting
CREATE INDEX IF NOT EXISTS idx_sms_account_status
    ON sms_messages (account_id, status);

-- Aggressive autovacuum settings for high-churn queue tables
ALTER TABLE sms_messages SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 500,
    autovacuum_analyze_scale_factor = 0.02,
    autovacuum_vacuum_cost_limit = 2000
);

ALTER TABLE sending_channels SET (
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold = 50
);

ALTER TABLE accounts SET (
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold = 50
);
