-- 002_functions.sql
-- PL/pgSQL primitives for two-level fair scheduling, lease management, retries, and recovery.

-- Synchronize sending_channels table to match configured parallel channel count
CREATE OR REPLACE FUNCTION sync_channels(p_count INT)
RETURNS VOID
LANGUAGE plpgsql
AS $$
BEGIN
    IF p_count < 1 THEN
        RAISE EXCEPTION 'p_count must be >= 1, got %', p_count;
    END IF;

    INSERT INTO sending_channels (channel_id)
    SELECT gs
    FROM generate_series(1, p_count) AS gs
    ON CONFLICT (channel_id) DO NOTHING;

    DELETE FROM sending_channels
    WHERE channel_id > p_count
      AND message_id IS NULL;
END;
$$;


-- Atomically claim 1 channel + 1 eligible SMS using Two-Level Fair Scheduling:
--   Tier 0: Reserved transactional fast-lane (OTP never blocked by bulk)
--   Tier 1: VIP guaranteed channels (with fair share on oversubscription)
--   Tier 2: General transactional traffic (within max_channels)
--   Tier 3: Weighted Fair Queuing bulk traffic (within max_channels)
--   Tier 4: Work-conserving burst (occupy idle channels when burst_allowed = TRUE)
CREATE OR REPLACE FUNCTION claim_next_sms(
    p_worker_id      TEXT,
    p_lease_interval INTERVAL DEFAULT INTERVAL '30 seconds',
    p_tx_reserved    INT DEFAULT 2
)
RETURNS TABLE (
    channel_id  INT,
    message_id  BIGINT,
    account_id  BIGINT,
    lane        SMALLINT,
    phone       TEXT,
    body        TEXT,
    attempts    INT,
    enqueued_at TIMESTAMPTZ,
    claimed_at  TIMESTAMPTZ
)
LANGUAGE plpgsql
AS $$
#variable_conflict use_column
DECLARE
    v_channel_id           INT;
    v_dedicated_account_id BIGINT;
    v_sys_vtime            DOUBLE PRECISION;
    v_global_tx_in_flight  INT;
    v_account_id           BIGINT;
    v_lane                 SMALLINT;
    v_eff_vtime            DOUBLE PRECISION;
    v_weight               DOUBLE PRECISION;
    v_now                  TIMESTAMPTZ := clock_timestamp();
    v_msg                  RECORD;
BEGIN
    -- Step 1. Lock one free channel (prefer a dedicated channel only when its owner has queued work)
    SELECT sc.channel_id, sc.dedicated_account_id
    INTO v_channel_id, v_dedicated_account_id
    FROM sending_channels sc
    WHERE sc.message_id IS NULL
      AND (
          sc.dedicated_account_id IS NULL
          OR EXISTS (
              SELECT 1
              FROM sms_messages m
              WHERE m.status = 'queued'
                AND m.account_id = sc.dedicated_account_id
          )
      )
    ORDER BY sc.dedicated_account_id NULLS LAST, sc.channel_id
    LIMIT 1
    FOR UPDATE SKIP LOCKED;

    IF v_channel_id IS NULL THEN
        RETURN;
    END IF;

    -- Step 2. Read global virtual clock and active transactional count (tiny N-row table)
    SELECT
        COALESCE(MAX(sc.last_vtime), 0.0),
        COUNT(*) FILTER (WHERE sc.message_id IS NOT NULL AND sc.lane = 1)
    INTO v_sys_vtime, v_global_tx_in_flight
    FROM sending_channels sc;

    -- Step 3. Loose Index Scan for active (lane, account_id) pairs + WFQ scoring + lock accounts
    WITH RECURSIVE active_lanes(lane, account_id) AS (
        (
            SELECT m.lane, m.account_id
            FROM sms_messages m
            WHERE m.status = 'queued'
              AND (v_dedicated_account_id IS NULL OR m.account_id = v_dedicated_account_id)
            ORDER BY m.lane, m.account_id
            LIMIT 1
        )
        UNION ALL
        SELECT np.lane, np.account_id
        FROM active_lanes cur
        CROSS JOIN LATERAL (
            SELECT m.lane, m.account_id
            FROM sms_messages m
            WHERE m.status = 'queued'
              AND (v_dedicated_account_id IS NULL OR m.account_id = v_dedicated_account_id)
              AND (m.lane, m.account_id) > (cur.lane, cur.account_id)
            ORDER BY m.lane, m.account_id
            LIMIT 1
        ) np
    ),
    in_flight_per_account AS (
        SELECT sc.account_id, COUNT(*)::INT AS cnt
        FROM sending_channels sc
        WHERE sc.message_id IS NOT NULL
        GROUP BY sc.account_id
    ),
    scored AS (
        SELECT
            a.id AS account_id,
            al.lane,
            a.weight::DOUBLE PRECISION AS weight,
            GREATEST(a.vtime, v_sys_vtime) AS eff_vtime,
            COALESCE(inf.cnt, 0) AS in_flight,
            CASE
                WHEN v_dedicated_account_id IS NOT NULL THEN 0
                WHEN al.lane = 1
                     AND v_global_tx_in_flight < p_tx_reserved
                     AND COALESCE(inf.cnt, 0) < a.max_channels THEN 0
                WHEN COALESCE(inf.cnt, 0) < a.guaranteed_channels THEN 1
                WHEN al.lane = 1 AND COALESCE(inf.cnt, 0) < a.max_channels THEN 2
                WHEN al.lane = 2 AND COALESCE(inf.cnt, 0) < a.max_channels THEN 3
                WHEN a.burst_allowed THEN 4
                ELSE 99
            END AS tier_rank
        FROM active_lanes al
        JOIN accounts a ON a.id = al.account_id
        LEFT JOIN in_flight_per_account inf ON inf.account_id = a.id
    )
    SELECT a.id, s.lane, s.eff_vtime, s.weight
    INTO v_account_id, v_lane, v_eff_vtime, v_weight
    FROM scored s
    JOIN accounts a ON a.id = s.account_id
    WHERE s.tier_rank < 99
    ORDER BY
        s.tier_rank ASC,
        CASE
            WHEN s.tier_rank = 1
                THEN s.in_flight::DOUBLE PRECISION / GREATEST(a.guaranteed_channels, 1)
            ELSE s.in_flight::DOUBLE PRECISION / s.weight
        END ASC,
        s.eff_vtime ASC,
        s.lane ASC
    LIMIT 1
    -- FOR NO KEY UPDATE avoids blocking concurrent INSERTs (which take FOR KEY SHARE via FK)
    FOR NO KEY UPDATE OF a SKIP LOCKED;

    IF v_account_id IS NULL THEN
        RETURN;
    END IF;

    -- Step 4. Claim the oldest ready SMS for the winning (account_id, lane)
    SELECT m.id, m.phone, m.body, m.attempts, m.created_at
    INTO v_msg
    FROM sms_messages m
    WHERE m.status = 'queued'
      AND m.lane = v_lane
      AND m.account_id = v_account_id
    ORDER BY m.lane ASC, m.account_id ASC, m.id ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED;

    IF v_msg.id IS NULL THEN
        RETURN;
    END IF;

    -- Step 5. Persist lease, advance WFQ virtual time, and bind channel
    UPDATE sms_messages m
    SET status      = 'processing',
        channel_id  = v_channel_id,
        locked_by   = p_worker_id,
        lease_until = v_now + p_lease_interval,
        attempts    = m.attempts + 1,
        updated_at  = v_now
    WHERE m.id = v_msg.id;

    UPDATE accounts a
    SET vtime              = v_eff_vtime + (1.0 / v_weight),
        last_dispatched_at = v_now
    WHERE a.id = v_account_id;

    UPDATE sending_channels sc
    SET message_id  = v_msg.id,
        account_id  = v_account_id,
        lane        = v_lane,
        worker_id   = p_worker_id,
        lease_until = v_now + p_lease_interval,
        last_vtime  = v_eff_vtime
    WHERE sc.channel_id = v_channel_id;

    RETURN QUERY SELECT
        v_channel_id,
        v_msg.id,
        v_account_id,
        v_lane,
        v_msg.phone,
        v_msg.body,
        v_msg.attempts + 1,
        v_msg.created_at,
        v_now;
END;
$$;


-- Mark SMS as successfully sent and free channel (guards against zombie workers)
CREATE OR REPLACE FUNCTION ack_sms(
    p_message_id BIGINT,
    p_channel_id INT,
    p_worker_id  TEXT
)
RETURNS BOOLEAN
LANGUAGE plpgsql
AS $$
#variable_conflict use_column
DECLARE
    v_now TIMESTAMPTZ := clock_timestamp();
BEGIN
    UPDATE sms_messages m
    SET status      = 'sent',
        sent_at     = v_now,
        channel_id  = NULL,
        locked_by   = NULL,
        lease_until = NULL,
        updated_at  = v_now
    WHERE m.id = p_message_id
      AND m.status = 'processing'
      AND m.locked_by = p_worker_id;

    IF NOT FOUND THEN
        RETURN FALSE;
    END IF;

    UPDATE sending_channels sc
    SET message_id  = NULL,
        account_id  = NULL,
        lane        = NULL,
        worker_id   = NULL,
        lease_until = NULL
    WHERE sc.channel_id = p_channel_id
      AND sc.message_id = p_message_id
      AND sc.worker_id = p_worker_id;

    RETURN TRUE;
END;
$$;


-- Handle failed SMS attempt (permanent -> 'failed', retries exhausted -> 'dead', else -> 'scheduled')
CREATE OR REPLACE FUNCTION nack_sms(
    p_message_id BIGINT,
    p_channel_id INT,
    p_worker_id  TEXT,
    p_error      TEXT,
    p_permanent  BOOLEAN DEFAULT FALSE,
    p_backoff    INTERVAL DEFAULT INTERVAL '5 seconds'
)
RETURNS TEXT
LANGUAGE plpgsql
AS $$
#variable_conflict use_column
DECLARE
    v_attempts     INT;
    v_max_attempts INT;
    v_next_status  TEXT;
    v_now          TIMESTAMPTZ := clock_timestamp();
BEGIN
    SELECT m.attempts, m.max_attempts
    INTO v_attempts, v_max_attempts
    FROM sms_messages m
    WHERE m.id = p_message_id
      AND m.status = 'processing'
      AND m.locked_by = p_worker_id
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN 'stale';
    END IF;

    IF p_permanent THEN
        v_next_status := 'failed';
    ELSIF v_attempts >= v_max_attempts THEN
        v_next_status := 'dead';
    ELSE
        v_next_status := 'scheduled';
    END IF;

    UPDATE sms_messages m
    SET status       = v_next_status,
        last_error   = p_error,
        available_at = CASE WHEN v_next_status = 'scheduled' THEN v_now + p_backoff ELSE m.available_at END,
        channel_id   = NULL,
        locked_by    = NULL,
        lease_until  = NULL,
        updated_at   = v_now
    WHERE m.id = p_message_id;

    UPDATE sending_channels sc
    SET message_id  = NULL,
        account_id  = NULL,
        lane        = NULL,
        worker_id   = NULL,
        lease_until = NULL
    WHERE sc.channel_id = p_channel_id
      AND sc.message_id = p_message_id
      AND sc.worker_id = p_worker_id;

    RETURN v_next_status;
END;
$$;


-- Reclaim stuck channels and reschedule/DLQ messages whose lease expired
CREATE OR REPLACE FUNCTION reclaim_expired_leases(
    p_backoff INTERVAL DEFAULT INTERVAL '5 seconds'
)
RETURNS INT
LANGUAGE plpgsql
AS $$
#variable_conflict use_column
DECLARE
    v_now       TIMESTAMPTZ := clock_timestamp();
    v_reclaimed INT := 0;
    v_slot      RECORD;
    v_orphans   INT := 0;
BEGIN
    FOR v_slot IN
        SELECT sc.channel_id, sc.message_id, sc.worker_id
        FROM sending_channels sc
        WHERE sc.message_id IS NOT NULL
          AND sc.lease_until < v_now
        FOR UPDATE SKIP LOCKED
    LOOP
        UPDATE sms_messages m
        SET status       = CASE WHEN m.attempts >= m.max_attempts THEN 'dead' ELSE 'scheduled' END,
            available_at = CASE WHEN m.attempts >= m.max_attempts THEN m.available_at ELSE v_now + p_backoff END,
            last_error   = 'lease expired (worker timeout or crash)',
            channel_id   = NULL,
            locked_by    = NULL,
            lease_until  = NULL,
            updated_at   = v_now
        WHERE m.id = v_slot.message_id
          AND m.status = 'processing';

        UPDATE sending_channels sc
        SET message_id  = NULL,
            account_id  = NULL,
            lane        = NULL,
            worker_id   = NULL,
            lease_until = NULL
        WHERE sc.channel_id = v_slot.channel_id;

        v_reclaimed := v_reclaimed + 1;
    END LOOP;

    -- Defensive sweep for any orphaned processing messages not bound to a channel
    WITH orphans AS (
        SELECT m.id
        FROM sms_messages m
        WHERE m.status = 'processing'
          AND m.lease_until < v_now
        FOR UPDATE SKIP LOCKED
    )
    UPDATE sms_messages m
    SET status       = CASE WHEN m.attempts >= m.max_attempts THEN 'dead' ELSE 'scheduled' END,
        available_at = CASE WHEN m.attempts >= m.max_attempts THEN m.available_at ELSE v_now + p_backoff END,
        last_error   = 'lease expired (orphan recovery)',
        channel_id   = NULL,
        locked_by    = NULL,
        lease_until  = NULL,
        updated_at   = v_now
    FROM orphans o
    WHERE m.id = o.id;

    GET DIAGNOSTICS v_orphans = ROW_COUNT;

    RETURN v_reclaimed + v_orphans;
END;
$$;


-- Promote due scheduled/retry SMS into the hot 'queued' state
CREATE OR REPLACE FUNCTION promote_scheduled_sms(
    p_batch_size INT DEFAULT 1000
)
RETURNS INT
LANGUAGE plpgsql
AS $$
#variable_conflict use_column
DECLARE
    v_now      TIMESTAMPTZ := clock_timestamp();
    v_promoted INT := 0;
BEGIN
    WITH due AS (
        SELECT m.id
        FROM sms_messages m
        WHERE m.status = 'scheduled'
          AND m.available_at <= v_now
        ORDER BY m.available_at ASC, m.id ASC
        LIMIT p_batch_size
        FOR UPDATE SKIP LOCKED
    )
    UPDATE sms_messages m
    SET status     = 'queued',
        updated_at = v_now
    FROM due
    WHERE m.id = due.id;

    GET DIAGNOSTICS v_promoted = ROW_COUNT;

    IF v_promoted > 0 THEN
        PERFORM pg_notify('sms_wakeup', 'promoted');
    END IF;

    RETURN v_promoted;
END;
$$;
