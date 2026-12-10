-- 003_seed.sql
-- Default 10 sending channels and 17 multi-tenant benchmark accounts.
-- Note: `pgqueue db init` automatically adjusts channel count and VIP quotas
-- to match PGQUEUE_CHANNELS / Settings (including `auto` = CPU core count).

SELECT sync_channels(10);

INSERT INTO accounts (id, name, tier, guaranteed_channels, max_channels, burst_allowed, weight)
VALUES
    -- Privileged VIP tenants
    (1,  'vip_gold_1',      'vip',      3, 6, TRUE, 3.00),
    (2,  'vip_silver_2',    'vip',      2, 5, TRUE, 2.00),
    -- Standard bulk campaign tenants
    (3,  'std_bulk_a',      'standard', 0, 3, TRUE, 1.00),
    (4,  'std_bulk_b',      'standard', 0, 3, TRUE, 1.00),
    (5,  'std_bulk_c',      'standard', 0, 3, TRUE, 1.00),
    (6,  'std_bulk_d',      'standard', 0, 3, TRUE, 1.00),
    (7,  'std_bulk_e',      'standard', 0, 3, TRUE, 1.00),
    -- Transactional OTP / 2FA service accounts
    (8,  'otp_service_1',   'standard', 0, 3, TRUE, 1.00),
    (9,  'otp_service_2',   'standard', 0, 3, TRUE, 1.00),
    (10, 'otp_service_3',   'standard', 0, 3, TRUE, 1.00),
    (11, 'otp_service_4',   'standard', 0, 3, TRUE, 1.00),
    (12, 'otp_service_5',   'standard', 0, 3, TRUE, 1.00),
    (13, 'otp_service_6',   'standard', 0, 3, TRUE, 1.00),
    (14, 'otp_service_7',   'standard', 0, 3, TRUE, 1.00),
    (15, 'otp_service_8',   'standard', 0, 3, TRUE, 1.00),
    (16, 'otp_service_9',   'standard', 0, 3, TRUE, 1.00),
    (17, 'otp_service_10',  'standard', 0, 3, TRUE, 1.00)
ON CONFLICT (id) DO UPDATE SET
    name                = EXCLUDED.name,
    tier                = EXCLUDED.tier,
    guaranteed_channels = EXCLUDED.guaranteed_channels,
    max_channels        = EXCLUDED.max_channels,
    burst_allowed       = EXCLUDED.burst_allowed,
    weight              = EXCLUDED.weight;
