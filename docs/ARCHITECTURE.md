# Архитектура очереди отправки SMS на PostgreSQL

Документ описывает проектирование мультитенантной очереди отправки SMS с ограниченным числом параллельных каналов (например, 10 каналов), справедливым распределением пропускной способности между клиентами (Fair Queuing), приоритетом транзакционных сообщений и резервированием каналов для VIP-клиентов.

---

## 1. Ключевые проблемы наивного подхода в PostgreSQL

Использование `SELECT ... FOR UPDATE SKIP LOCKED` — отличная база для очереди, но «в лоб» оно ломается на двух местах:

1. **Проблема «шумного соседа» (Head-of-Line Blocking).**  
   Простой запрос `SELECT ... ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED` работает как единый FIFO. Если клиент A зальёт 10 000 SMS, клиент B с одним кодом подтверждения (OTP) будет ждать, пока не уйдут все 10 000 сообщений.
2. **Удержание транзакции БД во время сетевого запроса.**  
   Если держать `BEGIN ... SELECT FOR UPDATE ... [HTTP/SMPP запрос 200ms–10s] ... COMMIT`, это приведёт к исчерпанию пула соединений, остановке `VACUUM` (удержание `xmin`-горизонта) и раздуванию таблиц (bloat).
3. **Тяжёлые оконные функции на большой таблице.**  
   Попытка сделать справедливость через `ROW_NUMBER() OVER (PARTITION BY account_id)` поверх таблицы со 100 000+ сообщений будет сканировать всю очередь на каждом заборе задачи.

> [!IMPORTANT]
> **Главный архитектурный принцип:** разделяем задачу на **Lease-паттерн** (короткие транзакции 1–2 мс, отправка строго вне транзакции БД) и **двухуровневое планирование** (сначала выбираем аккаунт и тип трафика, затем берём ровно 1 SMS этого аккаунта по индексу за $O(\log N)$).

---

## 2. Общая архитектура решения

```mermaid
flowchart TD
    API["API / Сервисы клиентов"] -->|"INSERT SMS + NOTIFY"| DB[("PostgreSQL")]
    
    subgraph DB_Tables ["Таблицы в PostgreSQL"]
        CH["sending_channels (10 строк = 10 каналов)"]
        ACC["accounts (квоты, веса, vtime)"]
        MSG["sms_messages (партиции + partial index)"]
    end

    DB --- DB_Tables

    W1["Worker Pool (1..N инстансов)"] -->|"1. Claim tx (~1-2ms):<br/>SKIP LOCKED + Fair Scheduler"| DB
    W1 -->|"2. Вне транзакции:<br/>HTTP / SMPP отправка"| SMS["SMS-шлюз / Провайдер"]
    SMS -->|"Результат"| W1
    W1 -->|"3. Ack/Nack tx (~1ms):<br/>статус + освобождение канала"| DB

    Reaper["Reaper & Promoter (раз в 1–5 сек)"] -->|"Сброс протухших lease<br/>и перевод scheduled -> queued"| DB
```

### Как моделируются 10 каналов

Вместо ненадёжных счётчиков в памяти приложения сами каналы хранятся в компактной таблице `sending_channels` ровно на **10 строк** (по одной на канал):
- Это даёт **глобальный лимит параллельности** даже если вы поднимете 3 экземпляра сервиса-воркера ради отказоустойчивости.
- Таблица целиком лежит в одной 8 КБ странице в `shared_buffers` PostgreSQL.
- Невозможно получить «утечку» счётчика `in_flight` при падении воркера (`SIGKILL`): у каждого слота есть `lease_until`, и по его истечении Reaper возвращает слот в пул, а SMS — на ретрай.

---

## 3. Схема данных и индексы

```sql
-- 1. Клиенты / сервисные аккаунты и их политики QoS
CREATE TABLE accounts (
    id                  BIGINT PRIMARY KEY,
    name                TEXT NOT NULL,
    tier                TEXT NOT NULL DEFAULT 'standard',     -- 'standard', 'vip'
    guaranteed_channels INT NOT NULL DEFAULT 0,               -- гарантированный минимум (например, 2-3 для VIP)
    max_channels        INT NOT NULL DEFAULT 3,               -- мягкий лимит при конкуренции
    burst_allowed       BOOLEAN NOT NULL DEFAULT TRUE,        -- разрешить занимать простаивающие каналы сверх max_channels
    weight              NUMERIC(6,2) NOT NULL DEFAULT 1.00,   -- вес в Weighted Fair Queuing (1.0 vs 3.0)
    vtime               DOUBLE PRECISION NOT NULL DEFAULT 0.0,-- виртуальные часы (WFQ)
    last_dispatched_at  TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01Z',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_accounts_channels CHECK (guaranteed_channels >= 0 AND max_channels >= guaranteed_channels),
    CONSTRAINT chk_accounts_weight CHECK (weight > 0)
);

-- 2. Пул каналов отправки (например, ровно 10 строк: channel_id 1..10)
CREATE TABLE sending_channels (
    channel_id           INT PRIMARY KEY,
    dedicated_account_id BIGINT REFERENCES accounts(id),      -- NULL = общий пул; NOT NULL = жёсткая бронь за VIP
    message_id           BIGINT,                              -- NULL = канал свободен
    account_id           BIGINT,
    lane                 SMALLINT,                            -- 1 = transactional, 2 = bulk
    worker_id            TEXT,
    lease_until          TIMESTAMPTZ,
    last_vtime           DOUBLE PRECISION NOT NULL DEFAULT 0.0 -- хранит глобальный vtime без отдельной блокировки
) WITH (fillfactor = 80);

-- 3. Очередь сообщений SMS
-- lane: 1 = transactional (OTP, уведомления), 2 = bulk (массовые рассылки)
-- status: 'scheduled' | 'queued' | 'processing' | 'sent' | 'failed' | 'dead'
CREATE TABLE sms_messages (
    id              BIGSERIAL PRIMARY KEY,
    account_id      BIGINT NOT NULL REFERENCES accounts(id),
    campaign_id     BIGINT,                                   -- NULL для единичных, ID кампании для рассылок
    lane            SMALLINT NOT NULL DEFAULT 2,              -- 1 = tx, 2 = bulk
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
    sent_at         TIMESTAMPTZ
);

-- ГЛАВНЫЙ ИНДЕКС: покрывает только готовые к отправке сообщения!
-- Работает и для быстрого поиска активных аккаунтов (Loose Index Scan), и для забора 1 SMS.
CREATE INDEX idx_sms_queued_lane_acct_id
    ON sms_messages (lane, account_id, id)
    WHERE status = 'queued';

-- Индекс для отложенных отправок и ретраев с backoff
CREATE INDEX idx_sms_scheduled_due
    ON sms_messages (available_at, id)
    WHERE status = 'scheduled';

-- Индекс для быстрой отмены/просмотра рассылки клиента
CREATE INDEX idx_sms_campaign_queued
    ON sms_messages (campaign_id)
    WHERE status IN ('queued', 'scheduled') AND campaign_id IS NOT NULL;
```

### Жизненный цикл сообщения

```mermaid
stateDiagram-v2
    [*] --> queued: "Отправка сейчас"
    [*] --> scheduled: "Отложенная рассылка"
    scheduled --> queued: "Promoter (available_at <= now)"
    queued --> processing: "Worker Claim (1-2ms tx)"
    processing --> sent: "Успех провайдера (Ack)"
    processing --> failed: "Постоянная ошибка (неверный номер)"
    processing --> scheduled: "Временная ошибка / Lease истёк (backoff)"
    processing --> dead: "Исчерпаны попытки (DLQ)"
```

> [!TIP]
> Разделение статусов `scheduled` и `queued` держит индекс `idx_sms_queued_lane_acct_id` максимально компактным и «чистым»: в нём лежат **только** сообщения, которые можно отправить прямо сейчас, без пролистывания тысяч отложенных ретраев.

---

## 4. Алгоритм справедливого планирования и квот (QoS)

### Два режима резервирования для VIP-клиентов

| Режим | Как работает | Плюсы | Минусы |
| :--- | :--- | :--- | :--- |
| **Эластичный (Work-Conserving) — рекомендуется** | У VIP задано `guaranteed_channels = 3`. Пока VIP молчит, каналы используют другие. Как только VIP запускает рассылку, освобождающиеся каналы вне очереди отдаются ему, пока у него не наберётся 3 активных канала. | 100% утилизация каналов; нет простоя. | VIP набирает свои 3 канала за время завершения текущих SMS (~100–500 мс). |
| **Жёсткий (Hard Dedicated)** | У 2–3 строк в `sending_channels` задан `dedicated_account_id = VIP_ID`. Никто другой не может занять эти слоты. | Задержка 0 мс даже в пик нагрузки. | Каналы простаивают, когда VIP не отправляет. |

Предложенная схема поддерживает **оба режима одновременно** — для большинства VIP достаточно эластичного `guaranteed_channels`, а для особо критичного клиента можно выделить жёсткий канал через `dedicated_account_id`.

### 5 уровней приоритета при выборе следующего сообщения

Когда освобождается общий канал, планировщик ранжирует всех **активных** (имеющих `status = 'queued'`) клиентов по 5 уровням (`tier_rank`):

| Уровень | Кому отдаётся канал | Зачем нужен |
| :---: | :--- | :--- |
| **Tier 0** | Транзакционные SMS (`lane = 1`), если сейчас занято меньше `TX_MIN_CHANNELS` (например, 1–2 канала) под транзакционный трафик | Гарантирует, что единичные OTP/коды **никогда** не заблокируются даже при 100% загрузке от VIP-рассылок. |
| **Tier 1** | Клиенты, у которых `in_flight < guaranteed_channels` (приоритет их `lane = 1`, затем `lane = 2`) | Мгновенно добирает VIP-клиентам гарантированные 2–3 канала. При овербукинге VIP-ов каналы делятся между ними пропорционально `in_flight / guaranteed_channels`. |
| **Tier 2** | Остальные транзакционные SMS (`lane = 1`) в пределах `in_flight < max_channels` | Всплески транзакционного трафика обслуживаются быстрее обычных рассылок. |
| **Tier 3** | Массовые рассылки (`lane = 2`) в пределах `in_flight < max_channels` | Справедливое разделение оставшихся каналов между всеми активными рассылками. |
| **Tier 4** | Режим Burst (`burst_allowed = TRUE`, сверх `max_channels`) | Если в системе мало активных клиентов, один клиент может занять все 10 каналов вместо простоя. |

### Справедливость внутри уровня: `in_flight / weight` + Weighted Fair Queuing (`vtime`)

Внутри каждого уровня клиенты сортируются по:
1. **`in_flight::float / weight ASC`** — балансирует **число одновременно занятых каналов** (если у стандартных клиентов вес `1`, а у VIP — `3`, то при 10 каналах VIP стремится к втрое большему числу слотов).
2. **`GREATEST(a.vtime, sys_vtime) ASC`** — алгоритм Start-Time Fair Queuing (SFQ). Нужен, когда активных клиентов больше, чем каналов (например, 40 клиентов на 10 каналов и у многих `in_flight = 0`).
   - При выдаче сообщения аккаунту его часы сдвигаются: `a.vtime = GREATEST(a.vtime, sys_vtime) + 1.0 / a.weight`.
   - Привязка к `sys_vtime` (`MAX(last_vtime)` по 10 строкам `sending_channels`) гарантирует, что **молчавший клиент не копит «кредит» за часы простоя**, но при появлении сообщения получает свой первый слот без задержки.

---

## 5. Ключевой SQL: атомарный Claim без дедлоков

### Почему это быстро даже при 500 000 SMS в очереди

Чтобы найти список активных пар `(lane, account_id)`, мы не сканируем таблицу `sms_messages`. Мы делаем **Loose Index Scan (Skip Scan)** через рекурсивный CTE по частичному индексу `(lane, account_id, id) WHERE status = 'queued'`.  
Если в очереди 100 000 SMS от 15 клиентов, Postgres сделает всего **~16 точечных чтений B-Tree** (< 0.5 мс)!

### Важная деталь про блокировки (`FOR NO KEY UPDATE`)

> [!WARNING]
> При вставке новой SMS (`INSERT INTO sms_messages`) PostgreSQL из-за внешнего ключа `REFERENCES accounts(id)` берёт блокировку `FOR KEY SHARE` на строку родительского `accounts`.  
> Если воркер заблокирует `accounts` через `SELECT ... FOR UPDATE`, он начнёт конфликтовать с входящими `INSERT`.  
> Использование **`FOR NO KEY UPDATE SKIP LOCKED`** полностью устраняет этот конфликт (т.к. мы не меняем `accounts.id`), но сохраняет взаимное исключение между двумя воркерами!

```sql
CREATE OR REPLACE FUNCTION claim_next_sms(
    p_worker_id      TEXT,
    p_lease_interval INTERVAL DEFAULT INTERVAL '30 seconds',
    p_tx_reserved    INT DEFAULT 2
)
RETURNS TABLE (
    channel_id INT,
    message_id BIGINT,
    account_id BIGINT,
    lane       SMALLINT,
    phone      TEXT,
    body       TEXT,
    attempts   INT
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_channel_id           INT;
    v_dedicated_account_id BIGINT;
    v_sys_vtime            DOUBLE PRECISION;
    v_global_tx_in_flight  INT;
    v_account_id           BIGINT;
    v_lane                 SMALLINT;
    v_eff_vtime            DOUBLE PRECISION;
    v_weight               NUMERIC;
    v_msg                  RECORD;
BEGIN
    -- Шаг 1. Занимаем 1 свободный канал (жёстко выделенный берём только если у его владельца есть очередь)
    SELECT sc.channel_id, sc.dedicated_account_id
    INTO v_channel_id, v_dedicated_account_id
    FROM sending_channels sc
    WHERE sc.message_id IS NULL
      AND (
          sc.dedicated_account_id IS NULL
          OR EXISTS (
              SELECT 1 FROM sms_messages m
              WHERE m.status = 'queued' AND m.account_id = sc.dedicated_account_id
          )
      )
    ORDER BY sc.dedicated_account_id NULLS LAST, sc.channel_id
    LIMIT 1
    FOR UPDATE SKIP LOCKED;

    IF v_channel_id IS NULL THEN
        RETURN; -- Все 10 каналов заняты
    END IF;

    -- Шаг 2. Считываем глобальный vtime и число активных tx-каналов (таблица из 10 строк)
    SELECT
        COALESCE(MAX(sc.last_vtime), 0.0),
        COUNT(*) FILTER (WHERE sc.message_id IS NOT NULL AND sc.lane = 1)
    INTO v_sys_vtime, v_global_tx_in_flight
    FROM sending_channels sc;

    -- Шаг 3. Находим лучшую пару (account_id, lane) и блокируем строку accounts (FOR NO KEY UPDATE SKIP LOCKED)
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
            a.weight,
            GREATEST(a.vtime, v_sys_vtime) AS eff_vtime,
            COALESCE(inf.cnt, 0) AS in_flight,
            CASE
                WHEN v_dedicated_account_id IS NOT NULL THEN 0
                WHEN al.lane = 1 AND v_global_tx_in_flight < p_tx_reserved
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
    SELECT a.id, s.lane, s.eff_vtime, a.weight
    INTO v_account_id, v_lane, v_eff_vtime, v_weight
    FROM scored s
    JOIN accounts a ON a.id = s.account_id
    WHERE s.tier_rank < 99
    ORDER BY
        s.tier_rank ASC,
        -- Внутри Tier 1 делим овербукинг пропорционально guaranteed_channels; в остальных — по weight
        CASE
            WHEN s.tier_rank = 1 THEN s.in_flight::DOUBLE PRECISION / GREATEST(a.guaranteed_channels, 1)
            ELSE s.in_flight::DOUBLE PRECISION / a.weight::DOUBLE PRECISION
        END ASC,
        s.eff_vtime ASC,
        s.lane ASC
    LIMIT 1
    FOR NO KEY UPDATE OF a SKIP LOCKED;

    IF v_account_id IS NULL THEN
        RETURN; -- Очередь пуста либо все активные аккаунты достигли жёсткого лимита
    END IF;

    -- Шаг 4. Берём конкретную SMS выбранного аккаунта (точечный поиск по partial index)
    SELECT m.id, m.phone, m.body, m.attempts
    INTO v_msg
    FROM sms_messages m
    WHERE m.status = 'queued'
      AND m.lane = v_lane
      AND m.account_id = v_account_id
    ORDER BY m.id ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED;

    IF v_msg.id IS NULL THEN
        RETURN;
    END IF;

    -- Шаг 5. Фиксируем lease на сообщении, обновляем vtime и занимаем канал
    UPDATE sms_messages
    SET status      = 'processing',
        channel_id  = v_channel_id,
        locked_by   = p_worker_id,
        lease_until = now() + p_lease_interval,
        attempts    = attempts + 1,
        updated_at  = now()
    WHERE id = v_msg.id;

    UPDATE accounts
    SET vtime              = v_eff_vtime + (1.0 / v_weight),
        last_dispatched_at = now()
    WHERE id = v_account_id;

    UPDATE sending_channels
    SET message_id  = v_msg.id,
        account_id  = v_account_id,
        lane        = v_lane,
        worker_id   = p_worker_id,
        lease_until = now() + p_lease_interval,
        last_vtime  = v_eff_vtime
    WHERE sending_channels.channel_id = v_channel_id;

    RETURN QUERY SELECT
        v_channel_id,
        v_msg.id,
        v_account_id,
        v_lane,
        v_msg.phone,
        v_msg.body,
        v_msg.attempts + 1;
END;
$$;
```

### Отсутствие дедлоков
Все три блокировки (`sending_channels` → `accounts` → `sms_messages`) берутся строго в одном порядке и **всегда с `SKIP LOCKED`**, а транзакция Ack/Nack обращается только к уже занятым строкам (`status = 'processing'`, `message_id = v_msg_id`), которые не пересекаются с запросами Claim. Дедлоки структурно невозможны.

---

## 6. Разбор реальных сценариев (10 каналов)

1. **Клиент A залил 10 000 bulk SMS, никто больше не шлёт.**  
   При `burst_allowed = TRUE` клиент A через Tier 4 занимает все **10 каналов** — инфраструктура не простаивает.
2. **В этот момент клиент B отправляет 1 транзакционную OTP-SMS.**  
   Через ~100–300 мс (время завершения одной из 10 текущих SMS) освобождается первый канал. Клиент B попадает в **Tier 0** и немедленно перехватывает канал у клиента A.
3. **Клиент A (10 000 bulk, weight=1) и клиент C (500 bulk, weight=1) шлют одновременно.**  
   Балансировка по `in_flight / weight` за пару сотен миллисекунд выравнивает распределение до **5 / 5 каналов**. Клиент C закончит свои 500 SMS в 20 раз быстрее, не дожидаясь конца рассылки клиента A.
4. **Пять обычных клиентов шлют bulk + подключается VIP (`guaranteed = 3, weight = 3`) с 20 000 SMS.**  
   VIP немедленно забирает **3 канала** через Tier 1. Оставшиеся 7 каналов распределяются по `in_flight / weight`: все 5 обычных клиентов получают по 1 каналу (никто не «висит»), а оставшиеся 2 канала делятся между VIP и обычными по весам (в итоге у VIP ~4 канала, у обычных по 1–2).
5. **VIP простаивает.**  
   Он отсутствует в `active_lanes`, поэтому его 3 канала (в эластичном режиме) автоматически работают на остальных клиентов.

---

## 7. Надёжность и эксплуатация в production

### 1. Ack / Nack и защита от «зомби-воркера»
При завершении отправки воркер делает короткий `UPDATE` с проверкой владения (`WHERE id = $msg_id AND status = 'processing' AND locked_by = $worker_id`). Если воркер «завис» дольше `lease_until` и задачу уже перехватил другой воркер, зомби-воркер не сможет перетереть чужой статус.

### 2. Идемпотентность (At-Least-Once)
Если воркер успел отправить SMS в шлюз, но упал до коммита Ack в Postgres, Reaper переотправит сообщение. Чтобы снизить риск дублей:
- Задавайте `lease_until` с запасом больше сетевого таймаута клиента (например, таймаут HTTP-запроса к провайдеру 15 сек, `lease_until` = 30–45 сек).
- Передавайте `message_id` (или UUID) как `idempotency_key` / `client_message_id` провайдеру, если API это поддерживает.

### 3. Пробуждение воркеров без лишней нагрузки (`LISTEN / NOTIFY`)
- При массовой вставке (10 000 SMS одним batch `INSERT`) достаточно вызвать **один** `NOTIFY sms_wakeup` в конце транзакции (а не 10 000 раз).
- Когда очередь не пуста, воркер после Ack сразу вызывает `claim_next_sms()` в цикле без ожидания.
- Когда очередь пуста, воркеры «спят» на `LISTEN sms_wakeup` с резервным таймером пробуждения раз в 1–2 секунды.

### 4. Борьба с Bloat и настройка Autovacuum
Очередь создаёт интенсивные `INSERT` + `UPDATE`, порождающие мёртвые кортежи:
- **Агрессивный autovacuum** для `sms_messages` и `sending_channels`:
  ```sql
  ALTER TABLE sms_messages SET (
      autovacuum_vacuum_scale_factor = 0.01,
      autovacuum_vacuum_threshold = 500,
      autovacuum_vacuum_cost_limit = 2000
  );
  ALTER TABLE sending_channels SET (
      autovacuum_vacuum_scale_factor = 0.0,
      autovacuum_vacuum_threshold = 50
  );
  ```
- **Партиционирование или горячая таблица очереди:** при росте истории свыше миллионов SMS лучше либо партиционировать `sms_messages` по дням (`created_at`) и дропать старые партиции, либо вынести горячую очередь в отдельную таблицу `sms_queue` (строки удаляются при завершении), а историю/статусы доставки писать в `sms_log`.

---

## 8. Сравнение альтернатив: PostgreSQL vs Redis vs RabbitMQ

| Критерий | PostgreSQL (`SKIP LOCKED`) | Redis (Streams / Lists + Lua) | RabbitMQ |
| :--- | :--- | :--- | :--- |
| **Справедливость между 1000+ тенантов** | **Отлично.** Полный контроль логики в SQL (WFQ, лимиты, транзакционный fast-lane). | **Отлично.** Реализуется через per-account списки + ZSET активных аккаунтов + атомарный Lua-скрипт. | **Сложно.** В одной общей очереди bulk-клиент заблокирует остальных (FIFO); плодить тысячи динамических очередей с глобальным WFQ неудобно. |
| **Гибкие VIP-квоты и резерв каналов** | **Отлично.** Меняются на лету одним `UPDATE accounts`, без переконфигурации воркеров. | **Хорошо.** Хранятся в Redis Hash и проверяются внутри Lua-скрипта. | **Ограниченно.** Обычно сводится к статическим очередям (`vip`, `tx`, `bulk`) и выделенным пулам консюмеров. |
| **Транзакционность с биллингом** | **Идеально (ACID).** Списание баланса + создание рассылки + постановка в очередь в одной транзакции. | Нужен паттерн Transactional Outbox для синхронизации с Postgres. | Нужен паттерн Transactional Outbox для синхронизации с Postgres. |
| **Отмена / пауза рассылки и аналитика** | Тривиально: `UPDATE sms_messages SET status='canceled' WHERE campaign_id=...`. | Сложнее: нужно либо хранить флаги отмены и фильтровать при чтении, либо чистить списки. | Очень сложно отменить уже опубликованную в очередь кампанию на 10 000 сообщений. |
| **Пропускная способность** | Сотни — несколько тысяч SMS/сек на одном узле (с запасом для 10–300 каналов). | Десятки тысяч операций/сек, минимальная задержка, нет проблемы VACUUM/bloat. | Десятки тысяч msg/сек при стабильной топологии. |
| **Сложность эксплуатации** | **Минимальная** (одна БД). | Средняя (нужно следить за RAM при больших очередях + синхронизация с БД). | Выше средней (кластер брокера, политики очередей, Outbox). |

### Итоговая рекомендация

- **PostgreSQL — оптимальный выбор** для вашей задачи: 10 (и даже 100–300) параллельных каналов отправки SMS — это нагрузка, которую Postgres переварит с огромным запасом, при этом вы получаете идеальный контроль над мультитенантным Fair Queuing, динамическими VIP-резервами, паузой/отменой рассылок и транзакционной целостностью с биллингом.
- **Redis** имеет смысл добавлять позже в качестве *кэша/планировщика очереди* (храня тексты и биллинг в Postgres, а ID задач и WFQ-планировщик в Redis+Lua), только если нагрузка вырастет до **5 000+ SMS/сек** и Postgres упрётся в IOPS/WAL.
- **RabbitMQ** для именно вашей задачи с динамической справедливостью между множеством аккаунтов подходит хуже всего — придётся либо мириться с блокировкой внутри bulk-очереди, либо всё равно строить внешний планировщик поверх брокера.
