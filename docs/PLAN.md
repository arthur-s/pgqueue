# План реализации `pgqueue` (Python + PostgreSQL)

Пет-проект для GitHub и технических собеседований: демонстрация production-ready мультитенантной очереди отправки SMS поверх PostgreSQL (`FOR UPDATE / FOR NO KEY UPDATE SKIP LOCKED`) с 1-часовым нагрузочным тестированием, сбором телеметрии и генерацией визуальных отчётов в формате, совместимом с будущей реализацией на RabbitMQ (`rabbitqueue`).

---

## 1. Технологический стек

| Компонент | Выбор | Почему для GitHub / собеседования |
| :--- | :--- | :--- |
| **Язык / Runtime** | Python 3.11+ (`asyncio`) | Асинхронный пул воркеров и генераторов в одном процессе, удобно профилировать и показывать. |
| **БД и драйвер** | PostgreSQL 16 (Docker Compose) + `psycopg` v3 (`psycopg[binary]`, `psycopg-pool`) | Современный стандарт Python для Postgres: нативный `AsyncConnectionPool`, `LISTEN/NOTIFY`, быстрый `COPY` для пачек по 10 000 SMS. |
| **CLI и Live UI** | `typer` + `rich` | Красивый консольный запуск (`pgqueue db init`, `pgqueue run`, `pgqueue report`, `pgqueue compare`) + живой TUI-дашборд в терминале. |
| **Конфигурация / Типы** | `pydantic` + `pydantic-settings` | Строгие модели домена и `.env`-конфигурация. |
| **Отчёты и графики** | `plotly` + `matplotlib` + `jinja2` | Самодостаточный интерактивный `report.html` (открывается без сервера) + PNG-графики и `report.md`, готовые к вставке в GitHub `README.md`. |
| **Тесты / Линтер** | `pytest`, `pytest-asyncio`, `ruff` | Интеграционные тесты справедливости, квот и восстановления после сбоев. |

---

## 2. Архитектура и совместимость с будущим `rabbitqueue`

Чтобы результаты `pgqueue` и будущего `rabbitqueue` можно было сравнивать «яблоки с яблоками», закладываем две границы абстракции:

1. **Контракт очереди (`QueueBackend` Protocol)** — единый интерфейс (`enqueue_batch`, `claim_next`, `ack`, `nack`, `cancel_campaign`, `get_queue_stats`), от которого изолированы генератор нагрузки, мок-шлюз SMS и сборщик телеметрии.
2. **Унифицированный формат артефактов прогона (`results/runs/<run_id>/`)**:
   - `metadata.json` — параметры стенда, бэкенд (`postgres` / `rabbitmq`), число каналов, профиль нагрузки, конфигурация аккаунтов.
   - `timeseries.csv` — секундный/5-секундный срез глобальных метрик (активные каналы, throughput, глубины очередей tx/bulk, p95 claim-запроса, метрики БД: dead tuples, размер таблицы/индекса).
   - `per_account_timeseries.csv` — 5-секундный срез по каждому аккаунту (`in_flight`, `queued`, `sent_delta`) для графика распределения каналов.
   - `message_latencies.csv.gz` — сжатый лог всех обработанных SMS (`message_id, account_id, tier, lane, enqueued_ms, claimed_ms, finished_ms, status, attempts, channel_id`). За 1 час при ~100 SMS/сек это ~360 000 строк (~5 МБ в gzip), что позволяет считать **точные** p50/p95/p99/p99.9 и индекс справедливости Джейна без погрешностей агрегации.
   - `summary.json` — предрасчитанные итоговые KPI для мгновенного сравнения `pgqueue compare <pg_run> <rabbit_run>`.

---

## 3. Сценарий 1-часового нагрузочного тестирования (`soak-1h`)

По умолчанию число параллельных каналов задаётся как `PGQUEUE_CHANNELS=auto` (равно числу CPU хоста, например 10), а средняя задержка мок-шлюза SMS — **`PGQUEUE_GATEWAY_MEAN_LATENCY_MS=2000` (2 секунды)**. При 10 каналах и задержке 2 с теоретическая пропускная способность составляет **5 SMS/сек (~18 000 SMS за час)**; при уменьшении задержки в `.env` (например, до 100 мс) генератор нагрузки автоматически масштабирует размеры волн пропорционально пропускной способности (`channels / mean_latency * load_scale`).

Профиль разбит на **5 детерминированных фаз** (для быстрой отладки также предусмотрены масштабированные профили `smoke-2m` и `demo-10m`):

| Фаза | Время (`soak-1h`) | События в генераторе нагрузки | Что проверяем и показываем на графиках |
| :--- | :---: | :--- | :--- |
| **1. Baseline** | 00:00 – 10:00 | Стабильный поток транзакционных OTP (10 аккаунтов) + небольшие пачки по 200–500 SMS | Базовая латентность OTP (p50/p95/p99), отсутствие лишней нагрузки в покое. |
| **2. Noisy Neighbor Storm** | 10:00 – 25:00 | Стандартные аккаунты A и B заливают по 15 000–20 000 bulk SMS; параллельно идут OTP и мелкие пачки аккаунта C | **Tier 0** удерживает латентность OTP низкой; A и B честно делят каналы (~50/50); C завершается быстро, не дожидаясь конца 20k A. |
| **3. VIP Reservation & Elasticity** | 25:00 – 40:00 | 5 стандартных аккаунтов шлют bulk; включаются VIP-1 (`guaranteed=3, weight=3`) и VIP-2 (`guaranteed=2, weight=2`) с волнами по 20 000 SMS; в 33:00 VIP-2 замолкает | VIP мгновенно получают гарантированные каналы; обычные клиенты не голодают; после 33:00 каналы VIP-2 автоматически уходят другим (work-conserving). |
| **4. Chaos & Failures** | 40:00 – 50:00 | В шлюзе поднимается доля временных ошибок (10% HTTP 429/503) + имитируется зависание/смерть воркера + отмена одной bulk-кампании на лету | Экспоненциальный backoff, работа `Promoter`, возврат протухшего канала через `Reaper`, мгновенная отмена рассылки в SQL. |
| **5. Soak & Final Drain** | 50:00 – 60:00 | Интенсивный смешанный трафик (50–56 мин), затем остановка генерации и полный дожим очереди (56–60 мин) | Отсутствие деградации `claim_next_sms` спустя 300k+ сообщений, стабильный bloat/dead tuples под `autovacuum`, строгий баланс `enqueued == sent + failed + dead + canceled`. |

---

## 4. Поэтапный план реализации

### Этап 0. Скелетон проекта и инфраструктура *(выполняется сейчас)*
- [x] Создать структуру каталогов `src/pgqueue`, `sql/`, `tests/`, `docs/`, `results/`.
- [x] Настроить `pyproject.toml`, `docker-compose.yml` (PostgreSQL 16 с включённым `pg_stat_statements`), `.env.example`, `.gitignore`, `Makefile`.
- [x] Сохранить `docs/ARCHITECTURE.md`, `docs/PLAN.md` и заготовку `README.md`.
- [x] Создать скелеты всех Python-модулей с моделями, контрактами (`Protocol`) и CLI-командами.

### Этап 1. Слой PostgreSQL (DDL, PL/pgSQL и миграции)
- Реализовать `sql/001_schema.sql`: таблицы `accounts`, `sending_channels`, `sms_messages`, частичные индексы (`idx_sms_queued_lane_acct_id`, `idx_sms_scheduled_due`, `idx_sms_campaign_queued`), параметры `autovacuum` и `fillfactor`.
- Реализовать `sql/002_functions.sql`:
  - `claim_next_sms(p_worker_id, p_lease_interval, p_tx_reserved)` — двухуровневое планирование + `Loose Index Scan` + `FOR NO KEY UPDATE SKIP LOCKED` + `vtime` (WFQ).
  - `ack_sms(...)` и `nack_sms(...)` — с защитой от зомби-воркера и экспоненциальным backoff.
  - `reclaim_expired_leases(...)` и `promote_scheduled_sms(...)`.
- Реализовать `sql/003_seed.sql` (10 каналов + типовые аккаунты).
- Реализовать `db/pool.py`, `db/repository.py` (включая быструю пакетную вставку через `COPY` + один `NOTIFY`) и `db/listener.py`.

### Этап 2. Воркеры, мок SMS-шлюза и фоновое обслуживание
- Реализовать `worker/gateway.py`: реалистичная логнормальная задержка (80–250 мс + редкий хвост), настраиваемые transient/permanent ошибки, рубильник chaos-режима и имитация падения воркера.
- Реализовать `worker/runner.py`: асинхронный пул воркеров (Claim → Send вне транзакции → Ack/Nack), пробуждение по `LISTEN/NOTIFY` + fallback-таймер, обработка contention-повтора с коротким джиттером, graceful shutdown по `SIGINT/SIGTERM`.
- Реализовать `worker/maintenance.py`: фоновые задачи `Reaper` (раз в 5 сек) и `Promoter` (раз в 1 сек).

### Этап 3. Интеграционные тесты корректности
- `tests/test_scheduler_fairness.py`:
  - OTP не блокируется 10 000 bulk SMS.
  - Два стандартных bulk-клиента делят каналы ~50/50.
  - VIP получает `guaranteed_channels` при конкуренции и отдаёт их при простое.
  - Жёстко выделенный канал (`dedicated_account_id`) обслуживает только владельца.
- `tests/test_reliability.py`:
  - Возврат зависшего канала по истечении `lease_until`.
  - Зомби-воркер не перетирает статус перехваченной SMS.
  - Ретраи, переход в `dead` (DLQ) и отмена кампании `cancel_campaign`.
  - Отсутствие дедлоков при 20 конкурирующих воркерах.

### Этап 4. Нагрузочный генератор и телеметрия
- Реализовать `loadgen/profiles.py` (`smoke-2m`, `demo-10m`, `soak-1h`) и `loadgen/generator.py` с фиксированным random seed (воспроизводимость для сравнения с RabbitMQ!).
- Реализовать `telemetry/collector.py`:
  - Потоковая буферизованная запись `message_latencies.csv.gz` (низкий расход RAM за час).
  - Периодический сбор `timeseries.csv`, `per_account_timeseries.csv` и метрик Postgres (`pg_stat_user_tables`, `pg_relation_size`, `pg_stat_activity`).
  - Расчёт `summary.json` (перцентили по lane/tier/фазам, VIP SLA %, Jain's Fairness Index, утилизация каналов).
- Реализовать `telemetry/dashboard.py`: живой консольный TUI на `rich.live` (10 каналов в реальном времени, текущая фаза, RPS, OTP p95, глубины очередей).

### Этап 5. Генератор визуальных отчётов и сравнение бэкендов
- Реализовать `telemetry/reporter.py`:
  - Интерактивный `report.html` (Plotly + Jinja2): 5 ключевых графиков + карточки KPI + разбор по фазам.
  - Статические PNG-графики (Matplotlib) + готовый `report.md` для публикации в GitHub.
  - Команда `pgqueue compare <run_a> <run_b>` для наложения графиков и сравнительной таблицы **PostgreSQL vs RabbitMQ**.

### Этап 6. Прогон, калибровка и оформление для GitHub
- Прогнать `smoke-2m` и `demo-10m`, проверить отсутствие утечек памяти, корректность графиков и точность accounting.
- Провести полноценный 1-часовой прогон `soak-1h`, сгенерировать финальный отчёт и прикрепить ключевые графики и выводы в `README.md`.

---

## 5. План верификации

1. **Автотесты:** `pytest -v` против локального PostgreSQL в Docker (справедливость, квоты, дедлоки, lease recovery).
2. **Проверка производительности SQL:** `EXPLAIN (ANALYZE, BUFFERS)` для `claim_next_sms` при 100 000 сообщений в очереди (убедиться, что работает Index Only / Index Scan по `idx_sms_queued_lane_acct_id` без Seq Scan).
3. **Короткий прогон:** `pgqueue run --profile smoke-2m` → проверка генерации всех 5 файлов телеметрии и `report.html` + `report.md`.
4. **1-часовой soak-тест:** `pgqueue run --profile soak-1h` → проверка итогового баланса сообщений, стабильности `claim_p95_ms`, отсутствия неконтролируемого bloat и визуального отчёта.
