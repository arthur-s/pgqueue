# pgqueue — Multi-Tenant Fair SMS Queue on PostgreSQL

Учебный pet-проект, демонстрирующий производственную реализацию мультитенантной очереди отправки SMS поверх **PostgreSQL** (`FOR UPDATE / FOR NO KEY UPDATE SKIP LOCKED`) с поддержкой:

- **Глобального пула каналов отправки** (`PGQUEUE_CHANNELS=auto` — по умолчанию равен числу CPU, либо любое фиксированное число, например `10`).
- **Справедливого планирования (Weighted Fair Queuing + Loose Index Scan)** — рассылка на тысячи SMS от одного клиента не блокирует других клиентов.
- **Изоляции транзакционного трафика (OTP / 2FA)** — Tier 0 fast-lane удерживает низкую задержку единичных SMS даже под массовым bulk-штормом.
- **VIP-квот и резервирования каналов** — эластичные гарантированные каналы (`guaranteed_channels`, work-conserving) и поддержка жёстко выделенных каналов (`dedicated_account_id`).
- **Отказоустойчивости** — Lease-паттерн (отправка SMS с реалистичной задержкой **2000 мс по умолчанию** строго вне транзакции БД), экспоненциальный backoff, `Reaper` для восстановления зависших каналов, защита от зомби-воркеров и мгновенная отмена кампаний.
- **1-часового нагрузочного тестирования и визуальных отчётов** — сохранение телеметрии в едином формате (совместимом с будущей реализацией на RabbitMQ `rabbitqueue`) и генерация интерактивного `report.html`, PNG-графиков и `report.md`.

---

## Быстрый старт

```bash
# 1. Скопировать конфигурацию и при необходимости подправить параметры
cp .env.example .env

# 2. Поднять PostgreSQL 16 в Docker (порт 5433)
make up

# 3. Создать виртуальное окружение и установить проект
make install

# 4. Посмотреть эффективную конфигурацию (auto -> CPU, задержка 2000ms и др.)
make config

# 5. Инициализировать таблицы, PL/pgSQL-функции и аккаунты
make init-db

# 6. Прогнать автотесты справедливости, квот и восстановления
make test
```

## Запуск нагрузочного тестирования и отчётов

```bash
# Короткий 2-минутный прогон для проверки
make run-smoke

# 10-минутный демо-прогон
make run-demo

# Полный 1-часовой soak-тест (5 фаз: Baseline -> Storm -> VIP -> Chaos -> Soak & Drain)
make run-1h

# Переопределение каналов и задержки прямо из CLI:
.venv/bin/pgqueue run --profile soak-1h --channels 10 --latency-ms 2000

# Ручная перегенерация отчёта из сохранённых результатов:
.venv/bin/pgqueue report results/runs/<run_id>

# Сравнение прогона PostgreSQL с будущим прогоном RabbitMQ:
.venv/bin/pgqueue compare results/runs/<pg_run_id> ../rabbitqueue/results/runs/<rabbit_run_id>
```

По завершении прогона в `results/runs/<run_id>/` автоматически сохраняются:
- `metadata.json` — параметры запуска, профиль, число каналов, задержка шлюза, версия БД.
- `timeseries.csv` — секундный срез каналов, глубины очередей, RPS, `claim_p95_ms` и метрик PostgreSQL (`dead_tuples`, размер таблиц/индексов).
- `per_account_timeseries.csv` — 5-секундный срез по каждому аккаунту (VIP vs Standard).
- `message_latencies.csv.gz` — сжатый лог всех обработанных сообщений для точных p50/p95/p99.
- `summary.json` — итоговые KPI (OTP wait, VIP SLA %, Jain's Fairness Index, утилизация).
- `report.html`, `report.md`, `charts/*.png` — готовый визуальный отчёт.

---

## Мультиконтейнерный режим (Docker Compose `--profile distributed`)

Архитектура `pgqueue` изначально распределённая: все воркеры координируются исключительно через PostgreSQL (`sending_channels`, `accounts`, `SKIP LOCKED`, `LISTEN/NOTIFY`, leases).

Чтобы продемонстрировать работу нескольких независимых контейнеров на общих 10 каналах и проверить восстановление после `SIGKILL`:

```bash
# 1. Поднять PostgreSQL + init + maintenance (Reaper/Promoter) + 3 контейнера воркеров (3 x 5 = 15 воркеров на 10 каналов)
make up-distributed WORKERS=3

# 2. В отдельном терминале открыть живой монитор каналов и контейнеров:
make watch

# 3. Закинуть пачку bulk SMS, VIP-рассылку и OTP прямо из CLI:
.venv/bin/pgqueue enqueue --account 3 --count 200 --lane bulk --campaign-id 101
.venv/bin/pgqueue enqueue --account 1 --count 60 --lane bulk --campaign-id 102
.venv/bin/pgqueue enqueue --account 8 --count 10 --lane tx

# 4. (Опционально) Убить один из контейнеров воркеров на лету и пронаблюдать возврат lease через Reaper:
docker kill pgqueue-worker-2
make logs-workers

# 5. Либо прогнать сценарный генератор нагрузки против запущенных контейнеров воркеров:
.venv/bin/pgqueue run --profile smoke-2m --external-workers

# 6. Остановить распределённый стенд:
make down-distributed
```

---

## Основные переменные конфигурации (`.env`)

| Переменная | По умолчанию | Назначение |
| :--- | :---: | :--- |
| `PGQUEUE_CHANNELS` | `auto` | Число параллельных каналов отправки (`auto` = число CPU хоста, либо целое число). |
| `PGQUEUE_WORKER_CONCURRENCY` | `auto` | Число асинхронных воркеров (`auto` = `PGQUEUE_CHANNELS`). |
| `PGQUEUE_TX_RESERVED_CHANNELS` | `auto` | Каналы Tier 0 fast-lane для транзакционных OTP (`auto` ≈ 20% каналов). |
| `PGQUEUE_VIP1_GUARANTEED_CHANNELS` | `auto` | Гарантированные каналы для VIP-1 (`auto` ≈ 30% каналов). |
| `PGQUEUE_VIP2_GUARANTEED_CHANNELS` | `auto` | Гарантированные каналы для VIP-2 (`auto` ≈ 20% каналов). |
| `PGQUEUE_STANDARD_MAX_CHANNELS` | `auto` | Мягкий предел каналов для обычных клиентов при конкуренции. |
| `PGQUEUE_BURST_ALLOWED` | `true` | Разрешить занимать простаивающие каналы (work-conserving). |
| `PGQUEUE_GATEWAY_MEAN_LATENCY_MS` | `2000` | Средняя задержка отправки одной SMS в мс (2 секунды). |
| `PGQUEUE_GATEWAY_LATENCY_JITTER_PCT` | `0.25` | Разброс задержки шлюза (логнормальное распределение + 1% медленный хвост). |
| `PGQUEUE_LEASE_SECONDS` | `30` | Время жизни lease на канале до возврата через Reaper. |
| `PGQUEUE_LOAD_SCALE` | `1.0` | Множитель интенсивности генератора нагрузки относительно ёмкости каналов. |

Полный список параметров см. в [.env.example](.env.example).

---

## Документация

- [Архитектура и SQL-дизайн](docs/ARCHITECTURE.md)
- [План реализации и методика 1-часового НТ](docs/PLAN.md)
