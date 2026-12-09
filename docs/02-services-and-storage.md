# 02. Поведінка сервісів та зберігання

## 1. Event Collector

Stateless Spring MVC application, без доступу до БД. HTTP controller обмежує body до 16 KiB до повної десеріалізації (перевіряти також chunked body, не лише Content-Length). Парсинг та валідація відповідно до 01-contracts; спільний mapper будує канонічну подію, додає `received_at_ms` з ін'єктованого UTC Clock. Публікує в `web-events.v1`, очікує завершення send future з bounded timeout. Успішний ACK → 202. Exception/timeout → 503, без локальної черги повторів або fire-and-forget. Timeout не скасовує можливий запис у Kafka.

Producer: `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection<=5`, `delivery.timeout.ms=5000`, `request.timeout.ms=3000`, `max.block.ms=2000`, `linger.ms=5`, `compression.type=lz4`. Wait for future ≤ 6s після send; загальний budget до 8s. Зберегти достатньо bounded worker threads; не створювати KafkaProducer per request. Broker RF=1 означає підтвердження однієї копії, не HA. Idempotent producer не усуває HTTP retries між різними запитами або інстансами.

## 2. Event Processor

Spring Kafka batch listener, без public business API. Один listener thread на інстанс. Налаштувати `max.poll.records=1000`, `fetch.min.bytes=1`, `fetch.max.wait.ms=500`, container pollTimeout=1000 ms, `max.poll.interval.ms=300000`, `enable.auto.commit=false`, `AckMode.BATCH`, synchronous offset commits. Один poll batch (1..1000 records) → один JDBC batch insert; не чекати наповнення 1000 records, не тримати volatile buffer між polls. Це верхня межа batch, не гарантований розмір. Timeout запису ≤ 30s. Не розпаралелювати records одного listener або commit з іншого thread.

Алгоритм:

1. Десеріалізувати усі records як `IngestedEvent`; перевірити структурні інваріанти, canonical key, timestamp/receivedAt presence, використовуючи receivedAt як reference time для timestamp validation (не поточний час retry).
2. Сформувати список колонок ClickHouse та виконати один синхронний JDBC batch INSERT у `analytics.events`. Встановити `async_insert=0`, `distributed_foreground_insert=1`, `skip_unavailable_shards=0`; перевірити effective settings реальним integration test. Не підтверджувати batch після лише локального буферування Distributed table. Успішний SQL response — критерій запису, не гарантія fsync/відмовостійкості дисків.
3. Лише після успішного запису всього batch повернутися з listener; Spring container виконує commit offsets. У разі помилки не повертатися як success.
4. Transient DB/network errors → whole-batch retry з fixed backoff 1s без пропуску після вичерпання retries. Для Spring Kafka використати `DefaultErrorHandler` з unlimited FixedBackOff, throw звичайний retryable exception (не partial `BatchListenerFailedException`), зберігати poll/heartbeat; перевірити поведінку для pinned версії. Не застосовувати default finite recoverer, який log-and-skip. При невідомому результаті INSERT повторювати весь batch.
5. Некоректний Kafka record (можливий лише поза штатним Collector) → log topic/partition/offset без payload, metric, зупинити listener без commit проблемного batch через `CommonContainerStoppingErrorHandler` або еквівалент. Не auto-skip; вручну усунути причину та відновити. DLT поза MVP; readiness має показати непрацездатність listener.

Crash після INSERT і до commit → повторний INSERT. Частковий успіх запису на один шард теж може спричинити дублікати після retry. Physical rows можуть повторюватися. Аналітика рахує distinct event IDs, тому незмінні дублікати не змінюють бізнес-показники. Не додавати exactly-once transaction між Kafka та ClickHouse.

## 3. PostgreSQL (OLTP)

Власник: Analytics Service. Database `webanalytics`, migration Flyway `V1__create_websites.sql`.

```sql
CREATE TABLE websites (
    id UUID PRIMARY KEY,
    name VARCHAR(120) NOT NULL,
    domain VARCHAR(253) NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL
);
```

ID та created_at формує application. INSERT і обробка unique violation (`SQLSTATE 23505` для domain constraint) → 409. Не використовувати check-then-insert як єдиний захист від duplicate domain. SELECT by id. Не зберігати web events, visitor/session tables або counters у PostgreSQL. Connection pool HikariCP, maximumPoolSize=10, connectionTimeout=2000 ms, statement timeout 3s (initial defaults).

## 4. ClickHouse (OLAP)

Default baseline 2×1: два шарди, один сервер на шард, без ClickHouse Keeper і реплікації. Контрольний/локальний профіль 1×1 має один shard без реплікації. У кожному вузлі створити однакову базу та локальну таблицю. Схема має встановлюватися idempotent init job після готовності всіх потрібних вузлів, а не при старті кожного сервісу. Координатор `clickhouse-1` для читання та запису через Distributed table. У baseline на кожному вузлі однаковий cluster config `analytics_cluster` з 2 рівноважними shards. Приклад SQL для нереплікованих профілів:

```sql
CREATE DATABASE IF NOT EXISTS analytics;
CREATE TABLE IF NOT EXISTS analytics.events_local (
    website_id UUID,
    event_id UUID,
    visitor_id UUID,
    session_id UUID,
    event_type LowCardinality(String),
    page_path String,
    country LowCardinality(String),
    device_type LowCardinality(String),
    event_time DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC')
) ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (website_id, event_time, event_id);

CREATE TABLE IF NOT EXISTS analytics.events AS analytics.events_local
ENGINE = Distributed(analytics_cluster, analytics, events_local,
                     cityHash64(toString(website_id)))
SETTINGS skip_unavailable_shards = 0;
```

Створювати DDL локально на всіх вузлах (init script invokes each endpoint); не використовувати ON CLUSTER DDL. У 1×1 той самий DDL і logical table name, cluster config лише з одним shard. Не змінювати shard count або engine для існуючих даних: окреме fresh environment для кожної топології. Monthly partition — механізм локального зберігання, не distributed sharding. `ORDER BY` не є uniqueness constraint. Physical duplicates дозволені; TTL даних у ClickHouse не налаштовувати в MVP; очищення через документоване скидання тестових volumes.

### Незмінний integration contract з event-processor

У всіх профілях database `analytics`, cluster `analytics_cluster`, write/read table `analytics.events` (Distributed), local table `analytics.events_local`. Endpoint: `CLICKHOUSE_URL=jdbc:clickhouse://clickhouse-1:8123/analytics` (JDBC HTTP, лише внутрішня мережа). Точний prepared INSERT:

```sql
INSERT INTO analytics.events
    (website_id, event_id, visitor_id, session_id, event_type,
     page_path, country, device_type, event_time, received_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
```

| Позиція | Колонка | ClickHouse type | JDBC binding на pinned 0.11.3 |
|---|---|---|---|
| 1 | website_id | UUID | java.util.UUID, setObject |
| 2 | event_id | UUID | java.util.UUID, setObject |
| 3 | visitor_id | UUID | java.util.UUID, setObject |
| 4 | session_id | UUID | java.util.UUID, setObject |
| 5 | event_type | LowCardinality(String) | enum name, setString |
| 6 | page_path | String | setString |
| 7 | country | LowCardinality(String) | setString, default ZZ |
| 8 | device_type | LowCardinality(String) | enum name, setString, default UNKNOWN |
| 9 | event_time | DateTime64(3, 'UTC') | Instant.ofEpochMilli(event.timestamp_ms), setObject |
| 10 | received_at | DateTime64(3, 'UTC') | Instant.ofEpochMilli(received_at_ms), setObject |

Один poll → один `executeBatch()`; серверні settings `async_insert=0`, `distributed_foreground_insert=1`, `skip_unavailable_shards=0`. Для JDBC 0.11.3 connection properties: `clickhouse_setting_async_insert=0`, `clickhouse_setting_distributed_foreground_insert=1`, `clickhouse_setting_skip_unavailable_shards=0`; `retry=0`, `socket_timeout=30000`, `connection_timeout=5000`, query timeout 30s. Не використовувати locale-dependent timestamp strings. Межі та effective settings перевіряються реальним integration test (наявний ProcessorClickHouseIT — test-only fixtures; service-role/init перевірка залишається S03).

Identity = `(website_id,event_id)`. Незмінні logical payload та event_time при retry; `received_at` може відрізнятися між HTTP retries. Append-only storage не гарантує physical exactly-once, навіть якщо ReplicatedMergeTree дедуплікує деякі повторні blocks. HTTP 202 означає Kafka ACK; offset commit — лише після synchronous success всього batch. Timeout/network error має unknown outcome; частковий запис можливий, повторюється весь batch без commit. Недоступний target shard, Keeper/replica errors, auth/grant, missing table/schema/type mismatch — видимі write failures, без silent skip; конфігураційні помилки потребують виправлення оператором. Analytics при storage outage/query timeout повертає 503 STORAGE_UNAVAILABLE, без partial 200 (01 §6).

### Обов'язковий v2 replication experiment 1×2

Один shard, дві репліки `clickhouse-1`/`clickhouse-2`, один ClickHouse Keeper. `events_local` використовує ReplicatedMergeTree зі спільним Keeper path для shard і різними replica IDs (наприклад, `ReplicatedMergeTree('/clickhouse/tables/{shard}/analytics/events_local', '{replica}')`). Partition/sorting key, усі колонки, Distributed table та INSERT contract вище незмінні. DDL застосовується локально на обох репліках після readiness Keeper і серверів; це специфікація для S06, не створена інфраструктура S01.

Для replicated shard встановити `internal_replication=true`: Distributed forwarding пише в одну доступну репліку, ReplicatedMergeTree асинхронно реплікує дані. Не виконувати подвійний INSERT у дві репліки. `async_insert=0` і foreground forwarding не роблять replication синхронною. Базовий replication experiment використовує `insert_quorum=0` (quorum вимкнений), без обов'язкового quorum=2; зафіксувати effective setting у S06. Quorum=2 — лише окремий optional comparison. Успішний INSERT не гарантує наявності даних на обох репліках; перевіряти convergence bounded polling та oracle на кожній репліці після drain. Coordinator `clickhouse-1` і single Keeper є SPOF; автоматичного JDBC failover і production HA немає. 2×2 — лише stretch goal, не реалізовується в S01 і не є умовою baseline/v2 acceptance.

### Права доступу

Processor user `analytics_writer`: INSERT на `analytics.events` і `analytics.events_local` (local permission потрібний для distributed forwarding залежно від configured cluster credentials). Analytics user `analytics_reader`: SELECT на обох таблицях. Окремий init/admin user для DDL; remote cluster credentials налаштовуються в ClickHouse config з відповідними INSERT/SELECT grants. Паролі через env; імена відповідають `.env.example`, фактичні grants перевіряються в S03/S06. Якщо для локального прототипу використано спільний service user, явно зафіксувати відхилення; код Analytics не виконує INSERT. Не публікувати бази у зовнішню мережу.

## 5. Analytics Service

Виконує CRUD subset для websites (create/get) і read-only analytics. На кожен analytics request: validate params → SELECT website in PostgreSQL → 404 if missing → виконати параметризований ClickHouse SELECT → map DTO. Немає REST calls до Collector/Processor, кешу, joins між БД, precomputed materialized views або distributed transaction.

### Семантика показників

- Total events = distinct event_id у межах одного сайту та інтервалу.
- Page views = distinct event_id з event_type=PAGE_VIEW.
- Unique visitors = distinct visitor_id серед усіх подій у заданому інтервалі, не real-world persons.
- Sessions = distinct tuple(visitor_id, session_id) серед усіх подій інтервалу; не лише SESSION_START, не кількість завершених сесій. Сесія може враховуватися в кількох інтервалах; не сумувати по годинах для отримання добового distinct.
- Purchase events = distinct event_id з PURCHASE; не сума доходів, не conversion rate.
- Показники групуються за event_time, не received_at. Запізнілі події враховуються в історичному інтервалі після запису. Немає watermark, порядку чи session state.

### SQL templates

У всіх запитах `:websiteId`, `:from`, `:to`, `:limit` — bind parameters. Драйвер або JDBC adapter має підтримати відповідні типи; не конкатенувати user input. Для `granularity` вибрати один із двох фіксованих SQL templates. Встановити max_execution_time=10s, JDBC read timeout ~15s, `skip_unavailable_shards=0`, `group_by_overflow_mode=throw`, result row caps; не повертати partial results при помилці.

```sql
-- summary
SELECT uniqExact(event_id) AS total_events,
       uniqExactIf(event_id, event_type = 'PAGE_VIEW') AS page_views,
       uniqExact(visitor_id) AS unique_visitors,
       uniqExact(tuple(visitor_id, session_id)) AS sessions,
       uniqExactIf(event_id, event_type = 'PURCHASE') AS purchase_events
FROM analytics.events
WHERE website_id = :websiteId AND event_time >= :from AND event_time < :to;

-- top pages
SELECT page_path, uniqExact(event_id) AS views
FROM analytics.events
WHERE website_id = :websiteId AND event_time >= :from AND event_time < :to
  AND event_type = 'PAGE_VIEW'
GROUP BY page_path
ORDER BY views DESC, page_path ASC
LIMIT :limit;

-- traffic (hour; day template uses toStartOfDay)
SELECT toStartOfHour(event_time) AS bucket_start,
       uniqExactIf(event_id, event_type = 'PAGE_VIEW') AS page_views,
       uniqExact(visitor_id) AS unique_visitors
FROM analytics.events
WHERE website_id = :websiteId AND event_time >= :from AND event_time < :to
GROUP BY bucket_start
ORDER BY bucket_start ASC;

-- countries
SELECT country, uniqExact(event_id) AS views
FROM analytics.events
WHERE website_id = :websiteId AND event_time >= :from AND event_time < :to
  AND event_type = 'PAGE_VIEW'
GROUP BY country
ORDER BY views DESC, country ASC;
```

Не використовувати `COUNT(*)` для публічних event counters: фізичні дублікати спотворять дані. `uniqExact` забезпечує точний distinct, але зростання cardinality збільшує RAM. Підтримувати метрики raw rows та logical distinct окремо для тестів. У випадку конфліктних дублікатів з однаковим eventId, але різним payload, query-time dedup по групах не визначає canonical event; це unsupported input.
