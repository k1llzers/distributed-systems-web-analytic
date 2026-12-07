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

Два шарди, один сервер на шард, без ClickHouse Keeper і реплікації. У кожному вузлі створити однакову базу та локальну таблицю. Схема має встановлюватися idempotent init job після готовності обох вузлів, а не при старті кожного сервісу. Координатор `clickhouse-1` для читання та запису через Distributed table. На кожному вузлі однаковий cluster config `analytics_cluster` з 2 рівноважними shards. Приклад SQL:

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

Створювати DDL локально на обох вузлах (init script invokes both endpoints); не використовувати ON CLUSTER DDL, який потребує Keeper. У single-shard режимі той самий DDL і logical table name, cluster config лише з одним shard. Не змінювати shard count для існуючих даних: окреме fresh environment для кожної топології. Monthly partition — механізм локального зберігання, не distributed sharding. `ORDER BY` не є uniqueness constraint. Точні повтори зберігаються фізично, TTL даних у ClickHouse не налаштовувати в MVP; очищення через документоване скидання тестових volumes. JDBC prepared batch з explicit column list; test mapping UUID і DateTime64 UTC з реальним драйвером. При потребі використовувати документовані casts/epoch millis mapping, не locale-dependent timestamp strings.

### Права доступу

Processor: INSERT у distributed/local event tables (local permission потрібний для distributed forwarding залежно від configured cluster credentials). Analytics: SELECT у distributed/local event tables. Окремий init/admin user для DDL; remote cluster credentials налаштовуються в ClickHouse config. Якщо для локального прототипу використано спільний service user, явно зафіксувати відхилення; код Analytics не виконує INSERT. Не публікувати бази у зовнішню мережу.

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
