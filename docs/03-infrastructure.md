# 03. Інфраструктура, конфігурація та спостережуваність

## 1. Docker Compose

Один Docker network. Цільовий Docker Compose default baseline 2×1 має запускати наведені компоненти; це вимоги до завершеної реалізації, а не твердження про поточний root Compose (стан S01 описано в implementation notes):

| Service name | Кількість | Container port | Host port |
|---|---:|---:|---:|
| haproxy | 1 | 80 | 8080 |
| collector-1, collector-2 | 2 | 8080 | — |
| kafka (KRaft combined broker/controller) | 1 | 9092 internal | — |
| kafka-init | 1 (one-shot) | — | — |
| processor-1, processor-2 | 2 | 8080 (Actuator) | — |
| clickhouse-1, clickhouse-2 | 2 | 8123 HTTP, 9000 native | — |
| clickhouse-init | 1 (one-shot) | — | — |
| postgres | 1 | 5432 | — |
| analytics | 1 | 8080 | 8081 |
| prometheus | 1 | 9090 | 9090 |
| grafana | 1 | 3000 | 3000 |

Host port bindings лише `127.0.0.1`. Для Gatling на host достатньо HTTP API; для прямого DB/Kafka oracle використовувати `docker compose exec` або internal load-test container. Якщо потрібен host broker listener, оформити окремим dev override, не змінювати advertised internal DNS names. Однаковий image для collector-1/2, processor-1/2. HAProxy OSS у HTTP mode, `balance roundrobin`, backend collector-1/2. HAProxy не маршрутизує Analytics API в baseline (окремий port).

### HAProxy

- Конфігурація `infra/haproxy/haproxy.cfg`, read-only mount; для single-collector topology окремий config або еквівалентний template, без посилання на відсутній інстанс.
- Frontend `:80`; backend `collector-1:8080`, `collector-2:8080`. Активний `GET /actuator/health/readiness`, очікувати саме HTTP 200; interval 2s, fall 2, rise 2, timeout check 2s. Не направляти запити на backend, що ще не пройшов перевірку. Автоматично повертати його після відновлення.
- `timeout connect 2s`, `timeout client 10s`, `timeout server 10s`, `timeout http-request 5s`, `timeout queue 2s` — початкові configurable defaults; це не гарантія загального end-to-end deadline. `retries 0`; не вмикати redispatch або retry-on HTTP errors. Client retry з тим самим eventId залишається єдиним механізмом повтору HTTP-запиту.
- Ліміт request body 16384 bytes, включно з chunked body, перевіряється Collector до повної десеріалізації. Не намагатися замінити його HAProxy buffer size або перевіркою лише Content-Length.
- HTTP access logs до stdout: status, backend/server name, timings; не логувати payload. Не проксувати Actuator endpoints через зовнішній frontend (health checks виконуються напряму до backend).
- Забезпечити повторне DNS resolution після Docker container recreation (Docker embedded DNS `127.0.0.11`, HAProxy resolvers або перевірений еквівалент без ручного restart proxy). На старті не вимагати вже готового Collector; перевірки мають дочекатися його readiness.
- Після вибору pinned OSS image перевірити конфігурацію командою `haproxy -c -f /usr/local/etc/haproxy/haproxy.cfg` у відповідному контейнері; обов’язкові smoke та failover/recovery tests T17–T18. Не заявляти HA для самого HAProxy: він один.

Kafka: KRaft single node; broker/controller listeners та advertised listener для внутрішньої мережі; offsets topic replication factor 1; auto.create.topics.enable=false. Persistent volume. Init service очікує Kafka healthcheck та явно створює `web-events.v1` (6 partitions, RF1, retention.ms=259200000). Не використовувати fixed sleep для readiness. На старті перевірити фактичні параметри topic; якщо не збігаються, fail з поясненням.

ClickHouse baseline 2×1: окремий volume на кожен shard. `remote_servers/analytics_cluster` містить два shard blocks, по одному replica host `clickhouse-1`/`clickhouse-2` з port 9000, weight 1, internal_replication=false; MergeTree, без Keeper. Ініціалізувати таблиці на обох вузлах, перевірити `system.clusters` та `system.tables`. Для локального/контрольного 1×1 override прибрати другий вузол з cluster config і init targets; `analytics.events` зберігає те саме ім'я. Postgres має власний volume, Flyway migration на старті Analytics API. Усі startup dependencies через healthchecks/one-shot completion, не просто container running.

### Альтернативні конфігурації

- `compose.single.yaml`: один Collector та один Processor (прибрати другі інстанси, змінити HAProxy backend і Prometheus targets). Бази незмінні. Реалізувати через Compose overrides або окремі profiles з еквівалентними документованими командами; не залишати посилання на неіснуючий DNS host.
- `compose.clickhouse-single.yaml`: один ClickHouse shard. Окремий Compose project name і fresh data volumes; не переносити фізичні volumes між топологіями.
- `compose.clickhouse-replicated.yaml` або еквівалентний окремий profile (обов'язковий v2, реалізація S06): 1×2, `clickhouse-1`/`clickhouse-2` як дві репліки одного shard, `clickhouse-keeper` як єдиний Keeper. Один shard block з двома replica hosts, port 9000, `internal_replication=true`; ReplicatedMergeTree для events_local, той самий Distributed/INSERT contract (02 §4). Однаковий shard macro/Keeper path, різні replica macros; окремий persistent volume на кожен сервер і Keeper, окремий project name/fresh volumes. Init очікує readiness Keeper і обох серверів та успішно завершується до готовності застосунків. Не накладати цей профіль на дані baseline і не запускати зайві baseline shards.
- 1×2: replication asynchronous, `insert_quorum=0` для основного експерименту (перевірити effective setting), quorum=2 не обов'язковий. Foreground Distributed INSERT підтверджує запис на обрану репліку shard; дані можуть з'явитися на другій пізніше. Потрібні bounded convergence checks через `system.replicas`/`system.replication_queue`, без fixed sleep. Один coordinator endpoint та один Keeper залишаються SPOF; production HA не заявляється.
- 2×2 — лише stretch goal після успішного 1×2, не вимога baseline/v2 acceptance і не реалізується в S01.
- Можливість незалежного запуску 1/2 Collector та Processor для експериментів через документовані overrides/env, не лише simultaneous scaling. Якщо масштабувати вище 6 processor listener threads, зайві consumers простоюватимуть через 6 partitions.

Саша готує storage DDL/config/init та окремі overlays; Рінат підключає їх до root Compose і веде README, root Gradle/version catalog та `.env.example`. Незмінні назви/endpoint не потребують іншого JDBC writer для replicated profile. У S01 визначено лише контракт; точні runnable startup commands додаються після перевіреної реалізації відповідного профілю.

### Команди, які має підтримувати README

```bash
./gradlew clean build
./gradlew test
docker compose up -d --build --wait
docker compose ps
docker compose logs -f processor-1
# smoke test script: register website, send event, poll analytics
# Gatling commands for each scenario
# export metrics and experiment evidence
docker compose down
# destructive reset ONLY on explicit request / test environment:
docker compose down -v
```

Точні команди для smoke, test topology та load-тестів агент має реалізувати і перевірити, а не залишити placeholders у фінальному README. One-shot init containers повинні успішно завершитися; startup command адаптувати до фактичної поведінки Compose --wait. Graceful shutdown: достатній stop_grace_period (60s) для завершення batch; примусовий kill тестується окремо.

## 2. Environment configuration

Значення — стартові defaults для локального запуску; усі таймаути та batch size configurable. Не hardcode credentials у коді. Підтримати `.env.example` і Docker Compose interpolation.

| Env | Default / призначення |
|---|---|
| SERVER_PORT | 8080 |
| KAFKA_BOOTSTRAP_SERVERS | kafka:9092 |
| KAFKA_TOPIC | web-events.v1 |
| KAFKA_GROUP_ID | web-event-processors-v1 |
| KAFKA_MAX_POLL_RECORDS | 1000 |
| KAFKA_RETRY_BACKOFF_MS | 1000 |
| COLLECTOR_MAX_BODY_BYTES | 16384 |
| COLLECTOR_SEND_TIMEOUT_MS | 6000 (future wait; see producer max.block) |
| POSTGRES_URL | jdbc:postgresql://postgres:5432/webanalytics |
| POSTGRES_USER / POSTGRES_PASSWORD | local credentials via .env |
| CLICKHOUSE_URL | jdbc:clickhouse://clickhouse-1:8123/analytics |
| CLICKHOUSE_USER / CLICKHOUSE_PASSWORD | role-specific via container env |
| CLICKHOUSE_INSERT_TIMEOUT_MS | 30000 |
| CLICKHOUSE_QUERY_TIMEOUT_MS | 10000 (server-side) |
| APP_INSTANCE_ID | collector-1 / processor-1 / analytics etc. |

Pinned ClickHouse JDBC 0.11.3: використовувати connection properties `clickhouse_setting_async_insert=0`, `clickhouse_setting_distributed_foreground_insert=1`, `clickhouse_setting_skip_unavailable_shards=0`, `retry=0`, `socket_timeout=30000`, `connection_timeout=5000`; перевіряти effective settings у реальних integration tests (02 §4). `.env.example` задає `CLICKHOUSE_WRITER_USER/PASSWORD` і `CLICKHOUSE_READER_USER/PASSWORD`; Compose має передавати відповідну пару як `CLICKHOUSE_USER/PASSWORD` кожному застосунку. Наявний Processor default user `default` не є затвердженим service-role deployment. Pins і статус перевірки image versions див. implementation-notes-sasha.md. Separate profiles for application test, local and compose. No external network integrations. All services UTC (JVM and database sessions). Configure logs via stdout.

## 3. Health and metrics

Each Spring Boot application exposes Actuator `/actuator/health/liveness`, `/actuator/health/readiness`, `/actuator/prometheus` internally. Liveness checks process, not external dependency outages. Readiness: Collector Kafka metadata connectivity (bounded, endpoint returns 503 when not ready); Processor listener running and ClickHouse reachable (or false while failed/stopped), Analytics PostgreSQL/ClickHouse reachable. Probe with bounded timeouts; do not query per business request except specified. No business payload in health detail. Expose health/metrics only locally/internal network where practical.

Prometheus scrapes every service instance (5–15s interval); Grafana provisioned datasource and one dashboard JSON. Use Micrometer counters/timers, histogram buckets for latency. Metric labels bounded: `instance`, `format=json|protobuf`, `outcome`, `event_type` if needed. Do not use websiteId, visitorId, eventId, path or exception message as label.

| Metric (logical Micrometer name) | Meaning |
|---|---|
| collector.events.accepted | successful Kafka ACKs; one per accepted request |
| collector.events.rejected | validation failures, bounded reason |
| collector.publish.errors | publish failures/timeouts |
| collector.payload.bytes | distribution summary of actual request body bytes, format tag |
| collector.publish.duration | Kafka publish timer |
| processor.events.written | count of rows submitted in successfully acknowledged batches, can include duplicates |
| processor.batch.size | distribution of successful poll batch size |
| processor.batch.duration | batch INSERT timer |
| processor.write.errors | failed write attempts |
| processor.poison.records | invalid Kafka records |
| processor.end_to_end.duration | receivedAt to successful storage acknowledgement (first and repeat samples may differ) |
| analytics.query.duration | query timer with bounded endpoint type |
| analytics.query.errors | failed analytics queries |

Use Spring HTTP server request metrics for RPS and status/p95/p99; configure histograms explicitly. Kafka lag from broker CLI (`kafka-consumer-groups --describe`) required; Kafka consumer metrics may additionally be scraped. If dashboard shows lag, label committed group lag vs in-flight lag accurately; consumer lag on one instance is not whole-group committed lag. CPU/RAM via Docker stats sampled every 5s; exporting to Prometheus optional, JVM metrics alone are not container resource use. Log exceptions with context (batch size, partition/offset where relevant, error class), not each event or full body. Dashboard panels: ingestion throughput/error rate/latency, processing throughput/batch duration and size, analytics latency, JVM heap/CPU; add lag panel only if collected reliably.

## 4. Failure matrix

| Failure | Expected behavior |
|---|---|
| Collector process dies / not ready | HAProxy removes it after failed readiness probes; other healthy instance handles new requests; in-flight request may fail; client retry same eventId. Recovered instance returns after successful probes |
| HAProxy process dies | Ingestion endpoint unavailable; no proxy HA in MVP |
| Kafka unavailable | Collector returns 503 or proxy/network error; no fake 202 |
| Processor stops | Accepted records accumulate within Kafka retention and capacity; other consumers rebalance; resume when available |
| ClickHouse unavailable | Processor retries batch without commit; Collector remains independent while Kafka available; analytics 503 if query fails |
| One ClickHouse shard unavailable | No partial analytics response; synchronous insert may partly succeed physically, then retry |
| PostgreSQL unavailable | Website and Analytics endpoints 503; Collector/Processor continue |
| Kafka disk loss / retention expiry | Accepted records may be lost; baseline does not guarantee recovery |
| Coordinator clickhouse-1 unavailable | All CH access via that endpoint fails; no automatic failover in MVP |
| 1×2: non-coordinator replica unavailable | Coordinator може продовжувати read/write за доступного Keeper і придатного стану репліки; без quorum=2 не вимагається ACK двох копій. Перевірити фактичну поведінку, після restart — catch-up та oracle на обох репліках |
| 1×2: coordinator unavailable | JDBC/API шлях до CH недоступний; прямий SELECT на surviving replica — окрема демонстрація, не automatic API failover; replica може відставати |
| 1×2: single Keeper unavailable | Coordination недоступна; replicated writes можуть відхилятися / tables стати read-only після втрати session; доступність читання перевіряти окремо. Не гарантувати write availability або production HA |

A single-host Compose setup tests process failures, not independent machine or zone failures. Disk-full, power-loss, disaster recovery, network partition consistency protocols are not implemented.
