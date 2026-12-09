# Implementation notes — Rinat

Records per task: files, commands, actual results, deviations, open items. Nothing here claims a test
or measurement that was not actually run.

## R01 — Scaffolding, dependency versions, contracts

**Status:** scaffolding done locally; items that need Sasha's agreement are marked *pending*.

### Files

- `settings.gradle.kts`, `build.gradle.kts`, `gradle.properties`, `gradle/libs.versions.toml`,
  `gradle/gradle-daemon-jvm.properties`, wrapper updated to Gradle 8.14.3.
- Modules: `event-contracts` (Java library + protobuf plugin, no Spring), `event-collector`, `event-processor`
  (Java), `analytics-service` (Kotlin entry point + dependency proposal only; implementation left to Sasha),
  `load-tests` (Gatling Java DSL, depends on `event-contracts`).
- Spring Boot entry points with UTC default timezone; `application.yaml` per service mapping env vars from docs/03 §2.
- `.env.example`, `.gitignore` (`.env`), `README.md` (build/test commands).
- Removed the empty IDE-generated root `src/`.

### Pinned versions

| Component | Version | Notes |
|---|---|---|
| Gradle | 8.14.3 | daemon JVM 21 via `gradle-daemon-jvm.properties` |
| Java toolchain | 21 | |
| Kotlin | 2.2.21 | only `analytics-service`; Boot BOM recommends 1.9.25, Gradle resolves the higher plugin version |
| Spring Boot | 3.5.16 | BOM imported as Gradle `platform`, no dependency-management plugin |
| Spring Kafka / kafka-clients | 3.3.16 / 3.9.2 | from Boot BOM |
| Testcontainers | 1.21.4 | from Boot BOM |
| PostgreSQL JDBC / Flyway | 42.7.11 / 11.7.2 | from Boot BOM |
| Protobuf (java + protoc) | 4.36.2 | protobuf-gradle-plugin 0.9.5 |
| ClickHouse JDBC | `com.clickhouse:clickhouse-jdbc:0.11.3` | **pending Sasha**; UUID/DateTime64 mapping to be verified in R05 integration tests |
| Gatling | 3.16.1 (Gradle plugin 3.16.1) | |
| Images | see `.env.example` | apache/kafka 3.9.2 (= client version), haproxy 3.2.28-alpine, clickhouse-server 25.8.33.6 (LTS), postgres 17.12-alpine, prometheus v3.16.0, grafana 12.4.17, temurin 21.0.13_9-jre |

### Commands and results

- `./gradlew clean build` (JAVA_HOME = JDK 21) → BUILD SUCCESSFUL, all 5 modules; no tests exist yet.
- `./gradlew :event-contracts:build` with the default JDK 25 launcher → BUILD SUCCESSFUL (daemon on 21).
- Temporary probe `.proto` compiled successfully; probe files removed afterwards.

### Decisions / conventions

- **Deviation:** `event-contracts`, `event-collector` and `event-processor` are written in **Java 21**, not
  Kotlin as stated in AGENTS.md §2 / SPEC.md §5 (developer decision). `analytics-service` stays Kotlin
  (Sasha's choice). Spring Boot, Gradle Kotlin DSL and all contracts are unchanged; Gradle supports both
  languages in the same build. Flag for review with Sasha.
- Unit tests run with `./gradlew test` and must not need Docker. Tests needing real Kafka/ClickHouse/PostgreSQL
  are JUnit-tagged `integration` and run with `./gradlew integrationTest`.
- Package `com.example.webanalytics.{contracts,collector,processor,analytics}`.

### Pending agreement with Sasha (R01 items 1, 3, 4)

- Module ownership as in CURRENT_USER_TASKS.md; `analytics-service` dependency list is only a proposal.
- Integration contract (CURRENT_USER_TASKS.md §2): storage URL, table and column list, write settings.
- ClickHouse JDBC driver choice and version (above); role-specific ClickHouse users
  (`.env.example` proposes `analytics_writer` / `analytics_reader`), PostgreSQL credentials variables.
- Shared error semantics (docs/01 §6) and root Compose layout (docs/03 §1).
- Integration order for shared files: root Gradle files and `.env.example` change via PR on a shared branch.

## R02 — Shared contracts, JSON / Protobuf, validation

**Status:** done (unit level). Module `event-contracts` depends only on protobuf-java and jackson-databind.

### Files (`event-contracts/`)

- `src/main/proto/web_event_v1.proto` — exactly docs/01 §3.
- `contracts/WebEventJson` — explicit JSON DTO; `WebEventJsonMapper` — strict JSON parsing to raw fields
  and JSON encoding of a canonical event (for the load generator). Not Protobuf JSON format.
- `contracts/WebEventProtobufMapper` — Protobuf `WebEvent` bytes to raw fields.
- `contracts/WebEventValidator` — pure validation + canonicalization to Protobuf `WebEvent`.
- `contracts/WebEventCodec` — Collector entry point: `decodeJson` / `decodeProtobuf` with an injected UTC `Clock`.
- `contracts/KafkaEventRecords` — key `websiteId:visitorId`, `ingest` (server receivedAt), value bytes,
  and `decode(key, value)` for the Processor (structure, receivedAt, contract with receivedAt as reference
  time, canonical form, key).
- Errors: `MalformedEventException` → `MALFORMED_BODY`, `EventValidationException` (list of `FieldError`)
  → `VALIDATION_ERROR`, `InvalidKafkaRecordException` → poison record (R06).
- Tests: `WebEventCodecTest`, `KafkaEventRecordsTest`, `ProtoContractTest`.

### Commands and results

- `./gradlew :event-contracts:test` → 98 tests, 0 failed, 0 skipped (103 after the review fixes below).
- `./gradlew clean build` → BUILD SUCCESSFUL.

### Interpretation decisions (flag for review if they conflict with Sasha's expectations)

- **Malformed vs validation:** not a single JSON object, invalid UTF-8, duplicate keys, trailing content,
  invalid Protobuf bytes, invalid UTF-8 in a Protobuf string → `MALFORMED_BODY`. Unknown JSON field,
  non-string JSON value, wrong format/range → `VALIDATION_ERROR` with the field name. All field errors of
  one request are reported together; messages never echo submitted values.
- **UUIDs:** canonical 8-4-4-4-12 hex form; uppercase input accepted and canonicalized to lowercase
  (so key and identity are stable). Nil UUID rejected.
- **Protobuf presence:** empty string = absent (proto3); `EVENT_TYPE_UNSPECIFIED` = missing event type;
  unknown enum numbers rejected; `timestamp_ms` presence checked, so `0` (epoch) is valid. Unknown
  Protobuf fields are ignored and not carried into the canonical event.
- **country:** absent / null / `""` → `ZZ`; otherwise exactly `[A-Z]{2}`. **deviceType:** absent / null →
  `UNKNOWN`; `""` is invalid.
- **pagePath:** 1–512 UTF-8 bytes, starts with `/`, no `?`, `#` or ISO control characters, no unpaired
  surrogates; otherwise unchanged (no URL normalization, case-sensitive).
- **timestamp:** JSON accepts only `yyyy-MM-ddTHH:mm:ss[.f{1,3}]Z`; range `[epoch, reference + 5 min]`,
  upper bound inclusive. Reference = server clock in the Collector, receivedAt in the Processor.
- **JSON encoding:** the body is decoded as strict UTF-8 before parsing, so UTF-16/UTF-32 and Latin-1
  bodies are `MALFORMED_BODY` (Jackson alone auto-detects UTF-16 — found in review, fixed with tests).
- **Timestamp fields:** hour 00–23, minute/second 00–59; `T24:00:00Z` and leap second `:60` are rejected
  (`Instant.parse` alone accepts both — found in review, fixed with tests).
- **Kafka decode** rejects non-canonical events (e.g. uppercase UUID, missing `ZZ` default) because the
  Collector never produces them.

## R03 — Kafka infrastructure

**Status:** done.

### Files

- `compose.yaml` — `kafka` (apache/kafka 3.9.2, single-node KRaft combined broker/controller, advertised
  `kafka:9092` on the Compose network only, named volume `kafka-data`, healthcheck via
  `kafka-broker-api-versions.sh` with bounded start period/retries, heap 1 GiB, `auto.create.topics.enable=false`,
  offsets/transaction state RF 1) and `kafka-init` (one-shot, same image, `restart: "no"`, depends on
  `kafka` healthy).
- `infra/kafka/create-topic.sh` — creates `web-events.v1` if missing (6 partitions, RF 1,
  `retention.ms=259200000`, `cleanup.policy=delete`), then verifies the actual topic and broker settings
  (`auto.create.topics.enable=false`, `offsets.topic.replication.factor=1`). On mismatch it prints every
  difference and exits 1; it never alters an existing topic. Every admin call is bounded by `timeout 60`.
- `event-collector` / `event-processor` `application.yaml` — Kafka connection and wire format from env:
  `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID` (`web-event-processors-v1`), client id =
  `APP_INSTANCE_ID`, String key / byte[] value (de)serializers. Producer reliability (R04) and consumer
  poll/commit settings (R05) are not part of R03.
- `event-processor/src/test/.../kafka/KafkaTopicContractIT` — `@Tag("integration")`, Testcontainers with
  the same pinned image; runs the real init script inside the broker container.
- Root `build.gradle.kts`: tests get system property `webanalytics.repoRoot`.
- `.env.example`: `KAFKA_CLUSTER_ID`, `KAFKA_HEAP_OPTS`. README: Compose commands.

### Commands and results (Docker 28.3.3, Compose v2.39.2, Windows 11)

- `docker compose config -q` → OK.
- `docker compose up -d --wait` → kafka healthy after ~5 s; `kafka-init` exited 0:
  `OK: web-events.v1 partitions=6 rf=1 retention.ms=259200000 cleanup.policy=delete`.
- `docker compose run --rm kafka-init` (topic exists) → exit 0 (idempotent).
- Same with `KAFKA_TOPIC_PARTITIONS=3 KAFKA_TOPIC_RETENTION_MS=1000` → exit 1, reports both differences,
  topic unchanged.
- Producing to a non-existing topic → `TimeoutException` / `UNKNOWN_TOPIC_OR_PARTITION`; only
  `web-events.v1` exists (auto-creation disabled).
- `docker compose down` + `up` → 3 test messages still present; init verified the existing topic.
  The test volume was then removed with `docker compose down -v` (it held non-Protobuf test messages).
- `./gradlew :event-processor:integrationTest` → `KafkaTopicContractIT` 4 tests, 0 failures:
  topic parameters via AdminClient; init idempotent + mismatch refused; auto-creation disabled;
  60 Protobuf `IngestedEvent` records (2 sites × 10 visitors × 3) with `acks=all` + idempotent producer:
  partition = murmur2(key) mod 6 and stable per key, keys spread over several partitions, per-key order
  preserved, values decode with `KafkaEventRecords.decode`; uncommitted consumption is replayed to the
  same group; after `commitSync` committed offsets equal log-end offsets and nothing is redelivered.

### Notes / limitations

- RF 1, single broker: no broker HA; disk loss loses accepted events (docs/03 failure matrix).
- `docker compose up --wait` treats the running one-shot `kafka-init` as ready and does not wait for its
  exit while no application service depends on it. In R08 Collector/Processor get
  `depends_on: kafka-init: condition: service_completed_successfully`, so `--wait` will cover it.
  `docker compose wait kafka-init` does not help for an already exited container (Compose v2.39.2).
- The integration test lives in `event-processor` (it uses only kafka-clients, not Processor code) to avoid
  an extra Gradle module.

## R04 — Event Collector

**Status:** done (branch `feature/collector`, local). Docker image/Compose service follow in R08.

### Files (`event-collector/`)

- `transport/EventController` — `POST /api/v1/events`; body read manually (no `@RequestBody`) through
  `BoundedBodyReader`: declared Content-Length > 16384 → 413 without reading; otherwise reads at most
  16385 bytes, so chunked / no-Content-Length bodies are bounded too. `RequestFormats` picks the format from
  Content-Type only: `application/json` (no charset or UTF-8) / `application/x-protobuf`; anything else,
  missing or invalid → 415.
- `transport/CollectorExceptionHandler` — single error mapping to `{code,message,details}`: 400
  `VALIDATION_ERROR` (field details) / `MALFORMED_BODY`, 413 `PAYLOAD_TOO_LARGE`, 415
  `UNSUPPORTED_MEDIA_TYPE`, 503 `KAFKA_UNAVAILABLE`, 500 `INTERNAL_ERROR` (no internals). Framework errors
  keep their status with the same body (`NOT_FOUND`, `METHOD_NOT_ALLOWED`) — codes not in docs/01 §6,
  added for a uniform format.
- `application/EventIngestionService` — decode + validate via `event-contracts` `WebEventCodec` (UTC
  `Clock` bean), publish, metrics. No DB/Analytics lookup (ADR-12).
- `infrastructure/KafkaEventPublisher` — `KafkaTemplate` (one shared producer per instance); value =
  `IngestedEvent` with server `receivedAt`, key `websiteId:visitorId`; waits on the send future ≤
  `COLLECTOR_SEND_TIMEOUT_MS` (6000). ACK → 202; producer error / timeout / interrupt → 503. A timeout
  does not cancel the send (unknown outcome). Logs error class + Kafka message only.
- `infrastructure/KafkaReadinessHealthIndicator` — readiness contributor `kafka`: describe topic
  `web-events.v1` with a 1.5 s bound (fits HAProxy `timeout check 2s`); lazy Admin client so the app starts
  without Kafka. Readiness group = `readinessState,kafka`; liveness = `livenessState` only.
- `application/CollectorMetrics` — `collector.events.accepted{format}`, `collector.events.rejected{format,reason}`,
  `collector.publish.errors{format,outcome}`, `collector.payload.bytes{format}`,
  `collector.publish.duration{outcome}`, plus `collector.decode.duration{format,outcome}` for E3.
  Global tag `instance` = `APP_INSTANCE_ID`; HTTP server histograms enabled.
- `application.yaml` — producer: acks=all, enable.idempotence=true, max.in.flight=5, delivery.timeout.ms=5000,
  request.timeout.ms=3000, max.block.ms=2000, linger.ms=5, compression lz4. Tomcat: max 200 worker threads,
  accept-count 100, max 2000 connections, connection timeout 5 s (env-configurable). Graceful shutdown.

### Tests and results

- `./gradlew :event-collector:test` → 40 tests, 0 failed (no Docker):
  `BoundedBodyReaderTest` (limit exact/+1, unknown length reads at most limit+1, declared length rejected
  without reading), `RequestFormatsTest`, `EventControllerTest` (MockMvc + stub publisher: 202 body,
  JSON/Protobuf → same canonical event, lowercase eventId, 400/413/415/503/500 bodies, nothing published on
  rejection, no payload echo, 404/405 format, metrics), `CollectorWithoutKafkaTest` (real app + real Kafka
  client, no broker: producer settings as specified, 503 after ~2.2 s (`max.block.ms`), liveness 200,
  readiness 503, Prometheus endpoint with `instance` tag and histograms).
- `./gradlew :event-collector:integrationTest` → `CollectorKafkaIT` 4 tests, 0 failed (apache/kafka 3.9.2,
  topic from the real init script):
  - T03 (ingestion half): JSON and Protobuf of one event → two 202 with the same body; two records with the
    same key/partition, both decode to the identical canonical event, receivedAt = server time.
  - T04: nil UUID, unknown enum number, missing timestamp, unknown event type, malformed JSON, `text/plain`,
    20 KB body with Content-Length and chunked → 400/400/400/400/400/415/413/413; a chunked valid request
    → 202; only that one record reaches Kafka.
  - T05: broker paused (`docker pause`) → 503 `KAFKA_UNAVAILABLE` (log: `TimeoutException: Expiring 1
    record(s) … 5006 ms`, within the 8 s budget), readiness 503, liveness 200; after unpause readiness 200,
    retry with the same eventId → 202; Kafka holds 1–2 copies of the same logical event (first attempt
    has an unknown outcome).
- Full `./gradlew clean build integrationTest` → BUILD SUCCESSFUL (143 unit + 8 integration tests).

### Notes

- JSON `charset` other than UTF-8 → 415 (body must be UTF-8, docs/01).
- A `Content-Length` over the limit is rejected before reading; Tomcat then discards/closes the rest of the
  upload. Client sees 413 (verified with the JDK HTTP client).
- Retries of HTTP requests are the client's job; the Collector has no local retry queue.

## R05 — Event Processor and batch INSERT

**Status:** done for the Processor side (branch `feature/processor`, local, based on `feature/collector`).
**Blocked part:** the golden end-to-end test with Sasha (register → ingest → Kafka → INSERT → analytics)
needs Sasha's storage init (S03) and Analytics API (S02/S04); none was on the remote on 2026-12-09.

### Files (`event-processor/`)

- `listener/EventBatchListener` — `@KafkaListener` (id `web-events-writer`, batch): decodes and validates
  **all** records first (`KafkaEventRecords.decode`: structure, key, canonical form, timestamp vs
  receivedAt), then one `EventRowWriter.write(batch)`; returns only after it succeeded. Failures propagate
  (no swallow, no partial commit). An invalid record → `PoisonRecordException` (topic/partition/offset, no
  payload) — its container-stopping handling is R06.
- `config/KafkaListenerConfiguration` — container factory: batch listener, concurrency 1, `AckMode.BATCH`,
  `syncCommits=true`, poll timeout 1000 ms (from `spring.kafka.listener.*`), shutdown timeout 50 s,
  `DefaultErrorHandler` with `FixedBackOff(1000 ms, UNLIMITED)` and no recoverer → a failed batch is
  retried whole, never skipped (R06 verifies the behaviour and adds poison handling).
- `storage/ClickHouseEventWriter` — `INSERT INTO analytics.events (website_id, event_id, visitor_id,
  session_id, event_type, page_path, country, device_type, event_time, received_at) VALUES (?, …)`;
  one `executeBatch()` per poll; `setQueryTimeout(30 s)`. UUIDs bound as `java.util.UUID`, times as
  `Instant` (driver sends `fromUnixTimestamp64Nano(…)`, i.e. epoch-based, timezone-independent).
- `listener/ProcessorMetrics` (bean `eventProcessorMetrics`) — `processor.events.written`,
  `processor.batch.size`, `processor.batch.duration`, `processor.write.errors`, `processor.poison.records`,
  `processor.end_to_end.duration`.
- `application.yaml` — consumer: earliest, auto-commit off, max.poll.records 1000, fetch.min.bytes 1,
  fetch.max.wait 500 ms, max.poll.interval 300000; ClickHouse via Hikari (pool 2) with driver properties
  `clickhouse_setting_async_insert=0`, `clickhouse_setting_distributed_foreground_insert=1`,
  `clickhouse_setting_skip_unavailable_shards=0`, `socket_timeout=30000`, `retry=0`; `spring.sql.init.mode=never`;
  readiness group `readinessState,db`.

### Driver findings (clickhouse-jdbc 0.11.3 = jdbc-v2, read from its sources)

- `executeBatch()` of a single-VALUES INSERT is sent as **one** `INSERT … VALUES (…),(…)` statement
  (confirmed: number of INSERTs in `system.query_log` = number of polls).
- Server settings are passed as `clickhouse_setting_<name>` connection properties.
- The client retries failed requests 3× by default → disabled (`retry=0`) so the 30 s bound holds and retry
  policy stays in the listener (whole batch, R06).
- Strings are escaped (`\` and `'`); verified with a path containing quotes, backslash and Cyrillic.

### Tests and results

- `./gradlew :event-processor:test` → 7 tests, 0 failed (no Docker): `EventBatchListenerTest` (one write call
  per poll in order, poison stops before any write with partition/offset and no payload, write failure
  propagates, metrics) and `ProcessorWiringTest` (Spring context: container/consumer/ClickHouse settings
  as above). It found a real bug: bean name `processorMetrics` clashed with Micrometer's CPU metrics bean
  and the app could not start → renamed.
- `./gradlew :event-processor:integrationTest` → 8 tests, 0 failed. `ProcessorClickHouseIT` uses apache/kafka
  3.9.2 (topic from the init script) and **two** clickhouse-server 25.8.33.6 nodes with `analytics_cluster`
  (2 shards) and the docs/02 DDL from test-only fixtures (`src/test/resources/clickhouse/`, marked as such):
  - every column stored exactly (UUIDs, event type, path with `'`, `"`, `\`, Cyrillic, `ZZ`, `UNKNOWN`,
    event_time incl. epoch 0, received_at; ms precision; `timezoneOf = UTC`); each website on one shard;
  - 2500 records backlog → `rows=2500 batches=3 maxBatch=1000 inserts=3` (one INSERT per poll); right after
    the offsets were committed all 2500 rows were already in the shards' local tables and
    `system.distribution_queue` was empty (foreground distributed insert);
  - `system.query_log`: every INSERT ran with `distributed_foreground_insert=1`; writer session settings
    `async_insert=false`, `distributed_foreground_insert=true`, `skip_unavailable_shards=false`;
  - readiness (incl. ClickHouse) UP.
- Full `./gradlew clean build integrationTest` → BUILD SUCCESSFUL (150 unit + 12 integration tests).

### Open items

- Replace the test-only DDL/cluster fixtures with Sasha's storage init once available; agree user/role names
  (writer user with INSERT on `events` and `events_local`).
- Golden end-to-end and T13 (two processors) follow with R08 (Compose) and Sasha's S02–S04.
