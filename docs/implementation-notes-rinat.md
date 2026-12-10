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

## R06 — Idempotency, retries, failure semantics

**Status:** done for the Processor/Kafka side (branch `feature/processor-failure-semantics`, local).
**Pending with Sasha:** T07 through the real Analytics API (golden dataset with duplicates). The storage half is
verified here with a test-only copy of the docs/02 summary template.

### Behaviour (checked against the pinned Spring Kafka 3.3.16 sources, then tested)

- `KafkaListenerConfiguration.errorHandler` = `CommonDelegatingErrorHandler`:
  - default → `DefaultErrorHandler` with `FixedBackOff(1000 ms, UNLIMITED)`. The listener throws a plain
    exception (never `BatchListenerFailedException`), so Spring's `FallbackBatchErrorHandler` re-delivers the
    **whole batch**. During the backoff it pauses the consumer and keeps calling `poll(Duration.ZERO)`, so
    `max.poll.interval.ms` (300 s) is not exceeded as long as one attempt ≤ 30 s. Heartbeats run on the client's
    own thread. After a successful attempt the handler returns and the container commits (AckMode.BATCH,
    sync). If the container stops during retries (e.g. graceful shutdown during an outage), the handler throws
    `Container stopped during retries` → nothing is committed.
  - **Found in the sources:** out of the box `DefaultErrorHandler` classifies `ClassCastException`,
    `DeserializationException`, `MessageConversionException`, … as not retryable and sends the batch to the
    fallback recoverer, which logs "Records discarded" = silent skip. Fixed: `setClassifications(Map.of(), true)`
    (every exception retryable) plus a recoverer that throws (Spring then re-seeks instead of skipping).
  - `PoisonRecordException` → `CommonContainerStoppingErrorHandler`: stops the child container abnormally and
    throws → the batch is not committed; no DLT, no auto-skip.
- Rebalance during a retry (source-verified, **not** fault-tested): `onPartitionsAssigned` re-pauses; after
  success the retried batch's offsets are committed, possibly also for partitions revoked meanwhile. A commit
  only ever names the end of a batch that was fully stored, so the effect is extra duplicates on the new owner,
  never loss.
- `BatchRetryLogger` (Spring `RetryListener`): one WARN per failed attempt with attempt number, record count,
  first offset per partition, error class and message (≤ 300 chars); no payload. The listener logs one INFO
  "Batch stored after N failed attempt(s)" on recovery. Metric `processor.write.errors` = failed write attempts
  (= retries of storage failures).
- `ListenerHealthIndicator` (readiness contributor `eventListener`, gauge `processor.listener.running`):
  **found in the sources:** after the stopping handler, the `ConcurrentMessageListenerContainer` parent still
  reports `isRunning() == true`; only the child is stopped. The indicator therefore requires
  `isRunning() && isChildRunning()`; DOWN with `state=FAILED` after an invalid record. Readiness group =
  `readinessState,db,eventListener`; liveness unchanged (`livenessState`), so the process is not restarted
  into the same record.
- Stable eventId: the Collector never creates or changes eventId (R04, T05: retry of the same eventId after a
  Kafka outage). Processor retries re-insert the identical decoded `IngestedEvent` (same receivedAt). A client
  re-send through the Collector gets a new receivedAt; identity stays `(website_id, event_id)`.

### Bug found and fixed: the INSERT timeout was not effective (affects the R05 claim)

T11a (coordinator frozen with `docker pause`) first failed: no INSERT attempt failed within 60 s. A thread dump
showed the listener blocked in a socket read of the INSERT response. Cause (jdbc-v2 0.11.3 + HikariCP 6):
`setQueryTimeout` only sends server-side `max_execution_time` (not enforced by a frozen/unreachable server).
The client-level `socket_timeout` is overridden per request: HikariCP saves `Connection#getNetworkTimeout()`
(jdbc-v2 reports 0 there, ignoring `socket_timeout`) and restores it on every new/validated connection, and a
per-request 0 means "no timeout". So R05's "INSERT bounded by 30 s" was true only for a live server.
Fix: `ClickHouseEventWriter` calls `connection.setNetworkTimeout(executor, insertTimeout)` before every INSERT
(Hikari resets it when the connection returns). Verified: failed attempts now end after 3014–3019 ms with a
3 s test timeout.

### Runbook: invalid record in `web-events.v1` (T16)

Symptoms: readiness 503 (`eventListener: FAILED`), `processor_poison_records_total` > 0, log
`Invalid Kafka record web-events.v1-<p>@<offset>: <reason>`. The whole failing poll batch was not committed,
so valid records before the invalid one may also be uncommitted; never just move the offset past the bad record.

1. Find and fix the producer that wrote the record (it cannot be the Collector).
2. Stop all processors. Start **one** processor with `KAFKA_MAX_POLL_RECORDS=1`: it stores and commits every
   record before the invalid one, then stops again at it. Check with
   `kafka-consumer-groups.sh --describe --group web-event-processors-v1` that CURRENT-OFFSET of partition `<p>`
   equals `<offset>`.
3. With the group empty (processors stopped):
   `kafka-consumer-groups.sh --group web-event-processors-v1 --topic web-events.v1:<p> --reset-offsets
   --to-offset <offset+1> --execute`. This deliberately skips exactly the one record.
4. Start the processors with normal settings; readiness returns to 200 and the backlog drains.

(Exact Compose commands will go into the README with R08/R12.)

### Files

- `config/KafkaListenerConfiguration` — `errorHandler(Duration)`.
- `listener/BatchRetryLogger`, `listener/ListenerHealthIndicator` (new); `listener/EventBatchListener`
  (failure logging moved to the retry listener, recovery INFO log).
- `storage/ClickHouseEventWriter` — explicit network timeout per INSERT.
- `application.yaml` — readiness group `readinessState,db,eventListener`; comment on `socket_timeout`.
- Tests: `config/ErrorHandlerTest`, `listener/ListenerHealthIndicatorTest` (unit, no Docker);
  `ProcessorFailureIT` (integration); `fault/CrashAfterInsertProcessor` (test-only fault fixture, separate JVM);
  `ItSupport` (shared Testcontainers/JDBC/Kafka helpers, `ProcessorClickHouseIT` refactored onto it and its
  readiness test now starts the listener); `ProcessorWiringTest` (delegating handler, readiness membership).

### Tests and results

- `./gradlew :event-processor:test` → 16 tests, 0 failed. `ErrorHandlerTest` drives the real handler with a
  `MockConsumer`: storage failures re-deliver the same batch 5× with ≥ backoff between attempts and then ack;
  `ClassCastException` is retried (not discarded); 50 failed attempts without giving up, then container stop →
  throws (no commit); invalid record → `stopAbnormally`, throws, listener not re-invoked.
- `./gradlew :event-processor:integrationTest` → 12 tests, 0 failed; `ProcessorFailureIT` (apache/kafka 3.9.2,
  2 × clickhouse-server 25.8.33.6, INSERT timeout 3 s in this test) printed:
  - **T11a** coordinator frozen (`docker pause clickhouse-1`) while 300 events + 20 client re-sends (same
    eventId, receivedAt +1.5 s) are published: committed offsets unchanged during the outage, 2 failed attempts
    (~3 s each), then drain. `raw=686 logical=300 physicalDuplicates=386 distinctRows=320 missing=0
    unexpected=0`. The frozen server executed the timed-out INSERTs after unpause (unknown outcome →
    duplicates); duplicates are identical except the re-sends' received_at; summary template
    `[total=300, pageViews=60, visitors=7, sessions=77, purchases=60]` = values computed from the submitted events.
    (An earlier run of the same test: `raw=840 … physicalDuplicates=540`, same logical result.)
  - **T11b** shard 2 frozen, 8 sites × 40 events: committed offsets unchanged, 2 failed attempts, drain;
    `raw=320 logical=320 missing=0 unexpected=0`; both shards used. Rows visible on the reachable shard 1 during
    the outage: 0 in both runs, so a partial physical write was **not** observed here (still possible per
    docs/02; not claimed).
  - **T12** 1500 events; a separate JVM runs the real Processor with the test-only fault (halt right after the
    first successful INSERT, exit 137). Offsets unchanged after the crash, 1000 rows already stored; the
    in-test Processor (same group) replays from the committed offsets: `raw=2500 logical=1500
    physicalDuplicates=1000 distinctRows=1500 missing=0 unexpected=0`, summary equals the expected values.
  - **T16** 30 valid events, an invalid record at `web-events.v1-4@<o>`, 5 valid events behind it in the same
    partition: the listener stops itself, readiness DOWN (`eventListener: FAILED`), poison metric +1, committed
    offset of partition 4 ≤ `<o>`, none of the 5 events stored, no automatic restart within 3 s. Runbook
    steps 2–4 executed in the test (max.poll.records=1 → committed offset = `<o>` exactly → group moved to
    `<o>+1` → normal restart): `logical=35 missing=0 unexpected=0`, readiness UP.
- Full `./gradlew clean build integrationTest` → BUILD SUCCESSFUL (159 unit + 16 integration tests).

### Open items / limitations

- T07 via the Analytics API and the golden dataset with Sasha (S04/S07).
- Rebalance during a retry and Kafka broker outage on the consumer side are not fault-tested.
- An endless retry of a configuration error (missing table, grants) is intended (no skip) but only visible via
  logs/metrics; it is not surfaced in readiness (the `db` check only pings the coordinator).

## R07 — HAProxy and Collector fault tolerance

**Status:** done at config + real-container test level (branch `feature/processor-failure-semantics`, local).
Wiring HAProxy and `collector-1/2` into the root `compose.yaml` / `compose.single.yaml` is R08.

### Files

- `infra/haproxy/haproxy.cfg` — HAProxy OSS 3.2.28 (`haproxy:3.2.28-alpine`, pinned in `.env.example`):
  frontend `:80` proxies only `POST/GET … /api/v1/events` (exact path, query ignored); everything else gets
  HAProxy's own 404 JSON, so Actuator is never reachable through the ingress. Backend `collectors`:
  `balance roundrobin`, `option httpchk` + `GET /actuator/health/readiness`, `expect status 200`,
  `inter 2s fall 2 rise 2`, `timeout check 2s`; timeouts connect 2s / client 10s / server 10s /
  http-request 5s / queue 2s; **`retries 0`, no `option redispatch`, no `retry-on`**.
  Servers use `resolvers docker` (127.0.0.11, `hold valid 2s`), `init-addr none` (starts without any
  Collector) and `init-state fully-down` (a server gets traffic only after `rise` successful checks, also after
  re-resolution). Access log (`option httplog`) to stdout: backend/server, timers, status, termination state,
  request line; no bodies. Internal-only `:8404/metrics` (HAProxy Prometheus exporter, for R08 dashboards and
  the tests' server-state checks).
- `infra/haproxy/haproxy-single.cfg` — same file without `collector-2` (no reference to a missing DNS name).
- `event-collector/Dockerfile` (+ `.dockerignore`) — `eclipse-temurin:21.0.13_9-jre-noble`, non-root user,
  exec-form `java -jar` (SIGTERM → graceful shutdown), copies the prebuilt `build/libs/event-collector.jar`
  (`bootJar` now has a version-free name). Image build needs `./gradlew :event-collector:bootJar` first.
- `event-collector/build.gradle.kts` — bootJar name; `integrationTest` depends on `bootJar`.
- `event-collector/src/test/.../HaproxyCollectorIT` — real HAProxy (repo config), two Collector containers
  built from the Dockerfile, real Kafka; all traffic through HAProxy's published port. Routing is read from
  HAProxy's access log (a `?probe=<id>` marker per request), server state from `haproxy_server_status`.

### Decisions / deviations

- The official HAProxy image runs as user `haproxy`; to bind `:80` as specified the container gets sysctl
  `net.ipv4.ip_unprivileged_port_start=0` (same must go into Compose in R08). Not running it as root.
- `.dockerignore` must keep `Dockerfile` visible: docker-java (Testcontainers) refuses to build otherwise.
- The Collector Dockerfile packages a Gradle-built jar instead of a multi-stage Gradle build inside Docker
  (faster, reproducible with the pinned Gradle wrapper). README/R08 command: `./gradlew bootJar` before
  `docker compose up -d --build --wait`.

### Commands and results

- `haproxy -c -V -f …` in `haproxy:3.2.28-alpine` for both files → `Configuration file is valid`, no warnings
  (an inherited `option httplog` on the metrics frontend produced a warning → moved to the ingest frontend).
- `./gradlew :event-collector:integrationTest` → 10 tests, 0 failed (`CollectorKafkaIT` 4, `HaproxyCollectorIT` 6).
  `HaproxyCollectorIT` evidence (second run; first run identical except where noted):
  - config check inside the running container; both config files `retries 0`, no redispatch/retry-on.
  - **T18 (a)** HAProxy started before any Collector: POST → 503 (`collectors/<NOSRV>`), `/actuator/health`
    → 404 from HAProxy.
  - **T17** both Collectors started → both UP in HAProxy after 2.2 s (first run 3.1 s); 20 requests →
    `202@collector-1=10, 202@collector-2=10`; per-instance `collector_events_accepted_total` > 0 on both.
  - **T17** collector-2 stopped (container removed) under traffic → not UP after 3.0 s (first run 4.5 s).
    Meanwhile every request routed to it got **503 `SC--`** (connection refused, not resent to collector-1);
    the first run had 2 client-side network errors instead (connection cut during the Collector's shutdown).
    Then 10/10 → `202@collector-1`.
  - **T17** collector-2 recreated with a **different IP** (`172.27.0.5 → 172.27.0.6`; a placeholder container
    occupies the old address, because Docker otherwise reuses it — the first run had the same IP and therefore
    did not prove re-resolution) → UP after 1.9 s, same HAProxy container (no restart); 10 requests →
    5 / 5.
  - **T18 (b)** Kafka paused → both Collectors' readiness 503 → both DOWN after 6.2 s; 5/5 POSTs → 503, no 202;
    after unpause both UP, 2 / 2 requests → 202.
  - **T18 (c)** collector-1 frozen (`docker pause`) while 4 POSTs are sent: the 2 routed to it → **504** after
    `timeout server 10s`; the other 2 → 202 on collector-2; each probe appears **exactly once** in the access
    log (no transparent retry / redispatch). Client retry with the same eventIds → 202. Kafka then holds **1
    and 2** copies of the two events (the frozen attempt of one of them was processed after unpause: unknown
    outcome), all copies identical canonical events → same `(website_id, event_id)`, deduplicated logically by
    the analytics (R06).
- Full `./gradlew clean build integrationTest` → BUILD SUCCESSFUL (159 unit + 22 integration tests).

### Limitations / open items

- HAProxy is a single instance: SPOF, no HA claimed.
- Failover is not instantaneous: ~3–4.5 s (fall 2 × inter 2 s) during which requests to the dead server fail
  (503/network error) by design — no POST retries; clients retry with the same eventId.
- Root Compose services (`haproxy`, `collector-1/2`, sysctl, read-only config mount, single overlay) → R08.

## R08 — first deferred (user decision, 2026-12-10; superseded by "R08 — root Compose" below)

Root Compose integration waits for Sasha's storage: ClickHouse 1×1 + PostgreSQL Website API are on the unmerged
branch `origin/feature/clickhouse-single-node-storage`; 2×1 (S05), Analytics queries (S04) and an Analytics
Dockerfile do not exist yet. Nothing of R08 is committed. Findings for later (from the R09 verification stack):
`docker compose up --wait` works with Sasha's 1×1 files + `clickhouse-init` as a one-shot dependency; two
services with the same `image:` + `build:` race in Compose ("image already exists") → build once; the Processor
needs a Dockerfile like the Collector's; T13 evidence already seen (one group, processor-1 ↔ partitions 0–2,
processor-2 ↔ 3–5, see R09 below).

## R09 — load generator, manifest, oracle

**Status:** done; verified end to end on a throwaway stack (not a performance measurement).

### Files

- `load-tests/src/main/java/.../loadtest/`
  - `Ids` — stateless UUIDs `(scope hash, sequence)`: version 4/variant bits set, the 62-bit sequence is
    recoverable from a stored id, so the oracle maps `event_id` → generator index (bitsets, no id sets in RAM).
  - `DatasetSpec` (`dataset.properties`) — runId, seed, sites, visitors/site, uniform | hot-site (0.8), UTC
    window (default: previous full hour, 1 h), session length 30 min.
  - `EventGenerator` — event i = f(seed, i) for every logical field; ids scoped by runId/site. Same seed in two
    runs = same logical dataset with different ids (E3 JSON vs Protobuf). Mix ~90/5/1.5/1.5/2 %, 20 paths;
    session = visitor's 30-min bucket of the event time (client-supplied, no server sessionization).
  - `Sites` (`sites.csv`), `RegisterSites` (setup outside the measured interval: Website API or `offline`
    deterministic ids), `OutcomeRecorder` (`outcomes.csv.gz`, one async writer thread), `Oracle`, `Params`.
- `load-tests/src/gatling/java/.../IngestionSimulation` — open model `constantUsersPerSec` warm-up + steady (same
  rate; request names `event warmup` / `event steady`), one event per request, shared keep-alive pool
  (`connections`, same for both formats), no retries by default; `retries>0` = resilience mode: `tryMax` with
  the same eventId only for 5xx/network errors, backoff between attempts. Writes `manifest.properties`.
- `load-tests/scripts/` — `wait-for-drain.sh` (committed offset == log-end on every partition via
  `kafka-get-offsets.sh` + `kafka-consumer-groups.sh`, bounded polling), `export-stored.sh` (Distributed table,
  read-only user, `docker compose exec`, no host DB port), `oracle.sh` (drain → export → oracle),
  `smoke-load.sh` (10–100/s smoke + oracle).
- `load-tests/build.gradle.kts` — `-Ploadtest.*` forwarded as system properties; tasks `registerSites`,
  `oracle`; Gatling JVM keeps the plugin's default JVM args (a task-level `jvmArgs` replaces them and Gatling then
  crashes with `IllegalAccessException ... does not open java.lang`); request timeout 15 s.
- `load-tests/README.md` — commands, parameters, manifest, oracle semantics, workloads for Sasha (E5 uniform /
  hot-site, replication, E7).

### Deviations / decisions (for review)

- **DB adapter (S07) does not exist yet:** the oracle reads a TSV `website_id, event_id, raw_rows`;
  `export-stored.sh` is a minimal stand-in (one `SELECT … GROUP BY` on `analytics.events` for the run's sites).
  Sasha's adapter can replace it without code changes (`-Ploadtest.stored=<tsv>`).
- Outcome classes: 202 → accepted; 4xx → rejected (definitely not published); 5xx/no response → unknown.
- The manifest stores indexes, not events/ids: everything is regenerated from `dataset.properties` + `sites.csv`.

### Verification (actual results, 2026-12-09 23:40–23:48 UTC)

- Unit tests `./gradlew :load-tests:test --rerun` → 12/12 (generator: determinism, id↔index, every event
  valid and JSON/Protobuf decode to the same canonical event, type mix ±0.5 pp, 20 paths, per-site uniformity,
  80% hot site, ≤2 sessions/visitor/hour; oracle: exact pass, duplicates + stored unknowns pass, missing fails,
  foreign / never-submitted / wrong-website / rejected-but-stored fail; recorder file + one run per dir).
- Throwaway Compose project `r09-verify` (root `compose.yaml` Kafka + an untracked overlay: Sasha's 1×1 ClickHouse
  files from her branch, 2 Collectors from `event-collector/Dockerfile`, HAProxy with `infra/haproxy/haproxy.cfg`,
  2 Processors from the boot jar, PostgreSQL + Sasha's Analytics jar for registration). Torn down with its own
  volumes afterwards. Shared Windows host, other containers running — **functional evidence, not measurements**:

  | Run | Sites | Format | Rate × time | Accepted | Gatling p95/p99 ms | Oracle |
  |---|---|---|---|---|---|---|
  | r09-smoke-1 | 10 offline | JSON (avg 329 B) | 20/s × 35 s | 700/700 | 20 / 160 | PASS, exact, drain 4 s |
  | r09-smoke-pb | 10 offline, same seed | Protobuf (avg 181 B) | 20/s × 35 s | 700/700 | 16 / 20 | PASS, exact |
  | r09-hot-500 | 100 offline, hot-site | JSON | 500/s × 30 s | 15000/15000 | 23 / 350 | PASS, exact; hot site 80.1% of rows, all 100 sites present |
  | r09-resilience | 10 offline | Protobuf | 50/s × 50 s, retries 5, Kafka paused 10 s | 2500/2500 after 1963 failed attempts | — | PASS, raw 2504 = 4 physical duplicates, logical exact |
  | r09-registered | 20 registered via Website API | JSON | 50/s × 20 s | 1000/1000 | 12 / — | PASS, exact |

  Re-using a runId is refused locally (`sites.csv` / `outcomes.csv.gz` exist); a re-registered domain → HTTP 409
  with a clear message.
- Bugs found and fixed during verification: Gatling `--add-opens` (above); Git Bash rewrote `/opt/kafka/...` in
  `docker compose exec` → `MSYS_NO_PATHCONV=1` in the scripts; locale decimal comma in the manifest →
  `Locale.ROOT`; warm-up phase measured from `before()` (93 instead of 100 warm-up requests) → from the first
  injected request.
- `./gradlew build` → BUILD SUCCESSFUL (contracts 103, collector 40, processor 16, load-tests 12 unit tests).

### Open items

- Replace `export-stored.sh` by Sasha's adapter when S07 lands; per-replica oracle for 1×2 is hers.
- Real E1–E4 runs need the root Compose (R08) and the 2×1 storage (S05).
- Gatling runs on the same host as the system under test: measure and report its CPU share in R10.

## R08 — root Compose, scaling overlays, observability

**Status:** done for app scaling and observability on **1×1 storage**; default **2×1 storage is blocked on S05**
(Sasha). Branch `feature/compose-integration` = `feature/load-tests` + `origin/main` (Sasha's PRs #4–#7).

### Files

- `compose.yaml` — kafka + kafka-init, haproxy (127.0.0.1:8080), collector-1/2, processor-1/2 (writer user,
  `stop_grace_period: 60s`), analytics (127.0.0.1:8081, reader user), prometheus (9090), grafana (3000); healthchecks
  on every long-running service (apps: `curl` readiness), dependencies on healthy/`service_completed_successfully`
  one-shots; persistent volumes; storage via `include:` of Sasha's files (no duplicated storage definitions):
  `${STORAGE_COMPOSE_FILE:-compose.clickhouse-single.yaml}` and `infra/postgres/compose.yaml`.
- `compose.single.yaml`, `compose.collector-single.yaml`, `compose.processor-single.yaml` — `scale: 0` for the
  second instance, HAProxy `haproxy-single.cfg`, Prometheus `targets/*-single.yml` mounted over the defaults.
- `infra/docker/app.Dockerfile` — one runtime Dockerfile for all three services (build context
  `<module>/build/libs`, arg `APP_JAR`); replaces `event-collector/Dockerfile` (the T17/T18 IT now builds from it).
  No file in Sasha's module was added or changed (her jar name is passed as `APP_JAR`).
- `infra/prometheus/prometheus.yml` + `targets/*.yml` (file_sd), `infra/grafana/provisioning/*`,
  `infra/grafana/dashboards/web-analytics.json` (21 panels: ingestion rate/status/latency p95/p99, publish/decode
  p95, body bytes by format, HAProxy responses + servers UP; rows written, batch size avg/max, INSERT p95/p99,
  end-to-end p95, failed write attempts, poison records, consumer-reported lag, listener state; Analytics
  requests/latency; heap, process CPU).
- `scripts/smoke.sh` (shared smoke) and `load-tests/.../GoldenSmoke` (`:load-tests:goldenSmoke`).
- `.env.example` — `STORAGE_COMPOSE_FILE`, host ports, `APP_HEAP_MAX`; README — exact startup/smoke/overlay/
  teardown/troubleshooting commands.

### Bug found and fixed (R05 Processor)

The Processor had Actuator but **no web starter → no HTTP server**: readiness/liveness/`/actuator/prometheus`
were unreachable (docs/03 requires them on 8080). In-process health tests and the R09 throwaway stack (no Processor
healthcheck) did not catch it. Fix: `spring-boot-starter-web` (Spring MVC, serves Actuator only);
`ProcessorClickHouseIT` now checks `GET /actuator/health/readiness` = 200 and the Prometheus scrape over real HTTP
(`@AutoConfigureObservability`: tests disable metrics export by default); the T12 child JVM gets `--server.port=0`.

### Decisions / deviations (for review)

- **Default storage is 1×1, not 2×1**, until Sasha's 2×1 storage file exists (switch = `STORAGE_COMPOSE_FILE`,
  fresh project/volumes). Documented in README; no 2×1 claim is made.
- Prometheus targets via **file_sd per topology**, not DNS SD: with DNS SD a missing name (scaled to 0) made the
  whole job refresh fail, Prometheus kept the stale target (`down`) and logged errors every 10 s — observed, then
  replaced. `honor_labels: true` keeps the apps' `instance` tag (no duplicate `exported_instance`).
- `scale: 0` overlays instead of profiles: the default needs both instances without extra flags.
- ClickHouse/Kafka have no Prometheus scrape: Sasha's storage config exposes no metrics endpoint ("storage
  targets" open, hers to add); committed group lag comes from the broker CLI (`wait-for-drain.sh`), the dashboard
  shows only the consumer-reported in-flight lag and says so. Analytics publishes no latency histogram and no
  `analytics.query.*` meters yet (Sasha's S08) → dashboard shows avg/max.
- Container CPU/RAM not in Prometheus (docs: docker stats sampling, R10).

### Verification (actual, 2026-12-09/10, project `-p r08-verify`, torn down with its volumes afterwards)

- `docker compose config --quiet` for default + 3 overlays; rendered services/scales/mounts/ports checked
  (only 127.0.0.1:8080/8081/9090/3000). Without `.env`: clear `POSTGRES_PASSWORD` error.
- `./gradlew bootJar && docker compose up -d --build --wait` → exit 0, all 11 long-running services healthy,
  `kafka-init`/`clickhouse-init` Exited (0).
- Every topology at runtime (bounded polling): HAProxy servers, Prometheus targets (all up, none stale), group:
  | Overlay | Apps | HAProxy servers | Targets | Partitions |
  |---|---|---|---|---|
  | default | c1 c2 p1 p2 | 2 | 6 up | p1: 0–2, p2: 3–5 (**T13**) |
  | single | c1 p1 | 1 | 4 up | p1: 0–5 |
  | processor-single | c1 c2 p1 | 2 | 5 up | p1: 0–5 |
  | collector-single | c1 p1 p2 | 1 | 5 up | p1: 0–2, p2: 3–5 |
- `scripts/smoke.sh` → PASS: **golden dataset end to end** (sites A/B/C registered, 8 POSTs shuffled, JSON +
  Protobuf, e2 retried with the same eventId) — all 8 documented results exact after ~0.2 s, unknown site 404;
  ClickHouse for A in the window: **raw 6, logical 5** (T07 end to end); load smoke 700/700, oracle exact.
  Also r08-smoke-1 (Protobuf, 50/s, registered sites) 1750/1750 exact; r08-metrics (JSON 100/s) 4500/4500 exact;
  site sample: summary `totalEvents` 463 = distinct stored rows of that site, country views sum = pageViews.
- All 26 dashboard queries evaluated against Prometheus: no errors, data for all except error counters (no errors
  occurred). Grafana provisioned the dashboard in folder "Web Analytics".
- `docker compose stop processor-2` → listener revoked partitions, consumer stopped, Spring graceful shutdown
  complete in ~1 s (exit 143 = SIGTERM), well inside the 60 s grace period.
- `./gradlew clean build integrationTest` → BUILD SUCCESSFUL: unit 194 (contracts 103, collector 40,
  processor 16, analytics 23, load-tests 12), integration 35 (collector 10, processor 12, analytics 13).

### Open items

- S05 2×1 storage file → set as default `STORAGE_COMPOSE_FILE`, rerun golden/T14/T15 on 2×1 (with Sasha).
- 1×2 replication profile (S06) → same include mechanism, own project name.
- Storage metrics targets and Analytics query metrics (Sasha).

## R10 — performance experiments

**Status:** done on 1×1 storage, **one repetition** (user decision).
- Step test: 100, 1000, 2000 and 5000/s measured; 500/s NOT RUN.
- E1–E4 measured with `experiments.sh fast 1` at 1500/s: shared baseline, 15 s + 60 s phases, 11 runs, all oracle
  PASS.
- E3 codec micro-benchmark measured.
- Results, figures and limitations: `docs/results/rinat/README.md`.

### Files

- `load-tests/scripts/run-measured.sh`: one measured run. Lag-0 precondition, setup, samplers (`docker stats`;
  committed lag through the Kafka CLI in an idle sidecar container; Windows host CPU via `host-cpu.ps1`), Gatling,
  drain + oracle, summary. Outage modes (`PROCESSOR_OUTAGE`, `OUTAGE_SERVICES`, `OUTAGE_ACTION`) for E2 backlog
  drain and E6. `RETRIES` for resilience runs. HAProxy access log of outage runs.
- `load-tests/scripts/experiments.sh`: the matrix E1, E2, E2-backlog, E3, E4, E6, E6-collector. Interleaved
  repetitions; the topology is switched with the R08 overlays and `KAFKA_MAX_POLL_RECORDS`; it waits for a stable
  consumer group (6 partitions on the expected number of consumers).
- `RunSummary` (steady-interval client and Prometheus figures, batch distribution, lag trend, CPU/RAM, outage and
  recovery, peak drain rate), `ResultsTable` (docs/04 table + medians), `CodecBenchmark` (E3 supplement).
  `IngestionSimulation` now records the first-request time and its own CPU use.
- `docs/results/rinat/`: environment manifest, step test, E1–E4/E6 results, micro-benchmark, drain evidence from
  `query_log`, NOT RUN list, limitations, and the raw files of all 15 measured runs (Gatling HTML, per-request CSV,
  Prometheus exports, lag, docker stats, oracle, HAProxy access log of the outage runs).

### Findings (details and numbers in docs/results/rinat)

- **E1/E2:** at 1500/s, scaling Collectors or Processors from 1 to 2 gives no throughput gain, because no instance is
  saturated (1 Collector 0.68 core, 1 Processor 0.21 core). The backlog drain rate is ≈ 39 000 rows/s with
  1 Processor and ≈ 59 000 rows/s with 2 (×1.5, from ClickHouse `query_log`). Recovery time is dominated by
  12–15 s of Processor start-up.
- **E3:** same latency and throughput. Protobuf bodies are 45 % smaller, and Collector + HAProxy CPU was ~1/3 lower
  in this single pair of runs.
- **E4:** at 1500/s the actual batch is ~11 records with a limit of either 100 or 1000. With `max.poll.records=1`
  stored throughput collapses to 126/s, lag grows +1377/s and the drain takes 873 s, with no loss (oracle exact).
- **Sustainable up to at least 2000 events/s** (1×1 storage, 2 Collectors + 2 Processors). At 2000/s: 0 % errors,
  client p95 11 ms, committed lag max 111, oracle exact.
- **At 5000/s the load-generating host saturated before the pipeline did.** Gatling used 8.9 cores and the host was
  83 % busy. Windows reported `Address already in use` and connect timeouts on the forwarded port. Only 1150 req/s
  started, and Collectors used 0.84 core each. The pipeline's own limit was not reached on this host.
- Adaptive batching: avg batch 1.2 records at 100/s, 6.5 at 1000/s, 11 at 2000/s; Processors ≤ 0.3 core.
  ClickHouse is the most CPU-intensive service (small parts + merges).
- Codec: Collector decode+validate costs JSON 4.45 µs vs Protobuf 2.51 µs per event (×1.78), and JSON bodies are
  ×1.82 larger. The difference is negligible next to the HTTP/Kafka cost per request.

### Bug found and fixed: the oracle misclassified in-flight events (R09 claim)

At saturation Gatling hit its max duration with requests in flight. Those requests had no recorded outcome, yet some
were in Kafka. The oracle reported them as `unexpected` ("never submitted") and failed the run. They were generated
by the run, so their outcome is unknown. Fix: indexes `< manifest.generated` without an outcome are `unrecorded`,
treated like unknown outcomes (never unexpected). Ids outside the generated range are still unexpected. Unit test
`OracleTest.generatedButUnrecordedEvents_areUnknownNotUnexpected`. Re-evaluating r10-step-5000 gives PASS: missing 0,
unexpected 0, 294 of 187 886 unrecorded events stored, 0 duplicates. The first (FAIL) log is kept with a note.

### Measurement fixes made while running the experiments

- After a Processor restart, Prometheus misses the drain burst: the counters reset and the drain lasts less than two
  scrapes. The drain rate is therefore taken from ClickHouse `system.query_log` (exact INSERT times; on 1×1
  `written_rows` counts each row twice: Distributed + local table). Saved in `docs/results/rinat/drain-from-query-log.txt`.
  "Drain from ready" is not meaningful for backlog runs, because consumption starts before Docker reports the
  container healthy.
- `run-measured.sh` saved the HAProxy access log for every run; it now saves it only for outage runs.

### Harness findings

- The committed-lag sampler must not run the Kafka CLI inside the broker container (its JVM start-up was counted as
  broker CPU). It must not create a container per sample either: `docker run` per sample stalled ingress (p99 at
  100/s went from 15 ms to 530 ms, with spikes aligned to the sample times). Fix: one idle sidecar + `docker exec`.
- The JVM's `getCpuLoad()` is unavailable on this Windows host, so `GetSystemTimes` is sampled instead. The host is
  ≈ 19 % busy with the stack idle (desktop applications); the docker-stats sampler adds ≈ 1 point.

## R11 — failure recovery (E6)

**Status:** measured at 1500/s (fast matrix), except the ClickHouse shard outage, which needs 2×1.

- **All Processors stopped for 30 s:**
  - ingestion unaffected (0 % errors, p95 10 ms);
  - lag max 60 464; no consumption for 46.7 s (30 s stopped + ~16 s start-up);
  - the backlog of ~71 000 rows drained in 1.3 s;
  - no loss and 0 duplicates; oracle exact.
- **collector-1 SIGKILLed for 30 s:**
  - HAProxy returned 2370 × 5xx within 3.5 s after the kill and never retried a POST (retry counter 0 on every logged
    line);
  - without client retries the client recorded 1.46 % unknown outcomes, 6 of them stored, plus 5 physical
    duplicates;
  - with 3 client retries of the same eventId: 0 % errors, all 112 500 events stored exactly once.
- **Finding:** Gatling's HTTP client transparently re-sends a request on a new connection after a connection failure
  ("Retrying with new HTTP/1.1 connection"). That hid ~1050 of HAProxy's 2370 failures in the "no retry" run and
  produced the 5 duplicates. Their two rows have different `received_at` values, so they are two HTTP deliveries; the
  first went to collector-1 before the kill. Logical counts are unaffected.
- **Finding:** HAProxy's stdout access log drops lines under load (~21 %), so totals come from Prometheus.

Earlier evidence of the same semantics from real-infrastructure integration tests:

| Scenario | Evidence |
|---|---|
| ClickHouse unavailable, no commit past a failed batch, recovery (T11) | `ProcessorFailureIT` (R06) |
| Crash after INSERT before commit, replay, duplicates (T12) | `ProcessorFailureIT`: a real child JVM is killed between INSERT and commit. Replay gives raw rows > distinct, logical count unchanged (R06) |
| Invalid record: listener stopped, no skip (T16) | `ProcessorFailureIT` + runbook (R06) |
| Collector loss behind HAProxy, no POST retry, same-eventId client retry (T17/T18) | `HaproxyCollectorIT` (R07) |
| Partition assignment of 2 consumers (T13) | R08 runtime check (p1: 0–2, p2: 3–5) |
| Duplicate retry of one eventId on the full stack (T07) | R08 golden smoke: raw 6 / logical 5, analytics exact |
| Processor outage / Collector crash under load (E6) | measured, see above and docs/results/rinat |
| ClickHouse **shard** outage | NOT RUN: needs the 2×1 storage (S05) |
| Kafka RF 1 / disk failure, retention expiry, coordinator SPOF | Outside the HA promises (docs/05); not tested by design |

## R12 — final checks and documentation

- `scripts/check-config.sh` (new): `docker compose config` for the default stack and all 3 overlays, `haproxy -c` for
  both HAProxy configs, `promtool check config`. Run on 2026-12-10: **all 7 OK**. A deliberately broken HAProxy
  line exits 1.
- README: build/test, config check, storage checks (Sasha's commands), load tests and experiments sections.
  `load-tests/README.md`: measured runs, outage modes, experiment driver, oracle `unrecorded`.
- `.gitignore`: logs under `docs/results/` are kept (experiment evidence).
- `./gradlew build` (all unit tests) after these changes: see "Verification" below.
- **Open (with Sasha):** joint review and merge into `main`; DoD check with the 2×1 / 1×2 storage profiles; ticking
  R01, R05 and R06 items that need her agreement.

### Verification

- `./gradlew build` → BUILD SUCCESSFUL (unit tests of all modules, including `OracleTest` 6/6).
- `scripts/check-config.sh` → 7 × OK.
- Integration tests were not re-run in this step: no application code changed since the R08 full run
  (`clean build integrationTest`, 35 integration tests passed).

## Commits (Rinat)

| Commit | Content |
|---|---|
| `ee78cf7` | R01 Gradle multi-module scaffolding, pinned versions |
| `cd2a446`, `7675214` | R02 event contracts, JSON/Protobuf, validation; review fixes |
| `413631d` | R03 Kafka KRaft broker + topic init |
| `165069d` | R04 Event Collector (202 only after Kafka ACK) |
| `1173d6d` | R05 Event Processor (batch listener, synchronous ClickHouse batch INSERT) |
| `f8631ab` | R06 failure semantics: error handling, health indicators, fault-injection tests |
| `63f4f34` | R07 HAProxy + Collector fault tolerance |
| `6c1e75a` | R09 load generator, manifest, oracle |
| `48b1d99` | merge of `origin/main` (Sasha's storage 1×1, Website/Analytics API, v2 docs) |
| `692bc19` | R08 root Compose, overlays, Prometheus/Grafana, golden smoke |
| `86868d8` | R10 measured-run harness |
| (this commit) | R10/R11 experiment driver, outage modes, oracle fix, step results, R12 config check and docs |

## Individual contribution

Rinat designed and implemented the write path and the experiment tooling:
- the wire contracts: JSON and Protobuf, one validation, Protobuf as the only Kafka value;
- Kafka topic and init;
- the Event Collector: body limit, 202 only after the Kafka ACK, centralised errors, readiness;
- the Event Processor: whole-batch synchronous INSERT, commit only after success, retry without skipping, failure
  semantics and fault-injection tests;
- HAProxy without POST retries;
- the root Compose integration with scaling overlays, Prometheus/Grafana and a dashboard;
- the deterministic load generator with manifest and correctness oracle, the measured-run and experiment harness, and
  the step-test and codec results.

Storage (DDL, ClickHouse/PostgreSQL profiles), the Website/Analytics API and its queries are Sasha's.

## Points for the defence

1. **Encoding.** Two HTTP encodings, one semantics. Both formats map to the same `WebEvent`, are validated by the same
   code, and are always written to Kafka as Protobuf. JSON costs ×1.8 in bytes and ~2 µs more decode per event, which
   is negligible against the network path. So the gain from Protobuf is size, not throughput, at our rates.
2. **At-least-once, end to end.** HTTP 202 means "in Kafka" (`acks=all`, idempotent producer), not "in ClickHouse".
   Offsets are committed only after a successful synchronous whole-batch INSERT. A crash in between causes a replay,
   so raw duplicates are possible, and that is tested with a real JVM kill.
3. **Idempotency without a dedup service.** The client retries with the same `eventId`. Logical identity is
   `(website_id, event_id)`; raw data is append-only. Exact analytics count distinct ids, and the golden smoke proves
   raw 6 / logical 5 with exact analytics. The oracle compares sets, not totals.
4. **Kafka partitions and offsets.** Key `websiteId:visitorId` spreads events over 6 partitions while keeping a
   visitor's order. One consumer group shares the partitions (3 + 3, all 6 on one instance), so scaling Processors is
   bounded by 6. Lag is the backlog measure.
5. **Backpressure and scaling.** Bounded Tomcat threads and Kafka send timeouts give 503 instead of unbounded queues.
   HAProxy does not retry POSTs, so there are no hidden duplicates. Batching adapts to load: 1 record per poll at
   100/s, avg 11 at 2000/s. On one laptop the generator and host networking saturate first (5000/s), so we report
   that bottleneck instead of a fabricated pipeline limit.
