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
