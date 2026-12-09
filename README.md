# Distributed Web Analytics

University prototype: HTTP event ingestion → Kafka → batch INSERT into ClickHouse → analytics REST API.
Specification: [SPEC.md](SPEC.md) and [docs/](docs/).

> Work in progress. Docker Compose startup, smoke and load-test commands are added as they are implemented.

## Modules

Java 21 (Kotlin in `analytics-service`), Spring Boot 3.5, Gradle Kotlin DSL.

| Module | Purpose | Owner |
|---|---|---|
| `event-contracts` | Protobuf schema, JSON DTOs, pure validation/serialization | Rinat |
| `event-collector` | `POST /api/v1/events` → Kafka | Rinat |
| `event-processor` | Kafka → ClickHouse batch INSERT | Rinat |
| `analytics-service` | Website registry (PostgreSQL) and analytics queries (ClickHouse) | Sasha |
| `load-tests` | Gatling Java DSL scenarios and correctness oracle | shared |

## Requirements

- JDK 21 available to Gradle (the build uses a Java 21 toolchain; Gradle itself also runs its daemon on 21,
  see `gradle/gradle-daemon-jvm.properties`).
- Docker (integration tests and local environment).

## Build and test

```bash
./gradlew clean build          # compile all modules + unit tests (no Docker needed)
./gradlew test                 # unit tests only
./gradlew integrationTest      # tests tagged "integration": real Kafka/ClickHouse/PostgreSQL via Docker
./gradlew :event-processor:integrationTest --tests '*KafkaTopicContractIT'   # Kafka topic contract (R03)
./gradlew :event-collector:integrationTest     # Collector against a real broker (T03/T04/T05)
./gradlew :event-processor:integrationTest     # Kafka topic contract + Processor → 2-shard ClickHouse
./gradlew :event-collector:bootRun
```

## Event Collector

`POST /api/v1/events`, one event per request, `Content-Type: application/json` (UTF-8) or
`application/x-protobuf` (serialized `WebEvent`). Body limit 16 KiB, also for chunked requests.
`202 {"eventId":"…","status":"ACCEPTED"}` only after the Kafka ACK; 400 `VALIDATION_ERROR` /
`MALFORMED_BODY`, 413, 415, 503 `KAFKA_UNAVAILABLE` (retry with the same eventId).
Actuator (internal): `/actuator/health/liveness`, `/actuator/health/readiness` (includes a bounded Kafka
metadata check; 503 when Kafka is unreachable), `/actuator/prometheus`.

Running it on the host against the Compose Kafka is not possible (Kafka has no host listener);
the Collector container is added to Compose in R08. Tests cover it with Testcontainers.

## Event Processor

Kafka batch listener (group `web-event-processors-v1`, one listener thread per instance): one poll
(≤ `KAFKA_MAX_POLL_RECORDS`, default 1000) → validate all records → one synchronous JDBC batch INSERT into
`analytics.events` (`async_insert=0`, `distributed_foreground_insert=1`, `skip_unavailable_shards=0`) →
offsets committed synchronously only after the INSERT succeeded. Failed batches are retried as a whole
(fixed 1 s backoff, never skipped). The Processor never creates tables: the ClickHouse schema comes from the
storage init (owned by the analytics/storage part). Actuator readiness includes ClickHouse (`db`).

## Local environment (Docker Compose)

Currently `compose.yaml` contains Kafka only (other services are added as they are implemented).

```bash
docker compose up -d --wait               # single-node KRaft Kafka + one-shot kafka-init
docker compose ps -a                      # kafka: healthy; kafka-init: Exited (0)
docker compose logs kafka-init            # "[kafka-init] OK: web-events.v1 partitions=6 rf=1 ..."
docker compose run --rm kafka-init        # re-check topic settings at any time (idempotent)
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group web-event-processors-v1   # committed lag
docker compose down                       # stop, keep data
docker compose down -v                    # destructive: also deletes Kafka data (test environments only)
```

Note: `up --wait` does not wait for `kafka-init` to finish while no application service depends on it;
check `docker compose ps -a` / logs. In Git Bash on Windows, prefix `docker compose exec ... /opt/...`
commands with `MSYS_NO_PATHCONV=1`.

Kafka topic `web-events.v1`: 6 partitions, replication factor 1, retention 72h, `cleanup.policy=delete`,
automatic topic creation disabled. `kafka-init` creates the topic if missing and fails (without changing
anything) if an existing topic differs. Kafka is reachable only inside the Compose network.

Local configuration: copy `.env.example` to `.env`. Dependency versions are pinned in
`gradle/libs.versions.toml` (plus the Spring Boot BOM); Docker image tags are pinned in `.env.example`.
