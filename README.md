# Distributed Web Analytics

University prototype: HTTP event ingestion → Kafka → batch INSERT into ClickHouse → analytics REST API.
Specification: [SPEC.md](SPEC.md) and [docs/](docs/).

> Work in progress: the default storage is still the 1×1 ClickHouse profile until the 2×1 baseline storage
> (S05) lands; see "Local environment".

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
./gradlew :event-processor:integrationTest     # Kafka topic contract + Processor → 2-shard ClickHouse, failures
./gradlew :event-collector:integrationTest --tests '*HaproxyCollectorIT'      # HAProxy + 2 Collectors (T17/T18)
./gradlew :load-tests:test                     # generator + oracle unit tests
./gradlew :analytics-service:integrationTest   # Website/Analytics API against real PostgreSQL/ClickHouse (storage: Sasha)
scripts/check-config.sh                        # compose config (all overlays), haproxy -c, promtool (Docker, no stack)
```

## Event Collector

`POST /api/v1/events`, one event per request, `Content-Type: application/json` (UTF-8) or
`application/x-protobuf` (serialized `WebEvent`). Body limit 16 KiB, also for chunked requests.
`202 {"eventId":"…","status":"ACCEPTED"}` only after the Kafka ACK; 400 `VALIDATION_ERROR` /
`MALFORMED_BODY`, 413, 415, 503 `KAFKA_UNAVAILABLE` (retry with the same eventId).
Actuator (internal): `/actuator/health/liveness`, `/actuator/health/readiness` (includes a bounded Kafka
metadata check; 503 when Kafka is unreachable), `/actuator/prometheus`.

Running it on the host against the Compose Kafka is not possible (Kafka has no host listener); use the
Compose services `collector-1`/`collector-2` behind HAProxy.

## Event Processor

Kafka batch listener (group `web-event-processors-v1`, one listener thread per instance): one poll
(≤ `KAFKA_MAX_POLL_RECORDS`, default 1000) → validate all records → one synchronous JDBC batch INSERT into
`analytics.events` (`async_insert=0`, `distributed_foreground_insert=1`, `skip_unavailable_shards=0`) →
offsets committed synchronously only after the INSERT succeeded. Failed batches are retried as a whole
(fixed 1 s backoff, never skipped). The Processor never creates tables: the ClickHouse schema comes from the
storage init (owned by the analytics/storage part). Actuator (port 8080, internal only): readiness includes
ClickHouse (`db`) and the listener state (`eventListener`, DOWN after an invalid Kafka record); `/actuator/prometheus`.

## Local environment (Docker Compose)

```bash
cp .env.example .env                      # once; local synthetic credentials only (PostgreSQL needs POSTGRES_PASSWORD)
./gradlew bootJar                         # the images package the Gradle-built jars (infra/docker/app.Dockerfile)
docker compose up -d --build --wait       # everything below; waits for healthchecks and one-shot inits
docker compose ps -a                      # all healthy; kafka-init and clickhouse-init: Exited (0)
scripts/smoke.sh                          # golden dataset end to end + 35 s load smoke with oracle (Git Bash on Windows)
docker compose logs -f processor-1
docker compose down                       # stop, keep data (volumes)
docker compose down -v                    # destructive: deletes Kafka/ClickHouse/PostgreSQL/Prometheus/Grafana data
```

| Service | Instances | Host port (127.0.0.1 only) | Notes |
|---|---|---|---|
| haproxy | 1 | 8080 → 80 | ingest only (`/api/v1/events`); round robin, readiness checks, no POST retries |
| collector-1, collector-2 | 2 | — | same image; readiness = Kafka metadata |
| kafka + kafka-init | 1 + one-shot | — | KRaft single node; init creates/verifies `web-events.v1` (6 partitions, RF 1) |
| processor-1, processor-2 | 2 | — | same image and consumer group (3 partitions each); writer DB user; 60 s stop grace |
| clickhouse-1 + clickhouse-init | 1 + one-shot | — | storage definitions by storage (`compose.clickhouse-single.yaml`, `infra/clickhouse/`) |
| postgres | 1 | — | `infra/postgres/compose.yaml`; Flyway migrations run in Analytics |
| analytics | 1 | 8081 → 8080 | Website + Analytics API; reader DB user |
| prometheus | 1 | 9090 | scrapes all app instances + HAProxy every 5 s |
| grafana | 1 | 3000 | dashboard "Web Analytics pipeline" (login from `.env`) |

Kafka, ClickHouse, PostgreSQL and all Actuator endpoints are reachable only inside the Compose network.
Applications get role-specific database users (`CLICKHOUSE_WRITER_*` for the Processor, `CLICKHOUSE_READER_*`
for Analytics), never admin credentials. Heap per Java service: `APP_HEAP_MAX` (default 512m).

**Scaling overlays** (independent; databases unchanged, HAProxy backends and Prometheus targets follow):

```bash
docker compose -f compose.yaml -f compose.single.yaml up -d --build --wait            # 1 Collector + 1 Processor
docker compose -f compose.yaml -f compose.collector-single.yaml up -d --build --wait  # 1 Collector, 2 Processors
docker compose -f compose.yaml -f compose.processor-single.yaml up -d --build --wait  # 2 Collectors, 1 Processor
docker compose -f compose.yaml up -d --wait                                           # back to 2 + 2
```

Switching overlays on a running project removes/creates only the app instances (and recreates HAProxy /
Prometheus with the matching config); the consumer group rebalances. Use the same `-f` list for `ps`, `logs`,
`down`, or set `COMPOSE_FILE=compose.yaml:compose.single.yaml` (`;` on Windows).

**Storage topology:** `STORAGE_COMPOSE_FILE` (default `compose.clickhouse-single.yaml`, 1×1) selects the storage
definitions included by `compose.yaml`. Never switch an existing project's volumes to another topology: use a
fresh project, e.g. `docker compose -p wa-2x1 ...` with `STORAGE_COMPOSE_FILE=<2×1 file>` once it exists.

**Useful checks**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group web-event-processors-v1   # committed lag + partition owners (T13)
docker compose run --rm kafka-init                                           # re-verify topic settings (idempotent)
load-tests/scripts/wait-for-drain.sh 120                                     # bounded wait for committed lag 0
```

In Git Bash on Windows, prefix `docker compose exec ... /opt/...` with `MSYS_NO_PATHCONV=1` (the scripts do this).

**Troubleshooting:** `up --wait` fails → `docker compose ps -a` and the logs of the unhealthy service. A Processor
that is running but not ready: `docker compose logs processor-1` (ClickHouse unreachable → batches retried
without commit; invalid record → listener stopped, see `docs/implementation-notes-rinat.md` R06 runbook).
`POSTGRES_PASSWORD` missing → copy `.env.example` to `.env`. Images missing jars → `./gradlew bootJar` first.

Kafka topic `web-events.v1`: 6 partitions, replication factor 1, retention 72h, `cleanup.policy=delete`,
automatic topic creation disabled. `kafka-init` creates the topic if missing and fails (without changing
anything) if an existing topic differs.

**Storage checks (owned by storage, see [infra/clickhouse/README.md](infra/clickhouse/README.md) and
`docs/implementation-notes-sasha.md`):** storage-only smoke of the 1×1 profile —
`docker compose -f compose.clickhouse-single.yaml -p <project> run --rm --entrypoint /bin/bash clickhouse-init /opt/analytics/smoke.sh`.
The 2×1 baseline and the 1×2 replication profile with their tests (T14/T15, T19–T22) are added by storage (S05/S06).

## Load tests and experiments

See [load-tests/README.md](load-tests/README.md): run setup, Gatling ingestion scenarios (JSON/Protobuf,
uniform/hot-site, resilience retries), run manifest, the post-run oracle, measured runs and the experiment driver.
Measured results, environment manifest and NOT RUN items: [docs/results/rinat/](docs/results/rinat/README.md).

```bash
load-tests/scripts/smoke-load.sh                                      # 35 s load + oracle on the running stack
PROJECT=web-analytics RATE=1500 load-tests/scripts/experiments.sh e1  # E1 (also e2, e2-backlog, e3, e4, e6, e6-collector)
./gradlew :load-tests:codecBenchmark                                  # E3 codec micro-benchmark, no Docker
```

Run measured experiments one at a time and on an otherwise quiet host (the generator shares the machine; see the
results' limitations). Each run needs ~3.5–4 min (30 s warm-up + 120 s steady + drain + oracle).

Local configuration: copy `.env.example` to `.env`. Dependency versions are pinned in
`gradle/libs.versions.toml` (plus the Spring Boot BOM); Docker image tags are pinned in `.env.example`.
