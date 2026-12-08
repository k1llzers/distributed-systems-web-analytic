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
./gradlew :event-collector:bootRun
```

Local configuration: copy `.env.example` to `.env`. Dependency versions are pinned in
`gradle/libs.versions.toml` (plus the Spring Boot BOM); Docker image tags are pinned in `.env.example`.
