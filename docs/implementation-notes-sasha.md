# Implementation notes — Sasha

## S01 — Storage contract and v2 specification extension

Date: 2026-12-09. Status: **DONE for documentation and static verification of the existing code**. Runtime/build/integration checks in this S01 run were **NOT RUN**. S02 and storage infrastructure were not implemented.

Before editing, AGENTS.md, SASHA.md, SPEC.md, docs/01–05, and implementation-notes-rinat.md were read in full. The last file is the correct source for Rinat's work; the incorrect reference in SASHA.md was fixed. Work was limited to the `distributed-systems-web-analytic` repository.

### Repository state and authorization

- Initial `git status --short`: only `?? SASHA.md`. This was an existing untracked user file. The complete S02–S12 plan and sections 2–3 were preserved; only the reference to Rinat's notes and the S01 result/checklist were changed. The file was not staged.
- The initial plain git status command was rejected because of dubious ownership under the sandbox user. Read-only commands used `git -c safe.directory=C:/Users/m2633/IdeaProjects/distributed-systems-web-analytic ...`; global git configuration was not changed.
- The user explicitly requested the S01 shared documentation changes. No separate personal confirmation from Rinat was obtained, and no external messages were sent. The contract was checked against his existing writer/configuration and R01/R05 notes. This does not claim that a joint review took place.

### Version and compatibility review

Sources for pinned versions: `gradle/libs.versions.toml`, root/module build.gradle.kts files, wrapper/daemon properties, `.env.example`, existing code, and test fixtures. Versions were not changed.

| Component | Current version / decision | Actual S01 verification scope |
|---|---|---|
| Java | toolchain/release 21; daemon 21 | Root build and daemon properties agree; the Java writer uses UUID/Instant/JDBC, and Analytics has a JVM entry point |
| Gradle | wrapper 8.14.3 | Consistent with Boot 3.5 support for Gradle 8.x; wrapper execution NOT RUN |
| Kotlin | plugin 2.2.21; analytics-service | JVM toolchain 21 and kotlin-spring plugin; the official KGP matrix includes Gradle 8.14. R01 reports Boot BOM Kotlin 1.9.25, which differs from the plugin; resolved runtime dependencies were not checked again |
| Spring Boot | 3.5.16 | Meets the 3.5.x requirement; Java 21 and Gradle 8.14.x are within supported bounds. Existing MVC/JDBC/Spring Kafka API usage is consistent |
| ClickHouse JDBC | com.clickhouse:clickhouse-jdbc:0.11.3, jdbc-v2 | Preserved; writer UUID/Instant bindings, explicit columns, and properties agree with 02 §4 and ProcessorClickHouseIT |
| ClickHouse server | clickhouse/clickhouse-server:25.8.33.6 | The `.env.example` pin matches the ProcessorClickHouseIT default; schema fixtures match the baseline DDL. New server run NOT RUN |
| Kafka | apache/kafka:3.9.2 | `.env.example`, root Compose, and integration fixtures agree; R01 records client 3.9.2. New broker run NOT RUN |
| PostgreSQL | postgres:17.12-alpine | Image is pinned; the normative UUID/TIMESTAMPTZ schema and Flyway/PostgreSQL dependencies are present in the scaffolding; actual PostgreSQL compatibility/migration verification belongs to S02 |
| Java runtime image | eclipse-temurin:21.0.13_9-jre-noble | Major version matches Java target 21; application container build/run NOT RUN |
| Other images | haproxy:3.2.28-alpine; prom/prometheus:v3.16.0; grafana/grafana:12.4.17 | Pinned without latest; runtime/configuration/smoke checks NOT RUN; these components are outside storage S01 |
| ClickHouse Keeper | Not yet pinned in the root catalog/environment | Infrastructure is absent; agree on an exact compatible tag with Rinat before S06 and test it with server 25.8.33.6. The missing image is not presented as tested |

No static discrepancies were found between the existing writer and the storage contract; there is no basis for changing pins in S01. This is not full runtime certification of the stack. R01 notes report a successful build of all modules; R05 reports tests against real Kafka and two ClickHouse nodes, UUID/UTC millisecond mappings, effective 0/1/0 settings, and 150 unit + 12 integration tests in total. These are **Rinat's earlier results**, not tests rerun by Sasha; local XML reports were not found here.

Official references read during S01: [Boot 3.5 system requirements](https://docs.spring.io/spring-boot/3.5/system-requirements.html) confirm the Java/Gradle bounds; the [Kotlin Gradle compatibility matrix](https://kotlinlang.org/docs/gradle-configure-project.html) covers KGP 2.2.20–2.2.21 / Gradle 8.14. The repository remains the source of exact pins. Before extending Analytics, check the resolved Kotlin stdlib/reflect/jackson-module-kotlin dependencies because the plugin is newer than the BOM recommendation; only Rinat changes the root build.

### Decisions and fixed integration contract

- The normative source for storage integration is 02 §4; SASHA §2 and the existing Processor writer agree with it. Database: `analytics`; cluster: `analytics_cluster`; Distributed table: `analytics.events`; local table: `analytics.events_local`; endpoint: `jdbc:clickhouse://clickhouse-1:8123/analytics`.
- INSERT order is strictly `website_id, event_id, visitor_id, session_id, event_type, page_path, country, device_type, event_time, received_at`. The first four columns are UUID; event_type/country/device_type are LowCardinality(String); page_path is String; the last two are DateTime64(3, 'UTC'). UUIDs use setObject(UUID); timestamps use setObject(Instant.ofEpochMilli(...)).
- Synchronous settings are 0/1/0 for async_insert / distributed_foreground_insert / skip_unavailable_shards. JDBC 0.11.3 properties use the clickhouse_setting_ prefix. retry=0, socket timeout 30000 ms, connection timeout 5000 ms, statement timeout 30s. The listener retries the whole batch without committing on failure or an unknown outcome.
- Identity is `(website_id,event_id)`. Event payload/event_time are immutable; received_at may change between HTTP retries. The HTTP 202 after Kafka ACK and storage-before-offset-commit boundaries are unchanged. There is no physical exactly-once guarantee; replicated block deduplication is not universal event deduplication.
- `analytics_writer`: INSERT on Distributed/local tables; `analytics_reader`: SELECT; a separate init/admin user handles DDL. Grant and remote credential implementation belongs to S03/S06. Root Compose must map role-specific environment variables to each application's CLICKHOUSE_USER/PASSWORD; the current default user does not constitute a completed deployment with service-specific roles.
- Baseline 2×1 uses MergeTree, internal_replication=false, and no Keeper. The local/control 1×1 profile uses MergeTree. The mandatory separate v2 1×2 profile uses ReplicatedMergeTree + one Keeper, internal_replication=true, a shared path/shard, and distinct replica IDs. Use separate project names/fresh volumes; do not migrate existing volumes by changing the engine or shard count.
- Replication in 1×2 is asynchronous. The main experiment uses insert_quorum=0, with effective value verification in S06; quorum=2 is not mandatory. A synchronous ACK does not mean both copies were written. The coordinator and single Keeper are SPOFs; production HA, strong consistency, and zero data loss are not claimed. The 2×2 topology remains a stretch goal and was not created.
- T19–T22/E8 were added for convergence, replica stop/restart, coordinator/Keeper failures, and an oracle check per replica. Baseline T01–T18/DoD were preserved.

Replication semantics were checked against [ClickHouse Replicated engines](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replication) and [Distributed internal_replication](https://clickhouse.com/docs/reference/engines/table-engines/special/distributed). These references do not replace future tests on the pinned server.

### Changed files

- `SPEC.md`: v2 profiles, preserved baseline, ownership, and the recorded R01 Java/Kotlin deviation without rewriting code.
- `docs/02-services-and-storage.md`: exact INSERT/types/bindings/permissions/errors contract and separate 1×2 profile.
- `docs/03-infrastructure.md`: target profiles, startup/volume isolation, role-specific environment mappings, and SPOF failure matrix.
- `docs/04-testing-and-acceptance.md`: additional T19–T22/E8 and v2 DoD; convergence/oracle protocol.
- `docs/05-tradeoffs.md`: clarified baseline ADR-13 and new ADR-19 for the replication experiment.
- `SASHA.md`: correct reference to Rinat's notes and actual S01 checklist/result; untracked state preserved.
- `docs/implementation-notes-sasha.md`: this record.

Root Compose/README/Gradle, event-contracts/Collector/Processor, Rinat's notes, other repositories, and external systems were not changed. No commit or push was made.

### Checks performed during the S01 run

- **PASS:** read-only Get-Content/rg review of all required sources, version pins, writer column order/bindings, application settings, test-only DDL, and integration test assertions.
- **PASS:** automated read-only checks of SQL column/type equality between docs/02 and the test fixture, writer bindings/settings, topology/acceptance markers, local Markdown links, and balanced code fences.
- The first attempt to run the consistency script through `python -` could not start because Python was absent from PATH. The checks were rewritten as native PowerShell assertions and passed; Python was not installed.
- **PASS:** `git -c safe.directory=C:/Users/m2633/IdeaProjects/distributed-systems-web-analytic diff --check`; diff and final status review; only the seven authorized documents changed (five tracked, two untracked).
- **NOT RUN:** Gradle build/unit/integration tests. Changes were documentation-only, and the user requested read-only consistency checks. To recheck the writer, run `.\gradlew.bat :event-processor:test --tests 'com.example.webanalytics.processor.ProcessorWiringTest'` and, with Docker, `.\gradlew.bat :event-processor:integrationTest --tests 'com.example.webanalytics.processor.ProcessorClickHouseIT'`.
- **NOT RUN:** Docker image pulls/builds, Compose startup, PostgreSQL/Flyway, and actual service-role grants. No runtime was created or changed. Current root Compose contains only Kafka/kafka-init; the documentation describes the target system. Exact storage profile verification commands belong to S03/S06 after implementation.
- **NOT RUN:** T19–T22/E8 and replication lag/quorum/convergence/failure tests. The replicated profile does not exist yet; no metrics or results were fabricated.

### Blockers, deviations, risks, and next stage

There are **no blockers to starting S02**: analytics-service scaffolding and PostgreSQL/Flyway dependencies are already present. The next stage is limited to the PostgreSQL migration, Website API create/get, validation/error mapping, and T01/T02/PostgreSQL T10 according to SASHA.md. S02 was not started during this run.

The R01 deviation (Java for ingestion modules instead of Kotlin) was recorded for review as the existing state, not a new S01 code change; observable contracts were not expanded. Resolved Kotlin runtime dependencies still need verification before Analytics testing. Rinat's personal sign-off was not obtained and was not replaced with an invented agreement. Integration items for S03/S06 are production init instead of test fixtures, role grants/environment mappings, and the exact Keeper image pin. These do not block documentation S01 or PostgreSQL S02, but storage runtime readiness cannot yet be claimed.

S01 permits proceeding to S02; readiness of the ClickHouse profiles, end-to-end golden test, and replication demonstration is not yet claimed.
