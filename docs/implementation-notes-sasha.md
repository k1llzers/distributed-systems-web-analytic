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

## S02 — PostgreSQL and Website API

Date: 2026-12-09. Status: **implementation and test sources added; runtime validation BLOCKED**.
S02 is not certified DONE: compilation, T01/T02/T10, migrations, and application startup have not
been executed successfully in this run. No test pass count is claimed.

### Starting state and scope

The required AGENTS.md, SASHA.md, SPEC.md, docs/01–05, both implementation notes, the complete
Analytics scaffold/build/configuration, root build/catalog, wrapper configuration, git status,
unstaged diff, and staged diff were reviewed before edits. The first repository commands omitted
the working directory and failed in the workspace root; they were repeated in the correct repository.
Plain git commands encountered the existing ownership restriction; subsequent read-only commands
used the same per-command safe.directory override as S01, without changing global configuration.

Initial repository status was only `?? SASHA.md`; both tracked diffs were empty. Therefore the S01
documents were already present in the baseline for this run, rather than outstanding tracked
changes. The existing untracked SASHA.md was preserved unchanged. Its S02 checkboxes were not edited
because the explicitly authorized paths exclude that file and runtime DoD remains unverified.
The S01 section above was preserved; all new S02 notes are in English.

Only analytics-service/**, infra/postgres/**, and this notes file were changed.
Root Gradle/catalog/Compose/README, normative documents, ingestion modules, Kafka/HAProxy,
Processor/ClickHouse schema/contracts, and external systems were not changed. No commit, push,
PR, deployment, or destructive Docker command was performed. S03/S04 were not implemented.

### Decisions and observable behavior

- Extended the existing Kotlin Spring MVC service using Spring JDBC, existing dependencies, and Flyway;
  no JPA or root build changes were needed. The entry point was preserved.
- POST /api/v1/websites validates before persistence, trims name/domain, lowercases ASCII domain with
  Locale.ROOT, generates a random UUID and injected UTC-clock timestamp truncated to milliseconds,
  and returns 201 with the object and relative Location. GET returns the same object with 200;
  unknown well-formed UUIDs return 404 WEBSITE_NOT_FOUND. Full uppercase UUID input is accepted;
  JSON output is canonical lowercase. Short UUID notation is rejected with 400.
- Name length is measured as 1–120 Unicode code points after trim, consistent with PostgreSQL VARCHAR.
  Invalid Unicode surrogate sequences and NUL are rejected with validation errors because PostgreSQL
  UTF-8 text cannot preserve them; this is an explicit storage representability clarification.
- Domain is 1–253 ASCII characters after trim, with 1–63 character DNS labels, alphanumeric label
  boundaries, and internal hyphens allowed. Reject empty labels, trailing dot, underscores, Unicode
  hostnames (including characters that lowercase into ASCII), IPv4 literals, IPv6 syntax, schemes,
  ports, paths, query, and fragment. No DNS resolution, IDNA conversion, or network lookup is used.
  ASCII punycode labels and single-label hostnames are accepted by the DNS-label contract.
- Migration V1 creates website_id UUID PK, name VARCHAR(120), domain VARCHAR(253), created_at
  TIMESTAMPTZ, the named websites_domain_key UNIQUE constraint, and a lowercase/trim CHECK.
  **Contract discrepancy:** docs/02's illustrative PostgreSQL DDL calls the PK id, while the explicit
  S02 instruction requires website_id. This implementation follows the explicit instruction.
  Normative docs were not changed. A pre-existing manually created id-based table requires an
  explicitly reviewed migration/baseline plan; do not run this V1 over it or edit an applied V1.
- INSERT uses ON CONFLICT ON CONSTRAINT websites_domain_key DO NOTHING; a zero update count becomes
  409 WEBSITE_ALREADY_EXISTS. This PostgreSQL-native unique-conflict arbitration is atomic and avoids
  check-then-insert or error-message parsing. It targets only the domain constraint; PK collisions
  are not mislabeled as duplicate domains. A separate integration test exercises a plain duplicate
  SQL INSERT and checks SQLSTATE 23505, independently of the API conflict clause.
- Central JSON errors always contain code/message/details without SQL, exception messages, submitted
  values, or stack traces. Validation uses 400 VALIDATION_ERROR; broken/missing JSON, duplicate keys,
  or trailing content uses 400 MALFORMED_BODY; unsupported media uses 415; unexpected failures use
  500 INTERNAL_ERROR. Framework 404/405/406 retain HTTP status and use sanitized JSON envelopes
  (NOT_FOUND/METHOD_NOT_ALLOWED/NOT_ACCEPTABLE, consistent with the Collector convention).
  PostgreSQL connection/resource failures, query timeout, and lock acquisition timeout map to
  503 STORAGE_UNAVAILABLE.
- Hikari defaults: pool 10, acquisition 2000 ms, validation 1000 ms, initialization 2000 ms.
  PostgreSQL driver defaults: connect 2 s, socket 5 s, cancellation 1 s; session UTC, statement/lock
  timeout 3000 ms; JdbcTemplate query timeout 3 s. These values are environment-configurable.
  Jackson uses UTC ISO strings. Liveness includes only livenessState; S02 readiness includes
  readinessState and db, with health details hidden. ClickHouse readiness is deferred to S03/S04.
- Flyway stays enabled with zero connection retries. A cold start without PostgreSQL fails startup
  rather than serving without a schema. Runtime database outage is the 503 scenario. Only the
  isolated unavailable-endpoint test disables Flyway to allow its HTTP context to start.
- infra/postgres/compose.yaml supplies the pinned postgres:17.12-alpine service, webanalytics database,
  required environment password, persistent named volume, UTC/timeouts, and bounded authenticated
  SELECT 1 healthcheck. It exposes no host port. Official image initialization creates the database;
  Flyway owns tables, so there is no duplicate schema init script. Rinat must connect this definition
  and Analytics to the root Compose network/dependencies; root integration remains outside S02 scope.

### Files added or updated

- analytics-service/build.gradle.kts: opt-in analyticsPostgresIntegration flag for the existing test
  task; it selects the integration tag and clears the root task's default exclusion only in this
  module. The existing root integrationTest task still uses the same tagged test sources.
- analytics-service/src/main/resources/application.yaml: PostgreSQL/Hikari/JDBC bounds, UTC/strict
  JSON, Flyway settings, and PostgreSQL readiness.
- analytics-service/src/main/resources/db/migration/V1__create_websites.sql: metadata schema.
- analytics-service/src/main/kotlin/com/example/webanalytics/analytics/WebsiteValidation.kt:
  explicit validation/normalization and validation details.
- analytics-service/src/main/kotlin/com/example/webanalytics/analytics/WebsiteRepository.kt:
  Website DTO, prepared JDBC insert/select, domain conflict and missing-site exceptions.
- analytics-service/src/main/kotlin/com/example/webanalytics/analytics/WebsiteController.kt:
  create/get endpoints and injectable UTC Clock.
- analytics-service/src/main/kotlin/com/example/webanalytics/analytics/ApiExceptionHandler.kt:
  centralized sanitized JSON error responses.
- analytics-service/src/test/kotlin/com/example/webanalytics/analytics/WebsiteValidationTest.kt:
  name/hostname boundaries, invalid inputs, locale independence, Unicode, UUID normalization.
- analytics-service/src/test/kotlin/com/example/webanalytics/analytics/WebsiteHttpTest.kt:
  HTTP success/error contracts, strict JSON, validation before persistence, sanitized errors.
- analytics-service/src/test/kotlin/com/example/webanalytics/analytics/WebsitePostgresUnavailableTest.kt:
  real Hikari/driver against a closed local endpoint, GET/POST 503, bounds, readiness/liveness.
- analytics-service/src/test/kotlin/com/example/webanalytics/analytics/WebsitePostgresIT.kt:
  real PostgreSQL Testcontainers, Flyway validation/repeated migrate, T01, 12 simultaneous T02
  requests with case/trim variants and one DB row, direct unique violation, and T10 runtime pause/
  unpause with recovery in finally and bounded readiness polling. Only its own test container is paused.
- infra/postgres/compose.yaml: PostgreSQL-owned deployment asset.
- docs/implementation-notes-sasha.md: this S02 record.

### Commands and actual results

- **PASS:** read-only source/contract/diff review. Initial status: only untracked SASHA.md.
- **BLOCKED / tests NOT RUN:** from the repository root,
  `.\gradlew.bat test --tests 'com.example.webanalytics.analytics.WebsiteValidationTest' --offline`.
  The checked-in wrapper printed `Downloading ... gradle-8.14.3-bin.zip` and failed with
  `java.net.SocketException: Permission denied: getsockopt` before Gradle or tests started.
  The launcher attempted bootstrap despite --offline (which applies to Gradle, not wrapper setup).
  Existing files were visible under the owner's Gradle cache, but the active launcher did not use
  a ready distribution. Per instruction, no wrapper/distribution was downloaded, installed,
  replaced, or retried after this failure; no alternate test runner was used.
- **BLOCKED / integration tests NOT RUN:** `docker info --format '{{.ServerVersion}}'` failed:
  docker_engine named pipe not found. Docker also warned that reading the owner's config.json was
  denied. No Engine-dependent integration test, image pull, or service startup was attempted.
- **EXPECTED configuration rejection:** `docker compose -f infra/postgres/compose.yaml config --quiet`
  initially failed because POSTGRES_PASSWORD was unset, confirming required password interpolation.
- **PASS (exit 0):** the same Compose config command with a temporary process-local
  POSTGRES_PASSWORD=configuration-check-only. The previous environment value was restored in finally.
  Docker emitted config.json access warnings; YAML rendering did not require the Engine.
  This validates Compose syntax/interpolation only, not database health or runtime.
- **PASS:** final PowerShell assertions checked that all changed/untracked S02 paths are inside
  the three authorized areas (excluding the preserved pre-existing SASHA.md), tracked
  `git diff --check`, whitespace in new files, English-only S02 notes, balanced Markdown fences,
  migration PK/TIMESTAMPTZ/UNIQUE markers, and repository constraint arbitration. These are static
  checks and do not establish compilation or PostgreSQL behavior.
- **NOT RUN:** all unit/web tests, real PostgreSQL T01/T02/T10, actual 503/readiness/liveness timing,
  Flyway execution, application startup, full build, and resolved Kotlin runtime dependency graph.
  Cache file inventory is not dependency resolution evidence. Keep the existing pins pending execution.

### Reproduction commands after the environment is repaired

Use the checked-in wrapper from the repository root; do not bootstrap a missing distribution
without the user's authorization. The exclusions isolate this module while retaining the required
workspace `gradlew.bat test` entry point and avoid unrelated modules failing --tests matching.

```powershell
# Narrow validation first, then all S02 unit/web/unavailable-endpoint tests (no Docker).
.\gradlew.bat test --tests 'com.example.webanalytics.analytics.WebsiteValidationTest' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test
.\gradlew.bat test --tests 'com.example.webanalytics.analytics.*Test' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test

# Only with a reachable Docker Engine and an already usable wrapper distribution.
.\gradlew.bat test -PanalyticsPostgresIntegration=true --tests 'com.example.webanalytics.analytics.WebsitePostgresIT' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test

# Optional PostgreSQL asset smoke; set POSTGRES_PASSWORD in the calling environment first.
docker compose -f infra/postgres/compose.yaml -p sasha-postgres config --quiet
docker compose -f infra/postgres/compose.yaml -p sasha-postgres up -d --wait
docker compose -f infra/postgres/compose.yaml -p sasha-postgres exec postgres sh -c 'PGPASSWORD="$POSTGRES_PASSWORD" psql -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT current_database(), current_setting(''TimeZone'')"'
```

The standalone PostgreSQL smoke does not launch Analytics, expose a host port, or apply Flyway.
Application deployment needs Rinat's root Compose integration. Do not use volume deletion/reset
as a substitute for an explicit migration plan.

### Remaining blockers, rollout risks, and S03

The environment blocks compilation and runtime certification. S02 source work can be reviewed,
but its real-PostgreSQL DoD remains pending until the listed tests pass. Cold-start migration needs
reachable PostgreSQL and correct credentials. V1 targets a fresh schema with website_id, not a
previous id-based manually initialized schema. Configurable bounds should be tuned together;
an INSERT timeout can have an unknown outcome, and a retry may subsequently receive 409.
PostgreSQL remains a single node; persistence is not replication or HA.

S03 can start independently on ClickHouse-owned assets, but this record does not claim a completed
S02 acceptance gate, end-to-end readiness, ClickHouse readiness, or any S03/S04 implementation.

### S02 follow-up — integration task configuration

The user reported that -PanalyticsPostgresIntegration=true failed before test execution with
ClassNotFoundException: kotlin.collections.EmptySet at the excludeTags assignment. Replaced the
Kotlin emptySet() value with java.util.HashSet<String>(), preserving the empty exclusion set and
the integration tag selection while using a JDK collection at Gradle execution time. Only the
Analytics module build script and this English-language note were changed in this follow-up;
existing staged and unstaged work was preserved without staging changes.

Validation: git diff --check and source review. Runtime verification remains NOT RUN because the
previous wrapper bootstrap attempt failed and the instruction to stop further Gradle attempts
still applies. The PostgreSQL integration command above remains the reproduction command once
the wrapper and Docker environment are usable. This correction does not claim that T01/T02/T10
have passed and does not change application contracts or database schema.

### S02 follow-up — DSL shadowing correction and successful PostgreSQL run

The user reported that the fully qualified java.util.HashSet expression failed build-script
compilation because Gradle's java DSL property shadowed the package name. Replaced it with
HashSet<String>(), the default-imported JDK collection. The preceding follow-up was not a
verified fix; its runtime NOT RUN status is superseded for the integration suite by this run.

Used the gradle-test-runner skill and the checked-in wrapper from the repository root. Explicitly
selected the existing owner's cache with process-local GRADLE_USER_HOME=C:\Users\m2633\.gradle
and ran with approved host access. The distribution was already present; no wrapper/distribution
download or installation occurred. Docker Engine was reachable: docker info reported 29.10.1.

Actual command:

```powershell
$env:GRADLE_USER_HOME = 'C:\Users\m2633\.gradle'
.\gradlew.bat test -PanalyticsPostgresIntegration=true --tests 'com.example.webanalytics.analytics.WebsitePostgresIT' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test --offline '-Dorg.gradle.java.installations.auto-download=false'
```

**PASS:** BUILD SUCCESSFUL in 1m 9s; the test task executed. The XML report at
analytics-service/build/test-results/test/TEST-com.example.webanalytics.analytics.WebsitePostgresIT.xml
contains 4 tests, 0 failures, 0 errors, 0 skipped: T01 with Flyway/metadata/UTC checks, concurrent
T02 with exactly one row, T10 PostgreSQL outage/503/readiness/recovery, and direct SQLSTATE 23505.
Compilation tasks were UP-TO-DATE; build-script compilation/configuration succeeded and no
ClassNotFoundException or unresolved util reference recurred. git diff --check also passed.

Unit/web tests and unrelated modules were not rerun in this focused follow-up; their older XML
files are not counted as fresh results. Only the Analytics build script and this notes file
were edited; existing staged changes were preserved. Application/API/schema behavior is unchanged
by this correction, and there is no remaining blocker for this targeted integration run.

## S03 — Single-node ClickHouse and INSERT contract

Date: 2026-12-09. Status: **DONE for the isolated 1x1 storage profile and JDBC/storage checks**.
This is not an end-to-end Processor/Kafka/API certification and does not implement S04/S05/S06.

### Starting state, ownership, and preserved changes

Read AGENTS.md, SASHA.md, SPEC.md, docs/01–05, both implementation notes, Processor writer,
properties, application.yaml, complete ClickHouse IT/fixtures, environment/catalog/root Compose,
and existing PostgreSQL storage assets before edits. Initial `git status --short` was only
`?? SASHA.md`; both complete tracked diffs (unstaged and staged) were empty after using the
per-command safe.directory override. S01 documentation and S02 Analytics/PostgreSQL work were
already in the current tracked baseline. They were preserved, including all earlier notes.
The untracked SASHA.md was not changed or staged, including its S03 checkboxes, because it is
outside this request's authorized write paths. No global Git configuration was changed.

S03 adds only the following files and appends this English-language section:

- `compose.clickhouse-single.yaml` — standalone, pinned two-service storage project.
- `infra/clickhouse/single/cluster.xml` — analytics_cluster, one shard/one replica, cluster secret.
- `infra/clickhouse/single/bootstrap.xml` — localhost-only bootstrap identity.
- `infra/clickhouse/bootstrap.sh` — idempotent SQL init-role/user provisioning at image startup.
- `infra/clickhouse/schema.sql` — production-owned DDL matching the Processor contract.
- `infra/clickhouse/init.sh` — bounded readiness, schema and service role/user initialization.
- `infra/clickhouse/verify-schema.sql` — exact columns, topology, engine, partition/sort/sharding checks.
- `infra/clickhouse/smoke.sh` — synthetic INSERT/SELECT/settings and negative privilege checks.
- `infra/clickhouse/README.md` — exact startup/test/teardown commands and Rinat handoff.
- `infra/clickhouse/.gitattributes` — preserves LF for mounted Linux scripts on Windows checkouts.
- `analytics-service/src/test/java/com/example/webanalytics/analytics/ClickHouseStorageIT.java` —
  narrow production-assets integration test; no Analytics API or build-script changes.
- `docs/implementation-notes-sasha.md` — this record.

Root Compose/README/Gradle/catalog/.env.example, normative documents, event-contracts/Collector/
Processor, PostgreSQL, Kafka/HAProxy, and external systems were not changed. No commit, push, PR,
merge, or volume deletion was performed. Existing S01 and S02 changes are baseline work, not S03 edits.

### Topology, schema, access, and compatibility decisions

The file is a standalone storage project, **not an overlay on root compose.yaml**. Always pass
`-f compose.clickhouse-single.yaml -p sasha-s03-single` (or another dedicated project name).
Its only services are clickhouse-1 and one-shot clickhouse-init, both pinned to
clickhouse/clickhouse-server:25.8.33.6. Health dependency gates init; foreground `run --rm`
propagates its completion/failure. Future applications must depend on successful init completion.
Project-scoped clickhouse-single-data and clickhouse-single-logs are separate from every other
topology. No host DB ports, Keeper, ReplicatedMergeTree, second shard, or second replica are added.

Database analytics contains MergeTree events_local and Distributed events, with exactly the ten
columns/types and order from docs/02 section 4: four UUIDs, three LowCardinality(String) columns,
String page_path, and two DateTime64(3, 'UTC') columns. Monthly partition, sorting key
(website_id,event_time,event_id), cluster analytics_cluster and cityHash64(toString(website_id))
remain fixed even for one shard. Production schema.sql is whitespace/comment-normalized equal
to the existing Processor fixture. Verification rejects incompatible existing tables; init does
not migrate them or silently change shard count/engine.

The official image creates analytics_bootstrap and removes default; bootstrap is restricted to
loopback and provisions SQL analytics_init with analytics_init_role. Only administrative identities
receive access management, schema creation, grant authority, and REMOTE/engine permissions for DDL.
The two service roles grant only INSERT (writer) or SELECT (reader) on events/events_local, without
DDL or grant option. A cluster secret preserves initial_user for Distributed forwarding instead of
using an administrative remote service account. Smoke exercises normal local execution and forced
remote SELECT. Writer/reader remain distinct even when Distributed reaches the underlying table.

Passwords use environment interpolation and synthetic defaults consistent with .env.example's
service pairs; no real secrets were committed. Storage-private CLICKHOUSE_INIT_PASSWORD and
CLICKHOUSE_CLUSTER_SECRET defaults are documented locally without editing the root-owned env file.
Service passwords are SHA-256 hashed before SQL construction; service identifiers are validated.
Initialization is intended for these owned principals on isolated storage, not arbitrary existing
role-membership reconciliation. Re-init briefly revokes/reapplies grants; do it before ingestion.

Image bootstrap readiness is capped at 30 attempts. Custom client operations use timeout 35 and
connect/receive/send bounds; init retries authenticated readiness up to a 60-second deadline,
with at most one in-flight 35-second call beyond it. The one-second sleep is a polling interval,
not an unconditional startup delay. Image bootstrap runs on restarts to apply intentional init
password changes. Service credential changes require rerunning init; cluster-secret/init-password
changes require server restart. See infra/clickhouse/README.md for operational details.

The existing real Processor source matches URL jdbc:clickhouse://clickhouse-1:8123/analytics,
table analytics.events, the explicit column order, setObject(UUID), setObject(Instant.ofEpochMilli),
0/1/0 settings, retry=0, 30000 ms socket bound, 5000 ms connect bound, and 30-second statement timeout.
Writer SQL constraints enforce async_insert=0, distributed_foreground_insert=1,
skip_unavailable_shards=0 and execution maximum 30s. Reader forbids shard skipping and has execution
maximum 10s. Client network/statement timeouts are still necessary. Processor's configurable timeout
has no source-level upper validation; Rinat must keep deployment CLICKHOUSE_INSERT_TIMEOUT_MS <=30000.
No unilateral Processor change was made.

### Commands and actual results

All commands below were run from the repository root. Initial sandbox-only `docker info` could not
access the Docker named pipe; approved host access succeeded: **Docker 29.10.1, Compose v5.8.1**.
The pinned image was absent and was pulled explicitly (allowed runtime infrastructure, not Gradle
bootstrap). Reported image digest: sha256:0152dd511befe6a2c2ef53e930726179669b08116da78500b37c51c96ff5ee77.
The owner's existing Gradle 8.14.3 distribution was used; no Gradle/JDK download or installation occurred.

```powershell
docker info --format '{{.ServerVersion}}'
docker compose version
docker pull clickhouse/clickhouse-server:25.8.33.6
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single config --quiet
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single up -d --wait --wait-timeout 150 clickhouse-1
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single run --rm clickhouse-init
# The preceding init was repeated successfully, consecutively and after server restart.
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single run --rm --entrypoint /bin/bash clickhouse-init /opt/analytics/smoke.sh
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single restart clickhouse-1
# Repeated the health wait, init, and smoke commands after restart, using the same volumes.
```

**PASS:** final Compose configuration; actual health wait; two consecutive final init runs;
restart with retained data followed by init/smoke; system.clusters = analytics_cluster/1/1/
clickhouse-1/9000; system.tables = Distributed events and MergeTree events_local with the exact
keys. Writer INSERT and reader SELECT preserve milliseconds; forced remote SELECT succeeds.
Writer SELECT on both event tables, reader INSERT/CREATE TABLE, writer CREATE USER, async_insert=1,
distributed_foreground_insert=0 and reader skip_unavailable_shards=1 are rejected with the expected
ACCESS_DENIED or SETTING_CONSTRAINT_VIOLATION category. Smoke generates a fresh synthetic UUID and
appends one row each run; it does not clean up data.

Early runtime iterations were **FAIL**, not passes: broad admin GRANT ALL required unrelated
Named Collection privileges; Distributed DDL then required REMOTE (the error misleadingly reported
TABLE ENGINE/USAGE); metadata validation initially expected unquoted engine arguments, whereas the
server normalizes them to quoted strings. The final bootstrap uses explicit admin privileges and
REMOTE; metadata validation matches the pinned server. A fresh Testcontainers instance subsequently
passed production bootstrap/init twice, so validation does not rely on partially initialized volumes.

Official references consulted: [Distributed/cluster secret](https://clickhouse.com/docs/engines/table-engines/special/distributed),
[GRANT, roles, engine/source privileges](https://clickhouse.com/docs/sql-reference/statements/grant),
[CREATE USER/default roles](https://clickhouse.com/docs/sql-reference/statements/create/user), and
[the ClickHouse REMOTE error issue](https://github.com/ClickHouse/ClickHouse/issues/64552).
The actual pinned image entrypoint was inspected for local bootstrap and bounded startup behavior.

Using the gradle-test-runner skill and checked-in wrapper, ran exactly:

```powershell
$env:GRADLE_USER_HOME = 'C:\Users\m2633\.gradle'
.\gradlew.bat test -PanalyticsPostgresIntegration=true --tests 'com.example.webanalytics.analytics.ClickHouseStorageIT' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test --offline '-Dorg.gradle.java.installations.auto-download=false'
```

The existing S02 flag enables integration-tagged tests; the exact class selector runs only S03.
No Analytics/root build script was changed. Initial run: 2 tests, 1 failure in the bootstrap-denial
assertion because JDBC authenticates lazily after getConnection. Corrected the test to execute a
query before asserting denial. Final run: **BUILD SUCCESSFUL in 23s; 2 tests, 0 failures, 0 errors,
0 skipped**, confirmed by analytics-service/build/test-results/test/
TEST-com.example.webanalytics.analytics.ClickHouseStorageIT.xml. Prepared batch inserts two rows
with real UUID bindings, epoch zero and a nonzero millisecond event time, a distinct received_at,
escaped/Unicode path and all other columns. Both rows are immediately visible in events_local
after synchronous ACK without polling. The same pinned JDBC connection reports effective 0/1/0;
the smoke/negative-privilege checks and remote bootstrap denial pass on fresh production assets.

**PASS:** native PowerShell static assertions of full Processor-fixture DDL equality, XML parsing,
rendered Compose service count/images/no host ports/health dependency; bash -n for every storage
shell script inside the pinned image; git diff --check; final authorized-path and status review.
Compose rendering inside the sandbox emitted a Docker config.json access warning but exited 0;
runtime commands used host access. No warning was treated as runtime evidence.

Also ran `docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single up -d clickhouse-init`
and polled its container state with a 60-second deadline: **exited/0**; clickhouse-1 was healthy.
Then performed non-destructive teardown:

```powershell
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single down
docker volume inspect sasha-s03-single_clickhouse-single-data sasha-s03-single_clickhouse-single-logs --format '{{.Name}}'
```

Both named volumes were retained. No down -v, prune, reset, or volume removal was used.

### NOT RUN, blockers, risks, and handoff

- **NOT RUN:** full Gradle suite, earlier S02 tests, existing Processor Kafka/two-shard integration
  suite, actual deployed Processor whole-batch/offset behavior, end-to-end ingestion/API golden data,
  outage/load experiments, S04 API, S05 2x1 and S06 replication. They are outside this S03 change;
  the new test validates storage/JDBC bindings rather than launching the real Processor listener.
- **No remaining environment blocker for S03.** Runtime storage/JDBC checks above actually ran.
  Root Compose integration is still a Rinat-owned handoff: put applications on the storage network,
  map writer/reader pairs into each application's CLICKHOUSE_USER/PASSWORD, gate startup on successful
  clickhouse-init, keep the <=30s Processor timeout, and incorporate startup/smoke/teardown commands
  into root README. Root currently starts only Kafka; this task did not alter it.
- Rinat can run the exact focused command above to repeat the S03 acceptance. Running the full real
  Processor integration suite via the workspace-required `gradlew.bat test` entry point needs an
  owner-approved opt-in for that module's integration-tag exclusion; none was added outside scope.
- **Compatibility/rollout risks:** standalone project networking must be integrated explicitly;
  separate topology volumes must remain separate; CREATE IF NOT EXISTS is not migration; changed
  credentials need coordinated restart/init; grant reconciliation belongs before ingestion; local
  defaults are synthetic, not production security. Single coordinator/disk is a SPOF; no replication,
  HA, physical exactly-once or disk-failure protection is claimed. Timeout may leave an unknown
  outcome and retries may append physical duplicates.
- **Ready for S04/S05 development:** the independently validated 1x1 schema, least-privilege service
  access and unchanged endpoint/INSERT contract are available. S04/S05 runtime acceptance and root
  deployment integration remain separate work; no later stage is marked completed here.

## S04 — Analytics REST API

Date: 2026-12-10 (Europe/Kiev). Status: **DONE for S04 implementation and real 1x1 DB/API acceptance**;
the assembled ingestion vertical slice remains NOT RUN pending Rinat's root deployment integration.
Implementation is limited to Analytics and this English-language record; no later stage is included.

### Starting state and preserved ownership

Read AGENTS.md, SASHA.md, SPEC.md, docs/01–05, both implementation notes, the complete Analytics
source/tests/build, S03 assets, Processor INSERT/configuration and integration fixtures before edits.
Initial status was only `?? SASHA.md`; complete unstaged and staged tracked diffs were empty.
S01 contracts, S02 Website API/PostgreSQL/Flyway and S03 storage were already in the tracked baseline.
They are preserved, not counted as new S04 changes. SASHA.md remains untracked and unchanged; its
checkboxes are outside the authorized paths. Git uses a per-command safe.directory override without
changing global configuration. Initial reads accidentally issued from the parent workspace were
repeated in the repository; no files were changed there.

No root build/catalog/Compose/README/.env.example, event-contracts/Collector/Processor, Kafka/HAProxy,
S03 schema/configuration, or other repository was changed. No commit, push, PR, deployment, external
message, destructive Docker command, or volume removal was performed.

### Files and observable behavior

- `analytics-service/src/main/kotlin/com/example/webanalytics/analytics/AnalyticsController.kt`:
  four GET endpoints and exact response DTOs. Validation precedes the mandatory PostgreSQL lookup
  on every request. Unknown sites return 404 even if orphan events exist; registered empty sites
  return zero summary or empty items. All analytics metadata DataAccessExceptions and ClickHouse
  failures map to sanitized 503, while Website API behavior stays unchanged.
- `AnalyticsValidation.kt` in the same package: reuses existing full UUID notation/case handling;
  strict UTC `yyyy-MM-ddTHH:mm:ss[.1-3 digits]Z`, rejects offsets, leap seconds and 24:00;
  from >= epoch, to <= injected clock + 5 minutes, from < to, duration <= 31 days.
  Missing/invalid fields have stable named details; docs/01 does not enumerate analytics-specific
  detail wording, so the existing error envelope/UUID wording is reused and new wording is tested.
  Top-pages defaults to 10, accepts integer 1..100; traffic defaults to hour and allows only hour/day.
- `AnalyticsRepository.kt`: prepared SELECTs against `analytics.events`, binding UUID, Instant,
  Instant and optional integer limit. Granularity is a closed enum of two UTC expressions.
  SQL follows docs/02 exact uniqExact/uniqExactIf definitions, including all-event visitors and
  tuple(visitor_id,session_id) sessions. Site filtering scopes event IDs to logical identity
  (website_id,event_id). Immutable physical duplicates cannot increase logical metrics. No physical
  deduplication, FINAL, pre-aggregation, event-time reordering, or canonical conflicting-payload
  selection is added. Conflicting duplicates remain unsupported by contract.
  Page/country results use views DESC then identifier ASC; traffic uses UTC bucket ASC, only
  nonempty buckets, PAGE_VIEW counts and all-event distinct visitors recomputed per bucket.
  Result counts use getLong/Long throughout; bucket timestamps explicitly convert UTC LocalDateTime.
  The result set is fully consumed and closed before HTTP serialization, preventing late failures
  from producing a partially successful response.
- `ClickHouseReader.kt`: separate, lazy role-specific JDBC datasource encapsulated in a component,
  deliberately not exported as a Spring DataSource bean. PostgreSQL remains Boot's sole primary
  datasource, JdbcTemplate and Flyway owner. No ClickHouse DDL/Flyway/schema initialization occurs.
  CLICKHOUSE_URL/USER/PASSWORD are retained; the default user is now analytics_reader.
  Connect bound 2000 ms, socket bound 15000 ms, retry=0, query setting/JDBC timeout <=10 seconds,
  skip_unavailable_shards=0, timeout/group/result overflow modes=throw, max_result_rows=1000,
  max_rows_to_group_by=100000. The result cap accommodates 745 possible overlapping hourly
  buckets in a 31-day window, 676 country codes, and 100 top pages. Resource overflow fails with
  503 rather than truncating results. Configured query milliseconds must be 1..10000 and are
  rounded up to whole seconds for the pinned JDBC API, never beyond 10 seconds.
- `ApiExceptionHandler.kt`: adds the analytics storage exception to the existing 503 mapping.
- `analytics-service/src/main/resources/application.yaml`: reader default and ownership comment;
  existing PostgreSQL/Hikari/Flyway/readiness settings are preserved. ClickHouse readiness/metrics
  remain an S08 handoff, not added implicitly here.
- `analytics-service/src/test/kotlin/com/example/webanalytics/analytics/AnalyticsValidationTest.kt`,
  `AnalyticsHttpTest.kt`, `AnalyticsRepositoryTest.kt`: validation boundaries, exact JSON/Long counts,
  lookup ordering, early exit, sanitized failures, prepared bindings, sorting templates, reader
  bounds and a late result-set timeout that cannot return a partial list.
- `analytics-service/src/test/java/com/example/webanalytics/analytics/AnalyticsClickHouseIT.java`:
  real PostgreSQL and ClickHouse Testcontainers using the existing production S03 fixture definition,
  bootstrap/init/schema and distinct reader/writer users. No mock JDBC replaces integration coverage.
- `docs/implementation-notes-sasha.md`: this appended record; earlier records are retained.

### Validation commands and actual results

The gradle-test-runner skill was read and applied. Docker Engine 29.10.1 was reachable with approved
host access; the sandbox alone could not access its named pipe. The existing owner's Gradle 8.14.3
distribution was present. Every test used the checked-in wrapper, process-local GRADLE_USER_HOME,
offline dependency resolution and disabled toolchain download. No wrapper/distribution/JDK was
downloaded, installed, or replaced. Integration containers are disposable test fixtures; only their
own containers are paused and always unpaused in finally. Recovery uses bounded Awaitility polling,
without fixed startup/assertion sleeps or operations on existing Compose volumes.

Commands from the repository root:

```powershell
$env:GRADLE_USER_HOME = 'C:\Users\m2633\.gradle'
docker info --format '{{.ServerVersion}}'

# Initial narrow validation: 7 tests PASS; then Analytics*Test: 11 tests PASS.
.\gradlew.bat test --tests 'com.example.webanalytics.analytics.AnalyticsValidationTest' --tests 'com.example.webanalytics.analytics.AnalyticsHttpTest' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test --offline '-Dorg.gradle.java.installations.auto-download=false'
.\gradlew.bat test --tests 'com.example.webanalytics.analytics.Analytics*Test' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test --offline '-Dorg.gradle.java.installations.auto-download=false'

# Analytics unit/web regression, including the existing Website API tests.
.\gradlew.bat test --tests 'com.example.webanalytics.analytics.*Test' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test --offline '-Dorg.gradle.java.installations.auto-download=false'

# The existing S02 flag selects integration-tagged tests in this module only.
.\gradlew.bat test -PanalyticsPostgresIntegration=true --tests 'com.example.webanalytics.analytics.AnalyticsClickHouseIT' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test --offline '-Dorg.gradle.java.installations.auto-download=false'

git -c safe.directory=C:/Users/m2633/IdeaProjects/distributed-systems-web-analytic diff --check
git -c safe.directory=C:/Users/m2633/IdeaProjects/distributed-systems-web-analytic status --short
```

The first integration run was FAIL: 6 tests failed because jdbc-v2 QuerySettings parses
max_execution_time as Integer and rejected the string `10.0` before creating a statement. This
also caused recovery assertions to time out. Corrected the reader setting to integer seconds;
no S03/Processor/schema change was required. Effective-settings assertions explicitly cast server
setting values to JDBC-compatible numeric/string types. The full Analytics unit/web regression
then passed 23 tests. The first corrected integration run passed 7 tests (BUILD SUCCESSFUL in 1m 48s).
Final post-review validation, after explicitly mapping all analytics metadata DataAccessExceptions:

- **PASS: unit/web regression**, BUILD SUCCESSFUL in 36s; 23 tests, 0 failures, 0 errors, 0 skipped.
  XML suites were AnalyticsValidationTest=3, AnalyticsHttpTest=4, AnalyticsRepositoryTest=4,
  WebsiteValidationTest=5, WebsiteHttpTest=6, WebsitePostgresUnavailableTest=1. The unavailable-PG
  fixture emitted a Hikari shutdown executor timeout warning; it did not fail a test or the build.
- **PASS: real PG/ClickHouse integration**, BUILD SUCCESSFUL in 1m 50s; final XML
  `analytics-service/build/test-results/test/TEST-com.example.webanalytics.analytics.AnalyticsClickHouseIT.xml`
  has 7 tests, 0 failures, 0 errors, 0 skipped. T06 matches every docs/04 result (including hour/day,
  top limit and countries); T07 verifies raw rows 6 -> 12 with all logical responses unchanged;
  T08 verifies all endpoints for registered-empty and unknown-with-orphan-events sites; T09 checks
  millisecond lower/upper bounds, midnight/hour/day/partial buckets, non-page-view visitors,
  out-of-order writes, tie ordering and daily distinct recomputation rather than hourly sums.
  Additional checks cover reused event IDs across sites, quote/Unicode paths, session tuple scope,
  sole PostgreSQL datasource/Flyway ownership and effective reader settings. Paused ClickHouse
  produces bounded 503 on all four endpoints (about 60s total for four sequential socket timeouts),
  then recovers; paused PostgreSQL likewise produces 503 and recovers. These are real runtime
  failures, not mocked JDBC. The separate unit test verifies failure after a row was already read.
- **PASS: static/final checks**, git diff --check, explicit whitespace scan of untracked S04 files,
  English-only S04 note verification, byte-line preservation of earlier notes, authorized-path guard,
  full diff/staged-diff review and final git status. Final classification: S01–S03 remain unchanged
  baseline work; pre-existing SASHA.md remains untracked; S04 adds 4 main sources and 4 test sources,
  modifies only the error handler/application.yaml and appends this note (11 S04 files total).
  Compiler deprecation warnings concern the pinned ClickHouse datasource compatibility wrapper and
  Spring's boolean strict-JSON test overload; no dependency/API upgrade was attempted outside scope.

### NOT RUN, remaining handoff, and rollout risks

- NOT RUN: register -> Collector JSON/Protobuf -> Kafka -> real Processor -> ClickHouse -> Analytics
  vertical slice. Root compose.yaml still contains only Kafka/kafka-init and no assembled R05/R08
  application/storage deployment. The S04 DB integration deliberately inserts through the exact
  prepared Processor column/type contract; it is not claimed as ingestion/offset/end-to-end proof.
  Rinat must connect the S02 PostgreSQL and S03 storage definitions/application network, gate on
  successful init, deploy reader credentials for Analytics/writer credentials for Processor, then
  register sites, submit docs/04 events in both formats, wait for committed lag=0 with a deadline,
  and run the four analytics queries against the documented window.
- NOT RUN: full multi-module suite, earlier standalone S03 tests, Processor Kafka/offset tests,
  S05 two-shard unavailable-shard/routing experiments, S06 replication/Keeper, S07 oracle, S08
  dashboards/metrics/readiness, and load tests. These remain separate ownership/stage work.
  Repeat T06–T09 on the actual 2x1 S05 topology; skip_unavailable_shards=0 must remain enforced and
  a required unavailable target shard must produce 503. No 2x1 runtime claim is made from 1x1 tests.
- Rollout: configure CLICKHOUSE_USER/PASSWORD as the reader pair, preserve the S03 logical URL/table,
  and run storage init before application traffic. A prior deployment that relied on default user
  must provide the correct credentials. Query settings round milliseconds up to whole seconds
  due to pinned JDBC 0.11.3. Exact distinct and high-cardinality grouping consume RAM; configured
  limits can intentionally reject expensive queries with 503. There is no HA/failover/global
  snapshot guarantee, and inconsistent payload retries remain unsupported.
- No remaining blocker for S04 1x1 DB/API acceptance. S04 is ready for S05 development, with actual
  two-shard acceptance and Rinat's assembled end-to-end handoff still pending. No later stage is done.
