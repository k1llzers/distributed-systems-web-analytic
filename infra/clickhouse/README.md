# ClickHouse single-node storage (S03)

`compose.clickhouse-single.yaml` is a **standalone storage project**, not a root Compose overlay.
It starts only `clickhouse-1` (one shard, one replica, no Keeper) and the one-shot `clickhouse-init`.
Both images are pinned to `clickhouse/clickhouse-server:25.8.33.6`. No DB port is published to the host.
The local `.gitattributes` preserves LF endings for Linux scripts even on Windows checkouts.
Always choose a separate project name with `-p`; a root `.env` COMPOSE_PROJECT_NAME would otherwise
override the file's project name. Project-scoped `clickhouse-single-data` and `clickhouse-single-logs`
volumes must never be attached to another shard count or replicated engine.

## Start, validate, stop (PowerShell, repository root)

```powershell
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single config --quiet
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single up -d --wait --wait-timeout 150 clickhouse-1
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single run --rm clickhouse-init
# Repeat to verify idempotency. Every failure must stop the calling workflow.
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single run --rm clickhouse-init
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single run --rm --entrypoint /bin/bash clickhouse-init /opt/analytics/smoke.sh
docker compose -f compose.clickhouse-single.yaml -p sasha-s03-single down
```

Check `$LASTEXITCODE` after each command; do not proceed after a failed command. Using `run --rm`
waits for init completion and propagates its exit code. Bare `up --wait` is not evidence that a
one-shot job finished. Smoke appends one synthetic website/event UUID per run; it never deletes rows.
`down` retains volumes; do not add `-v`. Use a new project name for a fresh experiment.

## Initialization and access

The official image creates `analytics_bootstrap` with access management, removes `default`, and
restricts bootstrap to loopback using `single/bootstrap.xml`. Its local startup script idempotently
creates the SQL `analytics_init_role` and `analytics_init` user. Startup scripts run on every start
so an intentional init-password change is applied on restart. The bootstrap server listens only on
localhost; the one-shot init polls the final network endpoint with a bounded readiness budget.
The image's initial readiness loop has 30 attempts; each custom client call is capped at 35 seconds.
Init's readiness loop has a 60-second deadline (an in-flight client may finish up to 35 seconds later),
with a one-second retry interval. There is no unconditional fixed startup delay.

Only init gets access management, CREATE DATABASE/TABLE, SELECT/INSERT with grant option, REMOTE
for Distributed DDL, and the two engine grants. Bootstrap and init are administrative identities,
never service credentials. Writer/reader users have default SQL roles:

| Role | Business-table privileges |
|---|---|
| `analytics_writer_role` | INSERT on `analytics.events` and `analytics.events_local` |
| `analytics_reader_role` | SELECT on `analytics.events` and `analytics.events_local` |

No service role gets DDL, access management, grant option, or cross-database data privileges.
The cluster secret authenticates Distributed forwarding and preserves `initial_user`; remote
queries therefore retain writer/reader separation. It is not a shared admin forwarding account.
Normal 1x1 execution may use the local-replica optimization; smoke also forces remote SELECT.

`init.sh` hashes passwords before constructing SQL, validates service identifiers, reapplies service
table privileges/settings and default roles, then rejects schema/engine/cluster drift using
`verify-schema.sql`. It does not migrate incompatible tables or redistribute data. It is designed
for these owned, isolated principals; it is not a general reconciler of manually added role memberships.
Do not run service-credential reconciliation during active ingestion: grants are briefly revoked.

## Environment and Processor handoff

`.env.example` already defines the service pairs; it is unchanged. Defaults below are synthetic
local-only values. Override them in the calling environment or an untracked `.env`; never commit secrets.

| Variable | Default |
|---|---|
| `CLICKHOUSE_WRITER_USER` / `CLICKHOUSE_WRITER_PASSWORD` | `analytics_writer` / `change-me-local` |
| `CLICKHOUSE_READER_USER` / `CLICKHOUSE_READER_PASSWORD` | `analytics_reader` / `change-me-local` |
| `CLICKHOUSE_INIT_PASSWORD` | `change-me-local-init` |
| `CLICKHOUSE_CLUSTER_SECRET` | `change-me-local-cluster` |

The last two are storage-private variables introduced here and do not require a root `.env.example`
edit. Service usernames must match `[a-z][a-z0-9_]{0,62}`, be distinct, and not be reserved admin/default
identities. Keep deployment credentials consistent with storage and rerun init after intentional
service credential changes. Restart ClickHouse after changing init password or cluster secret.

Rinat must attach applications to this storage network (or integrate the service definitions into
the root project), gate startup on successful init, and pass role-specific credentials as
`CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD`. Do not pass admin credentials to applications.

- URL: `jdbc:clickhouse://clickhouse-1:8123/analytics`.
- Table: `analytics.events`; schema and explicit INSERT order are in `schema.sql` and docs/02 section 4.
- JDBC 0.11.3: UUID via `setObject(UUID)`, timestamps via `setObject(Instant.ofEpochMilli(...))`.
- `clickhouse_setting_async_insert=0`, `clickhouse_setting_distributed_foreground_insert=1`,
  `clickhouse_setting_skip_unavailable_shards=0`, `retry=0`, `socket_timeout=30000`,
  `connection_timeout=5000`, statement timeout 30s. Writer constraints enforce 0/1/0 and execution
  maximum 30s; they do not replace the client's network/statement bounds.
- The existing Processor matches these defaults; its configurable timeout can exceed 30s if overridden.
  Rinat must retain a deployment value at or below 30000 ms. No Processor/root file is changed here.

The logical schema is unchanged across planned profiles: monthly event-time partition,
`(website_id,event_time,event_id)` sort key, `cityHash64(toString(website_id))` sharding key.
Single-node persistence is not replication or HA; timeout has an unknown write outcome, and retries
may append duplicates. S04 API, S05 two shards, S06 Keeper/replication are not implemented here.

## Narrow JDBC integration check

`analytics-service/.../ClickHouseStorageIT.java` uses the production configuration, bootstrap, schema,
init and smoke scripts, with disposable Testcontainers storage and a random test-only host port.
It initializes twice, tests exact prepared UUID/UTC-millisecond batch mapping, immediate local
visibility after ACK, effective 0/1/0, forbidden privileges and blocked remote bootstrap access.

```powershell
$env:GRADLE_USER_HOME = 'C:\Users\m2633\.gradle'
.\gradlew.bat test -PanalyticsPostgresIntegration=true --tests 'com.example.webanalytics.analytics.ClickHouseStorageIT' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test --offline '-Dorg.gradle.java.installations.auto-download=false'
```

The existing S02 flag selects integration-tagged tests in this module; despite its historical
Postgres name, the exact class selector above runs only S03. No build-script change is needed.
Use only an already cached Gradle distribution. Stop if the wrapper attempts a download.

Syntax/semantics references: [Distributed engine and cluster secret](https://clickhouse.com/docs/engines/table-engines/special/distributed),
[GRANT and role privileges](https://clickhouse.com/docs/sql-reference/statements/grant),
[CREATE USER and default roles](https://clickhouse.com/docs/sql-reference/statements/create/user).
Pinned-server runtime results, including encountered failures, are recorded in Sasha's implementation notes.
