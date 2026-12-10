# ClickHouse 2x1 storage profile (S05)

`compose.clickhouse-sharded.yaml` is a standalone storage/test project, not an overlay on
root Compose. Use an explicit fresh project name. Never attach 1x1 data volumes or change
shard count on an existing volume. Two project-scoped data volumes and two log volumes are
separate from every `clickhouse-single-*` volume. No DB host ports are published.

Both servers use the same `sharded/cluster.xml`: two weight=1 shards, one replica each,
internal_replication=false, native port 9000, no Keeper or replication. The shared cluster
secret preserves initial_user, so remote forwarding uses that user's INSERT/SELECT grants.
The shared S03 schema.sql, bootstrap.sh and single/bootstrap.xml are intentionally reused.
Database/table/columns/types/partition/sort keys stay identical to S03. Both nodes have local
and Distributed tables; the application coordinator remains clickhouse-1:8123/analytics.

## Start and initialize (PowerShell, repository root)

```powershell
docker compose -f compose.clickhouse-sharded.yaml -p sasha-s05-dev config --quiet
docker compose -f compose.clickhouse-sharded.yaml -p sasha-s05-dev up -d --wait --wait-timeout 150 clickhouse-1 clickhouse-2
docker compose -f compose.clickhouse-sharded.yaml -p sasha-s05-dev run --rm clickhouse-init
docker compose -f compose.clickhouse-sharded.yaml -p sasha-s05-dev run --rm clickhouse-init
```

Check `$LASTEXITCODE` after EACH command and stop on failure. The two healthy dependencies
and authenticated bounded polling precede DDL. Init applies DDL/users/roles/grants and verifies
schema/topology on each node sequentially; any failed call exits nonzero. Partial initialization
is possible, but cannot print the final success message. Correct the cause and rerun before
traffic. This is idempotent initialization, not schema migration or atomic cluster DDL.
Readiness budget is 60 seconds per node with 5-second calls (one call can overrun the deadline);
DDL/role/verification calls have a 35-second process cap. One-second delays are polling intervals.

Credentials and role limits are exactly S03 (see ../README.md). Reconcile grants before ingestion;
init briefly revokes/reapplies service permissions. Synthetic defaults must be overridden outside
version control for a real deployment. Do not give applications init/bootstrap credentials.

## Reproduce T14/T15 with real ClickHouse

```powershell
$env:GRADLE_USER_HOME = 'C:\Users\m2633\.gradle'
.\gradlew.bat test -PanalyticsPostgresIntegration=true --tests 'com.example.webanalytics.analytics.ClickHouseShardingIT' -x :event-contracts:test -x :event-collector:test -x :event-processor:test -x :load-tests:test --offline '-Dorg.gradle.java.installations.auto-download=false'
```

Use only the installed wrapper distribution; stop if it attempts download. Docker is required.
Testcontainers uses fresh disposable storage and random test-only JDBC ports, not Compose data.
The test computes cityHash64 on the pinned server over a stable UUID candidate sequence, then
proves routing with separate events_local reads on BOTH nodes. It checks topology/schema,
0/1/0 settings, positive/negative service privileges, global raw/logical counts and all four
Analytics golden endpoints before/after duplicate replay. It pauses only its own second node,
after proving the target website is there; requires failed synchronous batch INSERT and four
503 responses, always unpauses in finally, polls recovery with a deadline, then replays the
whole batch with NEW event IDs; a separate out-of-window probe establishes routing. Exact
local/global ID sets are checked after replay. Raw counts may increase during a failed attempt.

The same suite also runs a real `apache/kafka:3.9.2` broker and the unchanged production
`EventProcessorApplication` in a separate Spring context. It loads the Processor's actual YAML,
uses the initialized writer credentials, and asserts effective 0/1/0 on its real datasource.
Kafka/Processor first store separate probes and commit a baseline. With shard 2 paused, 12
ACKed records with new IDs (10 unique events) are preloaded into one partition as a mixed-shard
batch. After at least two failed production INSERT attempts, committed offsets must remain at
the baseline and all four target-site API queries must return 503. Recovery only unpauses the
shard: the production error handler must automatically retry, drain and commit to log end on
all six partitions, with exact local/global logical ID sets and correct API results. No manual
INSERT, republish, seek or listener restart is performed after recovery. Partition 0 deliberately
controls the failed poll-batch boundary; other partitions are checked with zero lag too.

All added dependencies are Analytics test-only; Processor source/build/configuration is unchanged.
Because the combined test classpath contains Analytics' Flyway, only the separate Processor test
context disables Flyway. Neither deployed service configuration is changed. JUnit XML includes
offset snapshots, failure counts, exact-ID oracle results, raw rows and physical duplicates.

## Rinat handoff

Integrate these storage definitions into root Compose under the same application network;
do not merge this standalone profile with the single profile. Gate application startup on
`clickhouse-init: service_completed_successfully`. Keep both node health gates and independent
shard volumes. Map writer/reader env pairs to each application's CLICKHOUSE_USER/PASSWORD,
keep JDBC URL `jdbc:clickhouse://clickhouse-1:8123/analytics`, writer timeout <=30000 ms,
async_insert=0, distributed_foreground_insert=1, skip_unavailable_shards=0 and retry=0.
Root Compose/README/.env.example/Gradle and Processor are unchanged here.

The automated real Kafka/Processor T15 above covers the commit/retry/drain boundary independently
of root Compose. Rinat still owns root deployment integration and the assembled HTTP register ->
Collector -> Kafka -> Processor -> Analytics smoke run. The test's accepted input is Kafka ACKs,
not HTTP 202; it does not certify Collector or the deployed multi-service Compose lifecycle.

Stop only your project, preserving all volumes:

```powershell
docker compose -f compose.clickhouse-sharded.yaml -p sasha-s05-dev down
```

No volume deletion/reset or data migration is part of this workflow. Coordinator and each shard
are SPOFs; sharding adds no HA. A timeout can leave an unknown/partial physical outcome. Website
locality can create a hot shard. S06 must use separate fresh 1x2 volumes/configuration and Keeper;
never reuse these data volumes or silently switch MergeTree to ReplicatedMergeTree.

Reference: [official Distributed engine, secret and sharding semantics](https://clickhouse.com/docs/reference/engines/table-engines/special/distributed).
