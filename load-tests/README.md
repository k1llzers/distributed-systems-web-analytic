# load-tests — ingestion load generator and correctness oracle

Gatling Java DSL ingestion workload (docs/04 §2) plus the run manifest and the post-run oracle (docs/04 §3).
All commands run from the repository root. On Windows use Git Bash for the `.sh` scripts.

## One run = three steps

Every run has its own `runId` (`[a-z0-9][a-z0-9-]{0,39}`) and directory `load-tests/build/runs/<runId>/`
(override: `-Ploadtest.runsDir=<path relative to the repo root>`, e.g. `docs/results/rinat/runs`).
A run directory records exactly one simulation; use a new runId for every run.

```bash
# 1. Setup, outside the measured interval: dataset + sites (registers them via the Website API at 127.0.0.1:8081)
./gradlew :load-tests:registerSites -Ploadtest.runId=e1-c2-r1 [-Ploadtest.sites=100 -Ploadtest.distribution=uniform]
#    Collector/Processor-only stacks without Analytics: add -Ploadtest.offline=true (deterministic site ids)

# 2. Load through HAProxy (127.0.0.1:8080): warm-up, then the steady interval, same arrival rate
./gradlew :load-tests:gatlingRun --simulation com.example.webanalytics.loadtest.IngestionSimulation \
    -Ploadtest.runId=e1-c2-r1 -Ploadtest.format=json -Ploadtest.rate=500 \
    -Ploadtest.warmup=PT30S -Ploadtest.steady=PT120S

# 3. After the load stopped: wait for committed group lag 0, export stored events, compare (exit 1 on FAIL)
load-tests/scripts/oracle.sh e1-c2-r1 [drain-deadline-seconds=300]
```

Smoke workload (10 sites, 20 events/s for 5 s + 30 s, then oracle) in one command:
`load-tests/scripts/smoke-load.sh [runId] [rate=20] [format=json]` (`SITES=offline` without Analytics).

## Measured runs (R10 experiments)

`load-tests/scripts/run-measured.sh <runId> <rate> <json|protobuf>` wraps the three steps for one measured run
(docs/04 "Методика"): precondition lag 0, setup, samplers during the run (`docker-stats.csv`, committed group lag
`lag.csv` via the Kafka CLI in an idle sidecar container, `host-cpu.csv` on Windows via `host-cpu.ps1`), Gatling,
drain + oracle, then `:load-tests:runSummary` (steady-interval client and Prometheus figures, CPU/RAM, lag trend →
`summary.md`, `summary.properties`). Env: `COMPOSE`, `TOPOLOGY`, `NOTES`, `WARMUP`, `STEADY`, `CONNECTIONS`,
`DRAIN_DEADLINE`, `RETRIES` (see the script header). Tables over several runs (median of `-rN` repetitions):
`./gradlew :load-tests:resultsTable -Ploadtest.runs='e1-*'`. E3 supplement without Docker:
`./gradlew :load-tests:codecBenchmark`.

Outage runs (`events.csv` with the timestamps, `haproxy.log.gz` with the HAProxy access log of the run; the summary
adds outage length, max committed lag and recovery time):

| Env | Effect |
|---|---|
| `PROCESSOR_OUTAGE=<s>` `OUTAGE_AT=<s>` | take the services down `OUTAGE_AT` s (default 60) after the load started, start them again after `<s>` |
| `PROCESSOR_OUTAGE=backlog` | services down during the whole load and started after it; drain measured from "ready" (Processor capacity) |
| `OUTAGE_SERVICES` | default: all running Processors; e.g. `collector-1` |
| `OUTAGE_ACTION` | `stop` (SIGTERM, graceful; default) or `kill` (SIGKILL, crash) |

The whole matrix E1–E4 / E6 with interleaved repetitions and topology switching (overlays, `max.poll.records`):
`PROJECT=<compose project> RATE=<events/s> load-tests/scripts/experiments.sh <e1|e2|e2-backlog|e3|e4|e6|e6-collector> [reps]`.
Faster variant, about 1 h: `experiments.sh fast [reps=3]` runs everything with a **shared baseline**. The 2C+2P / JSON /
batch-1000 configuration runs once per repetition; each variant changes one parameter against it: Protobuf,
1 Collector, 1 Processor (`reps` each), max.poll.records 100 and 1, backlog drain 2/1 Processors, E6 Processor outage
and Collector crash with and without retries (1 each). Phases are 15 s + 60 s, runs are grouped by topology, and the
results table is written to `<runsDir>/r10-fast-results.md`. Check the plan with `DRY_RUN=1` first.
Results and the environment manifest: `docs/results/rinat/`.

## Parameters (`-Ploadtest.<name>=<value>`)

| Name | Default | Used by | Meaning |
|---|---|---|---|
| `runId` | — (required) | all | run identity; scopes all event ids |
| `seed` | 42 | registerSites | logical dataset; same seed + parameters = same logical events in another run |
| `sites` / `visitorsPerSite` | 100 / 1000 | registerSites | dataset size |
| `distribution` | `uniform` | registerSites | `uniform` or `hot-site` (`hotSiteShare`, default 0.8, of events to site 0) |
| `windowStart` / `window` / `sessionLength` | previous full UTC hour / `PT1H` / `PT30M` | registerSites | event-time window; session = visitor's time bucket |
| `offline` | false | registerSites | no Website API calls, deterministic site ids |
| `analyticsUrl` | `http://127.0.0.1:8081` | registerSites | Website API |
| `baseUrl` | `http://127.0.0.1:8080` | gatlingRun | HAProxy ingress |
| `format` | `json` | gatlingRun | `json` or `protobuf` (same logical events either way) |
| `rate` | 20 | gatlingRun | arrival rate, events (= requests) per second, open model |
| `warmup` / `steady` | `PT30S` / `PT120S` | gatlingRun | phases at the same rate; requests named `event warmup` / `event steady` |
| `connections` | 32 | gatlingRun | shared keep-alive connection pool (same for both formats) |
| `retries` / `retryBackoff` | 0 / `PT1S` | gatlingRun | resilience runs only: retry unknown outcomes (5xx/network) with the same eventId |
| `requestTimeoutMs` | 15000 | gatlingRun | client request timeout (above HAProxy `timeout server 10s`) |
| `heap` | `1g` | gatlingRun | Gatling JVM `-Xmx` |

Event mix (generator defaults, not real statistics): ~90% PAGE_VIEW, 5% CLICK, 1.5% SESSION_START,
1.5% SESSION_END, 2% PURCHASE; 20 page paths; countries UA/PL/DE/US/GB/FR/ZZ; event times spread over the window.

## Run directory (manifest)

| File | Content |
|---|---|
| `dataset.properties`, `sites.csv` | dataset spec and site ids: every event is regenerated from its index |
| `outcomes.csv.gz` | per request: `index,outcome,status,startMs,latencyMs,bytes`; outcome `A` 202, `R` 4xx, `U` unknown (5xx / no response) |
| `manifest.properties` | git commit, format, rates (offered/started/accepted), phases, retries, counts, payload bytes min/avg/max |
| `lag-after-drain.txt`, `stored.tsv.gz`, `oracle-report.json` | written by `oracle.sh` |

The Gatling HTML report is in `load-tests/build/reports/gatling/<simulation>-<timestamp>/`.

## Oracle

`missing = accepted − stored`, `unexpected = stored − submitted` (including a known id under another website;
an event that was generated but has no recorded outcome — in flight when the generator hit its max duration — is
reported as `unrecorded`/`unrecordedStored` and treated like an unknown outcome, never as unexpected),
`physicalDuplicates = raw rows − distinct (website_id, event_id)`. PASS iff missing = 0, unexpected = 0 and no
rejected (4xx) event is stored. Unknown outcomes may be stored or not and are reported, never counted as losses.
`exactMatch` (stored = accepted) is expected for a run without unknown outcomes.

`scripts/export-stored.sh` is a minimal stand-in for the storage DB adapter: it queries the Distributed table
with the read-only user through `docker compose exec clickhouse-1 clickhouse-client` (no host DB port).
Any adapter that writes the same TSV (`website_id<TAB>event_id<TAB>raw_rows`) can replace it:
`./gradlew :load-tests:oracle -Ploadtest.runId=<id> -Ploadtest.stored=<file.tsv[.gz]>`.

Scripts use `docker compose` of the default project; for another project set e.g.
`COMPOSE="docker compose -p <project> -f compose.yaml -f <overlay>"`. Other variables: `KAFKA_SERVICE`,
`KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID`, `CLICKHOUSE_SERVICE`,
`CLICKHOUSE_READER_USER` / `CLICKHOUSE_READER_PASSWORD`.

## Workloads for storage experiments (E5, replication 1×2, E7)

Same generator, only the dataset distribution changes; the ClickHouse topology is the Compose project.
Keep rate, phases, format and seed identical between the compared topologies; one measured run at a time.

```bash
# rate 1000 is only an example: use a rate the topology sustains (E1/E2), the same for all compared runs
# uniform
./gradlew :load-tests:registerSites -Ploadtest.runId=e5-2x1-uniform-1
./gradlew :load-tests:gatlingRun --simulation com.example.webanalytics.loadtest.IngestionSimulation \
    -Ploadtest.runId=e5-2x1-uniform-1 -Ploadtest.rate=1000 -Ploadtest.warmup=PT30S -Ploadtest.steady=PT120S
load-tests/scripts/oracle.sh e5-2x1-uniform-1

# skewed: one site gets 80% of the events
./gradlew :load-tests:registerSites -Ploadtest.runId=e5-2x1-hot-1 -Ploadtest.distribution=hot-site
./gradlew :load-tests:gatlingRun --simulation com.example.webanalytics.loadtest.IngestionSimulation \
    -Ploadtest.runId=e5-2x1-hot-1 -Ploadtest.rate=1000 -Ploadtest.warmup=PT30S -Ploadtest.steady=PT120S
load-tests/scripts/oracle.sh e5-2x1-hot-1
```

For a replicated profile, run the oracle per replica only after replication convergence (export from each
replica's local table with an adapter of your own; the TSV format is the same). For E7, start a load run as above
and run the query workload during its steady interval; the run's `sites.csv` lists registered websites with data.
