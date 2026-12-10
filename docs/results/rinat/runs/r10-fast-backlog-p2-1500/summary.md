# Run r10-fast-backlog-p2-1500

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-backlog-p2-1500 | 2C+2P, CH 1x1 | json | 1500 | 1500 | 12 | 530 | 0.00 | - | 12626→30311 (max 30311, 1513.3/s) | 4 | 0 | HAProxy 48, coll 95+50, Kafka 37, proc 0+0, CH 22; gen 1.19 cores, host 34% | E2 backlog drain, 2 Processors |

Steady interval 2026-12-10T07:12:24.366Z .. 2026-12-10T07:12:54.366Z (30 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-backlog-p2-1500 |
| topology | 2C+2P, CH 1x1 |
| notes | E2 backlog drain, 2 Processors |
| composeFiles | docker compose -p r10-perf -f compose.yaml |
| maxPollRecords | 1000 |
| gitCommit | d212816 |
| format | json |
| steadyStart | 2026-12-10T07:12:24.366Z |
| steadyEnd | 2026-12-10T07:12:54.366Z |
| steadySeconds | 30 |
| offeredPerSec | 1500 |
| startedPerSec | 1500 |
| acceptedPerSec | 1500 |
| errorsPct | 0.00 |
| clientP50Ms | 8 |
| clientP95Ms | 12 |
| clientP99Ms | 530 |
| clientMaxMs | 745 |
| runAccepted | 45000 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 1.19 |
| hostCpuPct | 34 |
| collectorAcceptedPerSec | 1521 |
| collectorAcceptedPerSecByInstance | collector-1=750 collector-2=771 |
| collectorHttpP95Ms | 8.1 |
| collectorHttpP99Ms | 9.5 |
| publishP95Ms | 7.3 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | - |
| storedPerSecByInstance | - |
| batchesPerSec | - |
| batchSizeAvg | - |
| batchSizeMax | - |
| batchSizeDistribution | - |
| insertP50Ms | - |
| insertP95Ms | - |
| insertP99Ms | - |
| endToEndP95Ms | - |
| endToEndP99Ms | - |
| writeErrors | - |
| storedPerSecPeak15s | 0 |
| lagSteadyFirst | 12626 |
| lagSteadyLast | 30311 |
| lagSteadyMax | 30311 |
| lagSlopePerSec | 1513.3 |
| lagSamples | 2 |
| event.outageBegin | +-4.6 s |
| event.down | +-3.5 s |
| event.loadFinished | +31.1 s |
| event.restart | +31.2 s |
| event.ready | +46.6 s |
| outageSeconds | 50.1 |
| lagMax | 45000 |
| recoverySeconds | 8 (lag <= 1500, sample resolution ~12 s) |
| cpu.analytics | 1 |
| cpuMax.analytics | 3 |
| memMiB.analytics | 484 |
| cpu.clickhouse-1 | 22 |
| cpuMax.clickhouse-1 | 71 |
| memMiB.clickhouse-1 | 3023 |
| cpu.collector-1 | 95 |
| cpuMax.collector-1 | 429 |
| memMiB.collector-1 | 492 |
| cpu.collector-2 | 50 |
| cpuMax.collector-2 | 131 |
| memMiB.collector-2 | 651 |
| cpu.grafana | 1 |
| cpuMax.grafana | 4 |
| memMiB.grafana | 120 |
| cpu.haproxy | 48 |
| cpuMax.haproxy | 221 |
| memMiB.haproxy | 74 |
| cpu.kafka | 37 |
| cpuMax.kafka | 204 |
| memMiB.kafka | 1187 |
| cpu.postgres | 1 |
| cpuMax.postgres | 3 |
| memMiB.postgres | 47 |
| cpu.processor-1 | 0 |
| cpuMax.processor-1 | 0 |
| memMiB.processor-1 | 0 |
| cpu.processor-2 | 0 |
| cpuMax.processor-2 | 0 |
| memMiB.processor-2 | 0 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 2 |
| memMiB.prometheus | 55 |
| cpuContainersTotal | 255 |
| drainSeconds | 4 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
