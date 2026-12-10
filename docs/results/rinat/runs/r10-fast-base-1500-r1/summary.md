# Run r10-fast-base-1500-r1

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-base-1500-r1 | 2C+2P, CH 1x1 | json | 1500 | 1498 | 11 | 97 | 0.00 | 1500 | 69→48 (max 69, -0.3/s) | 4 | 0 | HAProxy 55, coll 62+63, Kafka 64, proc 30+30, CH 155; gen 0.48 cores, host 41% | baseline (E1-E4 reference) |

Steady interval 2026-12-10T07:02:53.617Z .. 2026-12-10T07:03:53.617Z (60 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-base-1500-r1 |
| topology | 2C+2P, CH 1x1 |
| notes | baseline (E1-E4 reference) |
| composeFiles | docker compose -p r10-perf -f compose.yaml |
| maxPollRecords | 1000 |
| gitCommit | d212816 |
| format | json |
| steadyStart | 2026-12-10T07:02:53.617Z |
| steadyEnd | 2026-12-10T07:03:53.617Z |
| steadySeconds | 60 |
| offeredPerSec | 1500 |
| startedPerSec | 1498 |
| acceptedPerSec | 1498 |
| errorsPct | 0.00 |
| clientP50Ms | 9 |
| clientP95Ms | 11 |
| clientP99Ms | 97 |
| clientMaxMs | 342 |
| runAccepted | 112470 |
| runRejected | 0 |
| runUnknown | 30 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.48 |
| hostCpuPct | 41 |
| collectorAcceptedPerSec | 1500 |
| collectorAcceptedPerSecByInstance | collector-1=750 collector-2=750 |
| collectorHttpP95Ms | 8.3 |
| collectorHttpP99Ms | 103.5 |
| publishP95Ms | 8.2 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 1500 |
| storedPerSecByInstance | processor-1=753 processor-2=747 |
| batchesPerSec | 139.7 |
| batchSizeAvg | 10.7 |
| batchSizeMax | 670 |
| batchSizeDistribution | <=1:116 2-10:5170 11-50:3040 51-100:11 101-250:16 251-500:22 501-750:8 |
| insertP50Ms | 5.6 |
| insertP95Ms | 10.2 |
| insertP99Ms | 22.5 |
| endToEndP95Ms | 390.3 |
| endToEndP99Ms | 656.4 |
| writeErrors | 0 |
| storedPerSecPeak15s | 1553 |
| lagSteadyFirst | 69 |
| lagSteadyLast | 48 |
| lagSteadyMax | 69 |
| lagSlopePerSec | -0.3 |
| lagSamples | 5 |
| event.loadFinished | +76.0 s |
| cpu.analytics | 2 |
| cpuMax.analytics | 26 |
| memMiB.analytics | 467 |
| cpu.clickhouse-1 | 155 |
| cpuMax.clickhouse-1 | 309 |
| memMiB.clickhouse-1 | 1352 |
| cpu.collector-1 | 62 |
| cpuMax.collector-1 | 105 |
| memMiB.collector-1 | 617 |
| cpu.collector-2 | 63 |
| cpuMax.collector-2 | 103 |
| memMiB.collector-2 | 640 |
| cpu.grafana | 1 |
| cpuMax.grafana | 4 |
| memMiB.grafana | 124 |
| cpu.haproxy | 55 |
| cpuMax.haproxy | 65 |
| memMiB.haproxy | 53 |
| cpu.kafka | 64 |
| cpuMax.kafka | 258 |
| memMiB.kafka | 1047 |
| cpu.postgres | 1 |
| cpuMax.postgres | 3 |
| memMiB.postgres | 48 |
| cpu.processor-1 | 30 |
| cpuMax.processor-1 | 145 |
| memMiB.processor-1 | 511 |
| cpu.processor-2 | 30 |
| cpuMax.processor-2 | 129 |
| memMiB.processor-2 | 491 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 3 |
| memMiB.prometheus | 49 |
| cpuContainersTotal | 465 |
| drainSeconds | 4 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
