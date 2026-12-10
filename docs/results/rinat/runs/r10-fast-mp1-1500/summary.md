# Run r10-fast-mp1-1500

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-mp1-1500 | 2C+2P, CH 1x1 | json | 1500 | 1498 | 10 | 11 | 0.00 | 126 | 30180→96092 (max 96092, 1376.8/s) | 873 | 0 | HAProxy 40, coll 46+46, Kafka 37, proc 20+21, CH 227; gen 0.51 cores, host 39% | E4 max.poll.records=1 |

Steady interval 2026-12-10T07:22:25.474Z .. 2026-12-10T07:23:25.474Z (60 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-mp1-1500 |
| topology | 2C+2P, CH 1x1 |
| notes | E4 max.poll.records=1 |
| composeFiles | docker compose -p r10-perf -f compose.yaml |
| maxPollRecords | 1 |
| gitCommit | d212816 |
| format | json |
| steadyStart | 2026-12-10T07:22:25.474Z |
| steadyEnd | 2026-12-10T07:23:25.474Z |
| steadySeconds | 60 |
| offeredPerSec | 1500 |
| startedPerSec | 1498 |
| acceptedPerSec | 1498 |
| errorsPct | 0.00 |
| clientP50Ms | 8 |
| clientP95Ms | 10 |
| clientP99Ms | 11 |
| clientMaxMs | 18 |
| runAccepted | 112500 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.51 |
| hostCpuPct | 39 |
| collectorAcceptedPerSec | 1500 |
| collectorAcceptedPerSecByInstance | collector-1=750 collector-2=750 |
| collectorHttpP95Ms | 7.9 |
| collectorHttpP99Ms | 8.3 |
| publishP95Ms | 7.0 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 126 |
| storedPerSecByInstance | processor-1=63 processor-2=63 |
| batchesPerSec | 126.3 |
| batchSizeAvg | 1.0 |
| batchSizeMax | 1 |
| batchSizeDistribution | <=1:7580 |
| insertP50Ms | 13.4 |
| insertP95Ms | 26.1 |
| insertP99Ms | 42.8 |
| endToEndP95Ms | 30000.0 |
| endToEndP99Ms | 30000.0 |
| writeErrors | 0 |
| storedPerSecPeak15s | 175 |
| lagSteadyFirst | 30180 |
| lagSteadyLast | 96092 |
| lagSteadyMax | 96092 |
| lagSlopePerSec | 1376.8 |
| lagSamples | 5 |
| event.loadFinished | +76.4 s |
| cpu.analytics | 1 |
| cpuMax.analytics | 5 |
| memMiB.analytics | 497 |
| cpu.clickhouse-1 | 227 |
| cpuMax.clickhouse-1 | 294 |
| memMiB.clickhouse-1 | 3066 |
| cpu.collector-1 | 46 |
| cpuMax.collector-1 | 61 |
| memMiB.collector-1 | 540 |
| cpu.collector-2 | 46 |
| cpuMax.collector-2 | 50 |
| memMiB.collector-2 | 553 |
| cpu.grafana | 1 |
| cpuMax.grafana | 3 |
| memMiB.grafana | 122 |
| cpu.haproxy | 40 |
| cpuMax.haproxy | 49 |
| memMiB.haproxy | 35 |
| cpu.kafka | 37 |
| cpuMax.kafka | 213 |
| memMiB.kafka | 1252 |
| cpu.postgres | 1 |
| cpuMax.postgres | 3 |
| memMiB.postgres | 48 |
| cpu.processor-1 | 20 |
| cpuMax.processor-1 | 39 |
| memMiB.processor-1 | 477 |
| cpu.processor-2 | 21 |
| cpuMax.processor-2 | 46 |
| memMiB.processor-2 | 445 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 3 |
| memMiB.prometheus | 47 |
| cpuContainersTotal | 439 |
| drainSeconds | 873 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
