# Run r10-fast-e6-collector-noretry-1500

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-e6-collector-noretry-1500 | 2C+2P, CH 1x1 | json | 1500 | 1476 | 39 | 2015 | 1.46 | 1490 | 114→146 (max 146, 0.8/s) | 3 | 0 | HAProxy 40, coll 30+72, Kafka 45, proc 14+15, CH 208; gen 0.76 cores, host 45% | E6 collector-1 killed 30s, no client retry |

Steady interval 2026-12-10T07:08:45.300Z .. 2026-12-10T07:09:45.300Z (60 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-e6-collector-noretry-1500 |
| topology | 2C+2P, CH 1x1 |
| notes | E6 collector-1 killed 30s, no client retry |
| composeFiles | docker compose -p r10-perf -f compose.yaml |
| maxPollRecords | 1000 |
| gitCommit | d212816 |
| format | json |
| steadyStart | 2026-12-10T07:08:45.300Z |
| steadyEnd | 2026-12-10T07:09:45.300Z |
| steadySeconds | 60 |
| offeredPerSec | 1500 |
| startedPerSec | 1498 |
| acceptedPerSec | 1476 |
| errorsPct | 1.46 |
| clientP50Ms | 9 |
| clientP95Ms | 39 |
| clientP99Ms | 2015 |
| clientMaxMs | 4109 |
| runAccepted | 111185 |
| runRejected | 0 |
| runUnknown | 1315 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.76 |
| hostCpuPct | 45 |
| collectorAcceptedPerSec | 1516 |
| collectorAcceptedPerSecByInstance | collector-2=1516 |
| collectorHttpP95Ms | 8.4 |
| collectorHttpP99Ms | 47.6 |
| publishP95Ms | 8.2 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 2370 |
| storedPerSec | 1490 |
| storedPerSecByInstance | processor-1=739 processor-2=751 |
| batchesPerSec | 87.3 |
| batchSizeAvg | 17.1 |
| batchSizeMax | 1000 |
| batchSizeDistribution | <=1:4 2-10:1214 11-50:3962 51-100:52 101-250:4 501-750:2 |
| insertP50Ms | 19.6 |
| insertP95Ms | 36.1 |
| insertP99Ms | 61.5 |
| endToEndP95Ms | 110.9 |
| endToEndP99Ms | 153.3 |
| writeErrors | 0 |
| storedPerSecPeak15s | 1513 |
| lagSteadyFirst | 114 |
| lagSteadyLast | 146 |
| lagSteadyMax | 146 |
| lagSlopePerSec | 0.8 |
| lagSamples | 5 |
| event.outageBegin | +16.2 s |
| event.down | +28.5 s |
| event.restart | +58.6 s |
| event.ready | +75.7 s |
| event.loadFinished | +76.1 s |
| outageSeconds | 47.2 |
| lagMax | 146 |
| recoverySeconds | 7 (lag <= 1500, sample resolution ~12 s) |
| cpu.analytics | 1 |
| cpuMax.analytics | 5 |
| memMiB.analytics | 489 |
| cpu.clickhouse-1 | 208 |
| cpuMax.clickhouse-1 | 309 |
| memMiB.clickhouse-1 | 3118 |
| cpu.collector-1 | 30 |
| cpuMax.collector-1 | 311 |
| memMiB.collector-1 | 305 |
| cpu.collector-2 | 72 |
| cpuMax.collector-2 | 97 |
| memMiB.collector-2 | 650 |
| cpu.grafana | 1 |
| cpuMax.grafana | 3 |
| memMiB.grafana | 101 |
| cpu.haproxy | 40 |
| cpuMax.haproxy | 57 |
| memMiB.haproxy | 64 |
| cpu.kafka | 45 |
| cpuMax.kafka | 215 |
| memMiB.kafka | 1151 |
| cpu.postgres | 1 |
| cpuMax.postgres | 4 |
| memMiB.postgres | 48 |
| cpu.processor-1 | 14 |
| cpuMax.processor-1 | 27 |
| memMiB.processor-1 | 538 |
| cpu.processor-2 | 15 |
| cpuMax.processor-2 | 43 |
| memMiB.processor-2 | 474 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 3 |
| memMiB.prometheus | 48 |
| cpuContainersTotal | 429 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | false |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 5 |
