# Run r10-fast-protobuf-1500-r1

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-protobuf-1500-r1 | 2C+2P, CH 1x1 | protobuf | 1500 | 1498 | 11 | 60 | 0.00 | 1499 | 66→64 (max 66, -0.0/s) | 3 | 0 | HAProxy 37, coll 43+42, Kafka 46, proc 20+19, CH 207; gen 0.48 cores, host 37% | E3 Protobuf |

Steady interval 2026-12-10T07:04:48.931Z .. 2026-12-10T07:05:48.931Z (60 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-protobuf-1500-r1 |
| topology | 2C+2P, CH 1x1 |
| notes | E3 Protobuf |
| composeFiles | docker compose -p r10-perf -f compose.yaml |
| maxPollRecords | 1000 |
| gitCommit | d212816 |
| format | protobuf |
| steadyStart | 2026-12-10T07:04:48.931Z |
| steadyEnd | 2026-12-10T07:05:48.931Z |
| steadySeconds | 60 |
| offeredPerSec | 1500 |
| startedPerSec | 1498 |
| acceptedPerSec | 1498 |
| errorsPct | 0.00 |
| clientP50Ms | 8 |
| clientP95Ms | 11 |
| clientP99Ms | 60 |
| clientMaxMs | 133 |
| runAccepted | 112500 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 180.7 |
| loadGenCores | 0.48 |
| hostCpuPct | 37 |
| collectorAcceptedPerSec | 1499 |
| collectorAcceptedPerSecByInstance | collector-1=749 collector-2=750 |
| collectorHttpP95Ms | 8.3 |
| collectorHttpP99Ms | 57.5 |
| publishP95Ms | 8.0 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 1499 |
| storedPerSecByInstance | processor-1=748 processor-2=751 |
| batchesPerSec | 155.5 |
| batchSizeAvg | 9.6 |
| batchSizeMax | 670 |
| batchSizeDistribution | <=1:99 2-10:5480 11-50:3717 51-100:31 101-250:2 |
| insertP50Ms | 7.5 |
| insertP95Ms | 16.5 |
| insertP99Ms | 38.2 |
| endToEndP95Ms | 59.1 |
| endToEndP99Ms | 109.9 |
| writeErrors | 0 |
| storedPerSecPeak15s | 1503 |
| lagSteadyFirst | 66 |
| lagSteadyLast | 64 |
| lagSteadyMax | 66 |
| lagSlopePerSec | -0.0 |
| lagSamples | 5 |
| event.loadFinished | +76.2 s |
| cpu.analytics | 1 |
| cpuMax.analytics | 7 |
| memMiB.analytics | 472 |
| cpu.clickhouse-1 | 207 |
| cpuMax.clickhouse-1 | 262 |
| memMiB.clickhouse-1 | 2095 |
| cpu.collector-1 | 43 |
| cpuMax.collector-1 | 49 |
| memMiB.collector-1 | 624 |
| cpu.collector-2 | 42 |
| cpuMax.collector-2 | 51 |
| memMiB.collector-2 | 645 |
| cpu.grafana | 1 |
| cpuMax.grafana | 3 |
| memMiB.grafana | 125 |
| cpu.haproxy | 37 |
| cpuMax.haproxy | 47 |
| memMiB.haproxy | 51 |
| cpu.kafka | 46 |
| cpuMax.kafka | 226 |
| memMiB.kafka | 1106 |
| cpu.postgres | 0 |
| cpuMax.postgres | 3 |
| memMiB.postgres | 48 |
| cpu.processor-1 | 20 |
| cpuMax.processor-1 | 62 |
| memMiB.processor-1 | 521 |
| cpu.processor-2 | 19 |
| cpuMax.processor-2 | 85 |
| memMiB.processor-2 | 513 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 3 |
| memMiB.prometheus | 49 |
| cpuContainersTotal | 417 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
