# Run r10-step-100

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-step-100 | 2C+2P, CH 1x1 | json | 100 | 100 | 10 | 12 | 0.00 | 97 | 2→180 (max 180, 4.3/s) | 3 | 0 | HAProxy 6, coll 11+12, Kafka 39, proc 14+11, CH 135; gen 0.19 cores, host 38% | step test |

Steady interval 2026-12-10T00:47:57.840Z .. 2026-12-10T00:48:42.840Z (45 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-step-100 |
| topology | 2C+2P, CH 1x1 |
| notes | step test |
| composeFiles | docker compose -p r10-perf |
| maxPollRecords | 1000 |
| gitCommit | e512517 |
| format | json |
| steadyStart | 2026-12-10T00:47:57.840Z |
| steadyEnd | 2026-12-10T00:48:42.840Z |
| steadySeconds | 45 |
| offeredPerSec | 100 |
| startedPerSec | 100 |
| acceptedPerSec | 100 |
| errorsPct | 0.00 |
| clientP50Ms | 8 |
| clientP95Ms | 10 |
| clientP99Ms | 12 |
| clientMaxMs | 63 |
| runAccepted | 6000 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.19 |
| hostCpuPct | 38 |
| collectorAcceptedPerSec | 100 |
| collectorAcceptedPerSecByInstance | collector-1=50 collector-2=50 |
| collectorHttpP95Ms | 8.2 |
| collectorHttpP99Ms | 8.6 |
| publishP95Ms | 7.0 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 97 |
| storedPerSecByInstance | processor-1=49 processor-2=48 |
| batchesPerSec | 82.7 |
| batchSizeAvg | 1.2 |
| batchSizeMax | 18 |
| batchSizeDistribution | <=1:3086 2-10:637 |
| insertP50Ms | 5.8 |
| insertP95Ms | 11.3 |
| insertP99Ms | 24.2 |
| endToEndP95Ms | 22.1 |
| endToEndP99Ms | 37.7 |
| writeErrors | 0 |
| lagSteadyFirst | 2 |
| lagSteadyLast | 180 |
| lagSteadyMax | 180 |
| lagSlopePerSec | 4.3 |
| lagSamples | 4 |
| cpu.analytics | 1 |
| cpuMax.analytics | 5 |
| memMiB.analytics | 459 |
| cpu.clickhouse-1 | 135 |
| cpuMax.clickhouse-1 | 203 |
| memMiB.clickhouse-1 | 1651 |
| cpu.collector-1 | 11 |
| cpuMax.collector-1 | 26 |
| memMiB.collector-1 | 480 |
| cpu.collector-2 | 12 |
| cpuMax.collector-2 | 25 |
| memMiB.collector-2 | 463 |
| cpu.grafana | 1 |
| cpuMax.grafana | 3 |
| memMiB.grafana | 99 |
| cpu.haproxy | 6 |
| cpuMax.haproxy | 10 |
| memMiB.haproxy | 23 |
| cpu.kafka | 39 |
| cpuMax.kafka | 174 |
| memMiB.kafka | 1007 |
| cpu.postgres | 1 |
| cpuMax.postgres | 5 |
| memMiB.postgres | 52 |
| cpu.processor-1 | 14 |
| cpuMax.processor-1 | 39 |
| memMiB.processor-1 | 490 |
| cpu.processor-2 | 11 |
| cpuMax.processor-2 | 26 |
| memMiB.processor-2 | 552 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 4 |
| memMiB.prometheus | 45 |
| cpuContainersTotal | 233 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
