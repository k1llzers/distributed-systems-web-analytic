# Run r10-step-1000

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-step-1000 | 2C+2P, CH 1x1 | json | 1000 | 998 | 10 | 11 | 0.00 | 1001 | 31→26 (max 32, -0.1/s) | 3 | 0 | HAProxy 29, coll 42+41, Kafka 67, proc 31+29, CH 160; gen 0.39 cores, host 36% | step test |

Steady interval 2026-12-10T06:36:52.323Z .. 2026-12-10T06:37:37.323Z (45 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-step-1000 |
| topology | 2C+2P, CH 1x1 |
| notes | step test |
| composeFiles | docker compose -p r10-perf |
| maxPollRecords | 1000 |
| gitCommit | 86868d8 |
| format | json |
| steadyStart | 2026-12-10T06:36:52.323Z |
| steadyEnd | 2026-12-10T06:37:37.323Z |
| steadySeconds | 45 |
| offeredPerSec | 1000 |
| startedPerSec | 998 |
| acceptedPerSec | 998 |
| errorsPct | 0.00 |
| clientP50Ms | 8 |
| clientP95Ms | 10 |
| clientP99Ms | 11 |
| clientMaxMs | 97 |
| runAccepted | 60000 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.39 |
| hostCpuPct | 36 |
| collectorAcceptedPerSec | 1000 |
| collectorAcceptedPerSecByInstance | collector-1=500 collector-2=500 |
| collectorHttpP95Ms | 8.1 |
| collectorHttpP99Ms | 8.7 |
| publishP95Ms | 7.6 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 1001 |
| storedPerSecByInstance | processor-1=500 processor-2=500 |
| batchesPerSec | 154.0 |
| batchSizeAvg | 6.5 |
| batchSizeMax | 366 |
| batchSizeDistribution | <=1:151 2-10:6344 11-50:437 |
| insertP50Ms | 5.4 |
| insertP95Ms | 8.6 |
| insertP99Ms | 10.7 |
| endToEndP95Ms | 22.1 |
| endToEndP99Ms | 31.4 |
| writeErrors | 0 |
| storedPerSecPeak15s | 1026 |
| lagSteadyFirst | 31 |
| lagSteadyLast | 26 |
| lagSteadyMax | 32 |
| lagSlopePerSec | -0.1 |
| lagSamples | 4 |
| event.loadFinished | +60.9 s |
| cpu.analytics | 1 |
| cpuMax.analytics | 6 |
| memMiB.analytics | 451 |
| cpu.clickhouse-1 | 160 |
| cpuMax.clickhouse-1 | 317 |
| memMiB.clickhouse-1 | 1291 |
| cpu.collector-1 | 42 |
| cpuMax.collector-1 | 101 |
| memMiB.collector-1 | 592 |
| cpu.collector-2 | 41 |
| cpuMax.collector-2 | 84 |
| memMiB.collector-2 | 606 |
| cpu.grafana | 1 |
| cpuMax.grafana | 3 |
| memMiB.grafana | 127 |
| cpu.haproxy | 29 |
| cpuMax.haproxy | 35 |
| memMiB.haproxy | 37 |
| cpu.kafka | 67 |
| cpuMax.kafka | 222 |
| memMiB.kafka | 1086 |
| cpu.postgres | 1 |
| cpuMax.postgres | 3 |
| memMiB.postgres | 50 |
| cpu.processor-1 | 31 |
| cpuMax.processor-1 | 67 |
| memMiB.processor-1 | 538 |
| cpu.processor-2 | 29 |
| cpuMax.processor-2 | 61 |
| memMiB.processor-2 | 499 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 2 |
| memMiB.prometheus | 76 |
| cpuContainersTotal | 401 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
