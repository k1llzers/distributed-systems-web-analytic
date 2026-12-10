# Run r10-step-5000

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-step-5000 | 2C+2P, CH 1x1 | json | 5000 | 1138 | 223 | 126657 | 1.01 | 1176 | 81→247 (max 247, 5.6/s) | 3 | 0 | HAProxy 153, coll 84+84, Kafka 89, proc 18+22, CH 256; gen 8.88 cores, host 83% | step test |

Steady interval 2026-12-10T06:40:17.628Z .. 2026-12-10T06:41:02.628Z (45 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-step-5000 |
| topology | 2C+2P, CH 1x1 |
| notes | step test |
| composeFiles | docker compose -p r10-perf |
| maxPollRecords | 1000 |
| gitCommit | 86868d8 |
| format | json |
| steadyStart | 2026-12-10T06:40:17.628Z |
| steadyEnd | 2026-12-10T06:41:02.628Z |
| steadySeconds | 45 |
| offeredPerSec | 5000 |
| startedPerSec | 1150 |
| acceptedPerSec | 1138 |
| errorsPct | 1.01 |
| clientP50Ms | 21 |
| clientP95Ms | 223 |
| clientP99Ms | 126657 |
| clientMaxMs | 138020 |
| runAccepted | 84772 |
| runRejected | 81 |
| runUnknown | 8661 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 8.88 |
| hostCpuPct | 83 |
| collectorAcceptedPerSec | 1159 |
| collectorAcceptedPerSecByInstance | collector-1=587 collector-2=572 |
| collectorHttpP95Ms | 44.5 |
| collectorHttpP99Ms | 117.4 |
| publishP95Ms | 42.8 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 1176 |
| storedPerSecByInstance | processor-1=591 processor-2=585 |
| batchesPerSec | 81.0 |
| batchSizeAvg | 14.5 |
| batchSizeMax | 1000 |
| batchSizeDistribution | <=1:191 2-10:1958 11-50:1349 51-100:106 101-250:33 251-500:8 |
| insertP50Ms | 14.3 |
| insertP95Ms | 57.1 |
| insertP99Ms | 133.7 |
| endToEndP95Ms | 299.6 |
| endToEndP99Ms | 451.9 |
| writeErrors | 0 |
| storedPerSecPeak15s | 2258 |
| lagSteadyFirst | 81 |
| lagSteadyLast | 247 |
| lagSteadyMax | 247 |
| lagSlopePerSec | 5.6 |
| lagSamples | 3 |
| cpu.analytics | 3 |
| cpuMax.analytics | 8 |
| memMiB.analytics | 459 |
| cpu.clickhouse-1 | 256 |
| cpuMax.clickhouse-1 | 352 |
| memMiB.clickhouse-1 | 2184 |
| cpu.collector-1 | 84 |
| cpuMax.collector-1 | 230 |
| memMiB.collector-1 | 610 |
| cpu.collector-2 | 84 |
| cpuMax.collector-2 | 170 |
| memMiB.collector-2 | 619 |
| cpu.grafana | 3 |
| cpuMax.grafana | 15 |
| memMiB.grafana | 104 |
| cpu.haproxy | 153 |
| cpuMax.haproxy | 278 |
| memMiB.haproxy | 55 |
| cpu.kafka | 89 |
| cpuMax.kafka | 274 |
| memMiB.kafka | 1124 |
| cpu.postgres | 2 |
| cpuMax.postgres | 10 |
| memMiB.postgres | 51 |
| cpu.processor-1 | 18 |
| cpuMax.processor-1 | 59 |
| memMiB.processor-1 | 568 |
| cpu.processor-2 | 22 |
| cpuMax.processor-2 | 104 |
| memMiB.processor-2 | 525 |
| cpu.prometheus | 4 |
| cpuMax.prometheus | 18 |
| memMiB.prometheus | 59 |
| cpuContainersTotal | 716 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | false |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
