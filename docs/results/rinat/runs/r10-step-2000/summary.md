# Run r10-step-2000

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-step-2000 | 2C+2P, CH 1x1 | json | 2000 | 1994 | 11 | 21 | 0.00 | 1999 | 84→78 (max 111, 0.1/s) | 3 | 0 | HAProxy 63, coll 70+70, Kafka 61, proc 22+28, CH 237; gen 0.65 cores, host 49% | step test |

Steady interval 2026-12-10T06:38:40.615Z .. 2026-12-10T06:39:25.615Z (45 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-step-2000 |
| topology | 2C+2P, CH 1x1 |
| notes | step test |
| composeFiles | docker compose -p r10-perf |
| maxPollRecords | 1000 |
| gitCommit | 86868d8 |
| format | json |
| steadyStart | 2026-12-10T06:38:40.615Z |
| steadyEnd | 2026-12-10T06:39:25.615Z |
| steadySeconds | 45 |
| offeredPerSec | 2000 |
| startedPerSec | 1994 |
| acceptedPerSec | 1994 |
| errorsPct | 0.00 |
| clientP50Ms | 8 |
| clientP95Ms | 11 |
| clientP99Ms | 21 |
| clientMaxMs | 217 |
| runAccepted | 120000 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.65 |
| hostCpuPct | 49 |
| collectorAcceptedPerSec | 2000 |
| collectorAcceptedPerSecByInstance | collector-1=1000 collector-2=1000 |
| collectorHttpP95Ms | 8.2 |
| collectorHttpP99Ms | 17.7 |
| publishP95Ms | 7.8 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 1999 |
| storedPerSecByInstance | processor-1=1001 processor-2=998 |
| batchesPerSec | 179.5 |
| batchSizeAvg | 11.1 |
| batchSizeMax | 1000 |
| batchSizeDistribution | <=1:750 2-10:3409 11-50:3870 51-100:15 101-250:20 251-500:8 501-750:3 751-1000:1 |
| insertP50Ms | 7.3 |
| insertP95Ms | 17.6 |
| insertP99Ms | 30.9 |
| endToEndP95Ms | 198.2 |
| endToEndP99Ms | 740.0 |
| writeErrors | 0 |
| storedPerSecPeak15s | 2035 |
| lagSteadyFirst | 84 |
| lagSteadyLast | 78 |
| lagSteadyMax | 111 |
| lagSlopePerSec | 0.1 |
| lagSamples | 4 |
| event.loadFinished | +61.3 s |
| cpu.analytics | 2 |
| cpuMax.analytics | 6 |
| memMiB.analytics | 456 |
| cpu.clickhouse-1 | 237 |
| cpuMax.clickhouse-1 | 306 |
| memMiB.clickhouse-1 | 1962 |
| cpu.collector-1 | 70 |
| cpuMax.collector-1 | 109 |
| memMiB.collector-1 | 601 |
| cpu.collector-2 | 70 |
| cpuMax.collector-2 | 90 |
| memMiB.collector-2 | 606 |
| cpu.grafana | 1 |
| cpuMax.grafana | 4 |
| memMiB.grafana | 120 |
| cpu.haproxy | 63 |
| cpuMax.haproxy | 86 |
| memMiB.haproxy | 39 |
| cpu.kafka | 61 |
| cpuMax.kafka | 249 |
| memMiB.kafka | 1111 |
| cpu.postgres | 1 |
| cpuMax.postgres | 4 |
| memMiB.postgres | 51 |
| cpu.processor-1 | 22 |
| cpuMax.processor-1 | 69 |
| memMiB.processor-1 | 566 |
| cpu.processor-2 | 28 |
| cpuMax.processor-2 | 118 |
| memMiB.processor-2 | 523 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 4 |
| memMiB.prometheus | 72 |
| cpuContainersTotal | 555 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
