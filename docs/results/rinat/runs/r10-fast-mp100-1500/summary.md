# Run r10-fast-mp100-1500

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-mp100-1500 | 2C+2P, CH 1x1 | json | 1500 | 1498 | 10 | 396 | 0.00 | 1498 | 91→83 (max 91, -0.0/s) | 3 | 0 | HAProxy 40, coll 46+46, Kafka 38, proc 27+29, CH 210; gen 0.57 cores, host 40% | E4 max.poll.records=100 |

Steady interval 2026-12-10T07:20:09.197Z .. 2026-12-10T07:21:09.197Z (60 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-mp100-1500 |
| topology | 2C+2P, CH 1x1 |
| notes | E4 max.poll.records=100 |
| composeFiles | docker compose -p r10-perf -f compose.yaml |
| maxPollRecords | 100 |
| gitCommit | d212816 |
| format | json |
| steadyStart | 2026-12-10T07:20:09.197Z |
| steadyEnd | 2026-12-10T07:21:09.197Z |
| steadySeconds | 60 |
| offeredPerSec | 1500 |
| startedPerSec | 1498 |
| acceptedPerSec | 1498 |
| errorsPct | 0.00 |
| clientP50Ms | 8 |
| clientP95Ms | 10 |
| clientP99Ms | 396 |
| clientMaxMs | 941 |
| runAccepted | 112500 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.57 |
| hostCpuPct | 40 |
| collectorAcceptedPerSec | 1500 |
| collectorAcceptedPerSecByInstance | collector-1=750 collector-2=750 |
| collectorHttpP95Ms | 8.3 |
| collectorHttpP99Ms | 32.8 |
| publishP95Ms | 7.9 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 1498 |
| storedPerSecByInstance | processor-1=744 processor-2=754 |
| batchesPerSec | 134.6 |
| batchSizeAvg | 11.1 |
| batchSizeMax | 100 |
| batchSizeDistribution | <=1:47 2-10:3975 11-50:4026 51-100:26 |
| insertP50Ms | 9.4 |
| insertP95Ms | 22.5 |
| insertP99Ms | 41.1 |
| endToEndP95Ms | 78.7 |
| endToEndP99Ms | 316.3 |
| writeErrors | 0 |
| storedPerSecPeak15s | 1572 |
| lagSteadyFirst | 91 |
| lagSteadyLast | 83 |
| lagSteadyMax | 91 |
| lagSlopePerSec | -0.0 |
| lagSamples | 5 |
| event.loadFinished | +76.1 s |
| cpu.analytics | 1 |
| cpuMax.analytics | 4 |
| memMiB.analytics | 497 |
| cpu.clickhouse-1 | 210 |
| cpuMax.clickhouse-1 | 318 |
| memMiB.clickhouse-1 | 3012 |
| cpu.collector-1 | 46 |
| cpuMax.collector-1 | 54 |
| memMiB.collector-1 | 542 |
| cpu.collector-2 | 46 |
| cpuMax.collector-2 | 56 |
| memMiB.collector-2 | 563 |
| cpu.grafana | 1 |
| cpuMax.grafana | 3 |
| memMiB.grafana | 120 |
| cpu.haproxy | 40 |
| cpuMax.haproxy | 49 |
| memMiB.haproxy | 38 |
| cpu.kafka | 38 |
| cpuMax.kafka | 147 |
| memMiB.kafka | 1183 |
| cpu.postgres | 1 |
| cpuMax.postgres | 3 |
| memMiB.postgres | 48 |
| cpu.processor-1 | 27 |
| cpuMax.processor-1 | 83 |
| memMiB.processor-1 | 501 |
| cpu.processor-2 | 29 |
| cpuMax.processor-2 | 78 |
| memMiB.processor-2 | 505 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 3 |
| memMiB.prometheus | 45 |
| cpuContainersTotal | 439 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
