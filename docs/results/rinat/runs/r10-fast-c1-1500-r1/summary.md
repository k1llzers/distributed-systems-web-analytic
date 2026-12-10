# Run r10-fast-c1-1500-r1

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-c1-1500-r1 | 1C+2P, CH 1x1 | json | 1500 | 1498 | 10 | 11 | 0.00 | 1499 | 70→97 (max 97, 0.2/s) | 3 | 0 | HAProxy 37, coll 68, Kafka 40, proc 24+24, CH 226; gen 0.49 cores, host 38% | E1 1 Collector |

Steady interval 2026-12-10T07:14:15.133Z .. 2026-12-10T07:15:15.133Z (60 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-c1-1500-r1 |
| topology | 1C+2P, CH 1x1 |
| notes | E1 1 Collector |
| composeFiles | docker compose -p r10-perf -f compose.yaml -f compose.collector-single.yaml |
| maxPollRecords | 1000 |
| gitCommit | d212816 |
| format | json |
| steadyStart | 2026-12-10T07:14:15.133Z |
| steadyEnd | 2026-12-10T07:15:15.133Z |
| steadySeconds | 60 |
| offeredPerSec | 1500 |
| startedPerSec | 1498 |
| acceptedPerSec | 1498 |
| errorsPct | 0.00 |
| clientP50Ms | 9 |
| clientP95Ms | 10 |
| clientP99Ms | 11 |
| clientMaxMs | 20 |
| runAccepted | 112500 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.49 |
| hostCpuPct | 38 |
| collectorAcceptedPerSec | 1500 |
| collectorAcceptedPerSecByInstance | collector-1=1500 |
| collectorHttpP95Ms | 7.9 |
| collectorHttpP99Ms | 8.4 |
| publishP95Ms | 7.1 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 1499 |
| storedPerSecByInstance | processor-1=745 processor-2=754 |
| batchesPerSec | 128.6 |
| batchSizeAvg | 11.7 |
| batchSizeMax | 1000 |
| batchSizeDistribution | <=1:29 2-10:2730 11-50:4959 |
| insertP50Ms | 11.6 |
| insertP95Ms | 20.7 |
| insertP99Ms | 35.9 |
| endToEndP95Ms | 49.8 |
| endToEndP99Ms | 64.7 |
| writeErrors | 0 |
| storedPerSecPeak15s | 1536 |
| lagSteadyFirst | 70 |
| lagSteadyLast | 97 |
| lagSteadyMax | 97 |
| lagSlopePerSec | 0.2 |
| lagSamples | 5 |
| event.loadFinished | +76.0 s |
| cpu.analytics | 1 |
| cpuMax.analytics | 4 |
| memMiB.analytics | 485 |
| cpu.clickhouse-1 | 226 |
| cpuMax.clickhouse-1 | 285 |
| memMiB.clickhouse-1 | 2967 |
| cpu.collector-1 | 68 |
| cpuMax.collector-1 | 93 |
| memMiB.collector-1 | 504 |
| cpu.grafana | 1 |
| cpuMax.grafana | 3 |
| memMiB.grafana | 120 |
| cpu.haproxy | 37 |
| cpuMax.haproxy | 44 |
| memMiB.haproxy | 27 |
| cpu.kafka | 40 |
| cpuMax.kafka | 225 |
| memMiB.kafka | 1202 |
| cpu.postgres | 1 |
| cpuMax.postgres | 4 |
| memMiB.postgres | 47 |
| cpu.processor-1 | 24 |
| cpuMax.processor-1 | 70 |
| memMiB.processor-1 | 514 |
| cpu.processor-2 | 24 |
| cpuMax.processor-2 | 52 |
| memMiB.processor-2 | 531 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 3 |
| memMiB.prometheus | 53 |
| cpuContainersTotal | 423 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
