# Run r10-fast-p1-1500-r1

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-p1-1500-r1 | 2C+1P, CH 1x1 | json | 1500 | 1498 | 10 | 377 | 0.00 | 1500 | 14→71 (max 91, 1.3/s) | 5 | 0 | HAProxy 38, coll 45+48, Kafka 40, proc 21, CH 169; gen 0.49 cores, host 33% | E2 1 Processor |

Steady interval 2026-12-10T07:16:29.588Z .. 2026-12-10T07:17:29.588Z (60 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-p1-1500-r1 |
| topology | 2C+1P, CH 1x1 |
| notes | E2 1 Processor |
| composeFiles | docker compose -p r10-perf -f compose.yaml -f compose.processor-single.yaml |
| maxPollRecords | 1000 |
| gitCommit | d212816 |
| format | json |
| steadyStart | 2026-12-10T07:16:29.588Z |
| steadyEnd | 2026-12-10T07:17:29.588Z |
| steadySeconds | 60 |
| offeredPerSec | 1500 |
| startedPerSec | 1498 |
| acceptedPerSec | 1498 |
| errorsPct | 0.00 |
| clientP50Ms | 8 |
| clientP95Ms | 10 |
| clientP99Ms | 377 |
| clientMaxMs | 923 |
| runAccepted | 112500 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.49 |
| hostCpuPct | 33 |
| collectorAcceptedPerSec | 1500 |
| collectorAcceptedPerSecByInstance | collector-1=750 collector-2=750 |
| collectorHttpP95Ms | 8.2 |
| collectorHttpP99Ms | 35.7 |
| publishP95Ms | 7.6 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 1500 |
| storedPerSecByInstance | processor-1=1500 |
| batchesPerSec | 77.7 |
| batchSizeAvg | 19.3 |
| batchSizeMax | 1000 |
| batchSizeDistribution | <=1:37 2-10:271 11-50:4337 51-100:12 101-250:3 501-750:1 751-1000:1 |
| insertP50Ms | 7.0 |
| insertP95Ms | 14.4 |
| insertP99Ms | 32.1 |
| endToEndP95Ms | 54.0 |
| endToEndP99Ms | 162.6 |
| writeErrors | 0 |
| storedPerSecPeak15s | 1561 |
| lagSteadyFirst | 14 |
| lagSteadyLast | 71 |
| lagSteadyMax | 91 |
| lagSlopePerSec | 1.3 |
| lagSamples | 5 |
| event.loadFinished | +76.0 s |
| cpu.analytics | 1 |
| cpuMax.analytics | 4 |
| memMiB.analytics | 487 |
| cpu.clickhouse-1 | 169 |
| cpuMax.clickhouse-1 | 237 |
| memMiB.clickhouse-1 | 2982 |
| cpu.collector-1 | 45 |
| cpuMax.collector-1 | 90 |
| memMiB.collector-1 | 533 |
| cpu.collector-2 | 48 |
| cpuMax.collector-2 | 82 |
| memMiB.collector-2 | 549 |
| cpu.grafana | 1 |
| cpuMax.grafana | 3 |
| memMiB.grafana | 120 |
| cpu.haproxy | 38 |
| cpuMax.haproxy | 65 |
| memMiB.haproxy | 34 |
| cpu.kafka | 40 |
| cpuMax.kafka | 235 |
| memMiB.kafka | 1222 |
| cpu.postgres | 1 |
| cpuMax.postgres | 3 |
| memMiB.postgres | 49 |
| cpu.processor-1 | 21 |
| cpuMax.processor-1 | 79 |
| memMiB.processor-1 | 546 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 2 |
| memMiB.prometheus | 45 |
| cpuContainersTotal | 364 |
| drainSeconds | 5 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
