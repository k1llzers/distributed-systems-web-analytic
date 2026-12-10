# Run r10-fast-e6-collector-retry3-1500

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-e6-collector-retry3-1500 | 2C+2P, CH 1x1 | json | 1500 | 1498 | 18 | 2014 | 0.00 | 1502 | 282→146 (max 282, -2.0/s) | 3 | 0 | HAProxy 53, coll 45+78, Kafka 38, proc 12+13, CH 214; gen 0.73 cores, host 47% | E6 collector-1 killed 30s, 3 client retries |

Steady interval 2026-12-10T07:10:41.431Z .. 2026-12-10T07:11:41.431Z (60 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-e6-collector-retry3-1500 |
| topology | 2C+2P, CH 1x1 |
| notes | E6 collector-1 killed 30s, 3 client retries |
| composeFiles | docker compose -p r10-perf -f compose.yaml |
| maxPollRecords | 1000 |
| gitCommit | d212816 |
| format | json |
| steadyStart | 2026-12-10T07:10:41.431Z |
| steadyEnd | 2026-12-10T07:11:41.431Z |
| steadySeconds | 60 |
| offeredPerSec | 1500 |
| startedPerSec | 1498 |
| acceptedPerSec | 1498 |
| errorsPct | 0.00 |
| clientP50Ms | 9 |
| clientP95Ms | 18 |
| clientP99Ms | 2014 |
| clientMaxMs | 2288 |
| runAccepted | 112500 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.73 |
| hostCpuPct | 47 |
| collectorAcceptedPerSec | 1479 |
| collectorAcceptedPerSecByInstance | collector-2=1479 |
| collectorHttpP95Ms | 8.2 |
| collectorHttpP99Ms | 15.7 |
| publishP95Ms | 7.8 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 4170 |
| storedPerSec | 1502 |
| storedPerSecByInstance | processor-1=752 processor-2=750 |
| batchesPerSec | 80.9 |
| batchSizeAvg | 18.6 |
| batchSizeMax | 584 |
| batchSizeDistribution | <=1:11 2-10:981 11-50:3789 51-100:63 101-250:5 251-500:7 |
| insertP50Ms | 21.0 |
| insertP95Ms | 39.2 |
| insertP99Ms | 62.4 |
| endToEndP95Ms | 126.3 |
| endToEndP99Ms | 333.5 |
| writeErrors | 0 |
| storedPerSecPeak15s | 1686 |
| lagSteadyFirst | 282 |
| lagSteadyLast | 146 |
| lagSteadyMax | 282 |
| lagSlopePerSec | -2.0 |
| lagSamples | 5 |
| event.outageBegin | +15.9 s |
| event.down | +17.0 s |
| event.restart | +47.0 s |
| event.ready | +69.1 s |
| event.loadFinished | +76.2 s |
| outageSeconds | 52.1 |
| lagMax | 282 |
| recoverySeconds | 2 (lag <= 1500, sample resolution ~12 s) |
| cpu.analytics | 1 |
| cpuMax.analytics | 4 |
| memMiB.analytics | 487 |
| cpu.clickhouse-1 | 214 |
| cpuMax.clickhouse-1 | 307 |
| memMiB.clickhouse-1 | 3328 |
| cpu.collector-1 | 45 |
| cpuMax.collector-1 | 272 |
| memMiB.collector-1 | 426 |
| cpu.collector-2 | 78 |
| cpuMax.collector-2 | 158 |
| memMiB.collector-2 | 650 |
| cpu.grafana | 1 |
| cpuMax.grafana | 3 |
| memMiB.grafana | 120 |
| cpu.haproxy | 53 |
| cpuMax.haproxy | 166 |
| memMiB.haproxy | 83 |
| cpu.kafka | 38 |
| cpuMax.kafka | 204 |
| memMiB.kafka | 1159 |
| cpu.postgres | 1 |
| cpuMax.postgres | 4 |
| memMiB.postgres | 48 |
| cpu.processor-1 | 12 |
| cpuMax.processor-1 | 35 |
| memMiB.processor-1 | 543 |
| cpu.processor-2 | 13 |
| cpuMax.processor-2 | 54 |
| memMiB.processor-2 | 482 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 3 |
| memMiB.prometheus | 54 |
| cpuContainersTotal | 457 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
