# Run r10-fast-backlog-p1-1500

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-backlog-p1-1500 | 2C+1P, CH 1x1 | json | 1500 | 1500 | 10 | 374 | 0.00 | - | 13335→30976 (max 30976, 1504.7/s) | 3 | 0 | HAProxy 39, coll 45+49, Kafka 30, proc 0, CH 21; gen 1.01 cores, host 28% | E2 backlog drain, 1 Processor |

Steady interval 2026-12-10T07:18:15.398Z .. 2026-12-10T07:18:45.398Z (30 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-backlog-p1-1500 |
| topology | 2C+1P, CH 1x1 |
| notes | E2 backlog drain, 1 Processor |
| composeFiles | docker compose -p r10-perf -f compose.yaml -f compose.processor-single.yaml |
| maxPollRecords | 1000 |
| gitCommit | d212816 |
| format | json |
| steadyStart | 2026-12-10T07:18:15.398Z |
| steadyEnd | 2026-12-10T07:18:45.398Z |
| steadySeconds | 30 |
| offeredPerSec | 1500 |
| startedPerSec | 1500 |
| acceptedPerSec | 1500 |
| errorsPct | 0.00 |
| clientP50Ms | 8 |
| clientP95Ms | 10 |
| clientP99Ms | 374 |
| clientMaxMs | 661 |
| runAccepted | 45000 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 1.01 |
| hostCpuPct | 28 |
| collectorAcceptedPerSec | 1502 |
| collectorAcceptedPerSecByInstance | collector-1=750 collector-2=751 |
| collectorHttpP95Ms | 7.4 |
| collectorHttpP99Ms | 8.2 |
| publishP95Ms | 6.9 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | - |
| storedPerSecByInstance | - |
| batchesPerSec | - |
| batchSizeAvg | - |
| batchSizeMax | - |
| batchSizeDistribution | - |
| insertP50Ms | - |
| insertP95Ms | - |
| insertP99Ms | - |
| endToEndP95Ms | - |
| endToEndP99Ms | - |
| writeErrors | - |
| storedPerSecPeak15s | 0 |
| lagSteadyFirst | 13335 |
| lagSteadyLast | 30976 |
| lagSteadyMax | 30976 |
| lagSlopePerSec | 1504.7 |
| lagSamples | 2 |
| event.outageBegin | +-4.1 s |
| event.down | +-3.4 s |
| event.loadFinished | +31.0 s |
| event.restart | +31.0 s |
| event.ready | +44.1 s |
| outageSeconds | 47.5 |
| lagMax | 45000 |
| recoverySeconds | 11 (lag <= 1500, sample resolution ~12 s) |
| cpu.analytics | 1 |
| cpuMax.analytics | 3 |
| memMiB.analytics | 497 |
| cpu.clickhouse-1 | 21 |
| cpuMax.clickhouse-1 | 62 |
| memMiB.clickhouse-1 | 2763 |
| cpu.collector-1 | 45 |
| cpuMax.collector-1 | 99 |
| memMiB.collector-1 | 538 |
| cpu.collector-2 | 49 |
| cpuMax.collector-2 | 94 |
| memMiB.collector-2 | 556 |
| cpu.grafana | 1 |
| cpuMax.grafana | 2 |
| memMiB.grafana | 120 |
| cpu.haproxy | 39 |
| cpuMax.haproxy | 99 |
| memMiB.haproxy | 34 |
| cpu.kafka | 30 |
| cpuMax.kafka | 188 |
| memMiB.kafka | 1227 |
| cpu.postgres | 0 |
| cpuMax.postgres | 3 |
| memMiB.postgres | 48 |
| cpu.processor-1 | 0 |
| cpuMax.processor-1 | 0 |
| memMiB.processor-1 | 0 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 2 |
| memMiB.prometheus | 46 |
| cpuContainersTotal | 186 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
