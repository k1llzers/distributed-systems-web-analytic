# Run r10-fast-e6-processors-1500

| Run | Topology | Format | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend (committed) | Drain s | Missing | CPU % of a core (steady avg) | Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|
| r10-fast-e6-processors-1500 | 2C+2P, CH 1x1 | json | 1500 | 1497 | 10 | 13 | 0.00 | 1462 | 6859→76 (max 60464, 177.4/s) | 3 | 0 | HAProxy 41, coll 46+47, Kafka 40, proc 69+62, CH 61; gen 0.54 cores, host 37% | E6 all Processors stopped 30s at +20s |

Steady interval 2026-12-10T07:06:47.443Z .. 2026-12-10T07:07:47.443Z (60 s). CPU in % of one core (average over the steady interval of docker stats samples), memory = max container usage.

| Key | Value |
|---|---|
| run | r10-fast-e6-processors-1500 |
| topology | 2C+2P, CH 1x1 |
| notes | E6 all Processors stopped 30s at +20s |
| composeFiles | docker compose -p r10-perf -f compose.yaml |
| maxPollRecords | 1000 |
| gitCommit | d212816 |
| format | json |
| steadyStart | 2026-12-10T07:06:47.443Z |
| steadyEnd | 2026-12-10T07:07:47.443Z |
| steadySeconds | 60 |
| offeredPerSec | 1500 |
| startedPerSec | 1497 |
| acceptedPerSec | 1497 |
| errorsPct | 0.00 |
| clientP50Ms | 8 |
| clientP95Ms | 10 |
| clientP99Ms | 13 |
| clientMaxMs | 29 |
| runAccepted | 112500 |
| runRejected | 0 |
| runUnknown | 0 |
| payloadBytesAvg | 329.2 |
| loadGenCores | 0.54 |
| hostCpuPct | 37 |
| collectorAcceptedPerSec | 1500 |
| collectorAcceptedPerSecByInstance | collector-1=750 collector-2=750 |
| collectorHttpP95Ms | 8.1 |
| collectorHttpP99Ms | 9.4 |
| publishP95Ms | 7.4 |
| decodeP95Ms | 1.0 |
| collectorPublishErrors | - |
| haproxy5xx | 0 |
| storedPerSec | 1462 |
| storedPerSecByInstance | processor-1=727 processor-2=735 |
| batchesPerSec | 16.9 |
| batchSizeAvg | 86.7 |
| batchSizeMax | 1000 |
| batchSizeDistribution | <=1:2 2-10:470 11-50:459 51-100:1 251-500:1 501-750:1 751-1000:76 |
| insertP50Ms | 9.1 |
| insertP95Ms | 23.5 |
| insertP99Ms | 46.8 |
| endToEndP95Ms | 30000.0 |
| endToEndP99Ms | 30000.0 |
| writeErrors | 0 |
| storedPerSecPeak15s | 1580 |
| lagSteadyFirst | 6859 |
| lagSteadyLast | 76 |
| lagSteadyMax | 60464 |
| lagSlopePerSec | 177.4 |
| lagSamples | 5 |
| event.outageBegin | +16.5 s |
| event.down | +17.6 s |
| event.restart | +47.7 s |
| event.ready | +64.3 s |
| event.loadFinished | +76.0 s |
| outageSeconds | 46.7 |
| lagMax | 60464 |
| recoverySeconds | 3 (lag <= 1500, sample resolution ~12 s) |
| cpu.analytics | 1 |
| cpuMax.analytics | 5 |
| memMiB.analytics | 487 |
| cpu.clickhouse-1 | 61 |
| cpuMax.clickhouse-1 | 239 |
| memMiB.clickhouse-1 | 2398 |
| cpu.collector-1 | 46 |
| cpuMax.collector-1 | 63 |
| memMiB.collector-1 | 627 |
| cpu.collector-2 | 47 |
| cpuMax.collector-2 | 66 |
| memMiB.collector-2 | 649 |
| cpu.grafana | 1 |
| cpuMax.grafana | 3 |
| memMiB.grafana | 101 |
| cpu.haproxy | 41 |
| cpuMax.haproxy | 62 |
| memMiB.haproxy | 52 |
| cpu.kafka | 40 |
| cpuMax.kafka | 236 |
| memMiB.kafka | 1126 |
| cpu.postgres | 1 |
| cpuMax.postgres | 4 |
| memMiB.postgres | 48 |
| cpu.processor-1 | 69 |
| cpuMax.processor-1 | 506 |
| memMiB.processor-1 | 531 |
| cpu.processor-2 | 62 |
| cpuMax.processor-2 | 436 |
| memMiB.processor-2 | 485 |
| cpu.prometheus | 1 |
| cpuMax.prometheus | 3 |
| memMiB.prometheus | 46 |
| cpuContainersTotal | 370 |
| drainSeconds | 3 |
| oracle.verdict | PASS |
| oracle.exactMatch | true |
| oracle.missing | 0 |
| oracle.unexpected | 0 |
| oracle.physicalDuplicates | 0 |
