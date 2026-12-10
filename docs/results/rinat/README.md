# Results: ingestion pipeline experiments (Rinat; R10/R11)

Measured on one laptop, with the load generator on the same host. All numbers below are **actual measurements** of
the runs whose raw files are in `runs/`. Everything not executed is marked **NOT RUN**, with its reason and the exact
command. Methodology: docs/04 §3. Tooling: `load-tests/README.md` ("Measured runs").
Ukrainian test report (summary of this file plus functional tests): [report-uk.md](report-uk.md).

## Environment (manifest)

| Item | Value |
|---|---|
| Host | Intel Core Ultra 7 155H (16 cores / 22 threads, max 3.8 GHz), 31.4 GB RAM, NVMe SSDs; Windows 11 Pro 10.0.26300, "Balanced" power plan |
| Docker | Docker Desktop 28.3.3, Compose v2.39.2, WSL2 VM: 22 vCPU, 15.3 GiB RAM (no per-container CPU/memory limits); `.wslconfig` `networkingMode=mirrored` |
| Background load | Desktop applications (IDE, browser, music player). During the step test, an unrelated project's idle MongoDB/PostgreSQL containers (≈ 4.5 GiB RAM, ≈ 1–3 % CPU each). Host CPU with the stack idle: **≈ 19 %** of 22 threads; the docker-stats sampler adds ≈ 1 point. |
| Load generator | Gatling 3.16.1 (Java DSL) on the host JVM (JDK 21.0.8), 1 GiB heap; open model (constant arrival rate), one event per request, **no HTTP retries**, 128 shared keep-alive connections, through `127.0.0.1:8080`, which Docker Desktop forwards from Windows into the VM |
| Software | Java 21 / Spring Boot 3.5.16 / Spring Kafka (Boot BOM); clickhouse-jdbc 0.11.3; protobuf-java 4.36.2. Images: apache/kafka:3.9.2, clickhouse/clickhouse-server:25.8.33.6, haproxy:3.2.28-alpine, postgres:17.12-alpine, prom/prometheus:v3.16.0, grafana/grafana:12.4.17, eclipse-temurin:21.0.13_9-jre-noble |
| JVM services | `-Xms256m -Xmx512m` (`APP_HEAP_MAX`); Collector Tomcat 200 threads; Processor 1 listener thread per instance |
| Kafka | 1 KRaft broker, `web-events.v1`: 6 partitions, RF 1; producer `acks=all`, idempotence on, `lz4`, `linger.ms=5`; consumer `max.poll.records=1000`, `fetch.min.bytes=1`, `fetch.max.wait=500ms` |
| ClickHouse | **1×1** (one shard, one replica; Sasha's `compose.clickhouse-single.yaml`). The 2×1 baseline (S05) did not exist yet, so all results are 1×1. INSERT `async_insert=0`, `distributed_foreground_insert=1` |
| Topology | default `compose.yaml`: HAProxy → 2 Collectors → Kafka → 2 Processors (one consumer group) → ClickHouse |
| Dataset | seed 42, 100 sites × 1000 visitors, uniform, 20 paths, ~90 % PAGE_VIEW; a new run id (= new sites and event ids) per run |
| Code | commit `86868d8` plus the uncommitted harness changes of this commit; `r10-step-100` ran on `e512517` (same application code, rewritten later as `692bc19`) |
| Compose project | `-p r10-perf` (separate project and volumes) |

## Step test (docs/04 Методика 2)

Default topology, JSON. Phases shortened to **15 s warm-up + 45 s steady**. Each step ran on its own and was
followed by drain and the oracle. CPU is % of one core, averaged over the steady interval; memory is the container
maximum.

| Run | Offered/s | Accepted/s | Client p50/p95/p99 ms | Errors % | Stored/s | Committed lag (steady max) | Drain s | Missing | Oracle |
|---|---:|---:|---|---:|---:|---:|---:|---:|---|
| [r10-step-100](runs/r10-step-100/summary.md) | 100 | 100 | 8 / 10 / 12 | 0.00 | 97 | 180 ¹ | 3 | 0 | PASS, exact |
| r10-step-500 | 500 | — | — | — | — | — | — | — | **NOT RUN**: aborted twice (host memory pressure, then stopped to prioritise implementation) |
| [r10-step-1000](runs/r10-step-1000/summary.md) | 1000 | 998 | 8 / 10 / 11 | 0.00 | 1001 | 32 | 3 | 0 | PASS, exact |
| [r10-step-2000](runs/r10-step-2000/summary.md) | 2000 | 1994 | 8 / 11 / 21 | 0.00 | 1999 | 111 | 3 | 0 | PASS, exact |
| [r10-step-5000](runs/r10-step-5000/summary.md) | 5000 | **1138** | 21 / 223 / 126 657 | 1.01 ² | 1176 | 247 | 3 ³ | 0 | PASS (no losses; not exact: unknown outcomes) |

¹ One sample: a single ~1.8 s pause of the offset commits. The other samples were ≤ 5 and the end-to-end p99 was 38 ms.
² Errors are counted over the 93 514 requests with a recorded outcome: 8 661 without a response (connect timeouts on the
host) and 81 HTTP 408. Of 281 400 generated events, **187 886 never completed** inside the generator's maximum
duration (requests waiting for a connection). The oracle (fixed in this commit) treats them as unknown outcomes:
294 of them reached Kafka and ClickHouse. All 84 772 accepted events are stored; 0 duplicates.
³ The drain was measured after the run was interrupted (outside the normal sequence); lag was already 0.

Server side, steady interval (Prometheus):

| | 100/s | 1000/s | 2000/s | 5000/s |
|---|---:|---:|---:|---:|
| Accepted/s per Collector | 50 / 50 | 500 / 500 | 1000 / 1000 | 587 / 572 |
| Collector HTTP p95 / p99 ms | 8.2 / 8.6 | 8.1 / 8.7 | 8.2 / 17.7 | 44.5 / 117.4 |
| Kafka publish p95 ms (send → ACK) | 7.0 | 7.6 | 7.8 | 42.8 |
| Decode+validate p95 ms | 1.0 | 1.0 | 1.0 | 1.0 |
| Stored rows/s per Processor | 49 / 48 | 500 / 500 | 1001 / 998 | 591 / 585 |
| Batches/s; batch size avg / max | 82.7; 1.2 / 18 | 154; 6.5 / 366 | 180; 11.1 / 1000 | 81; 14.5 / 1000 |
| Batch INSERT p50 / p95 / p99 ms | 5.8 / 11.3 / 24.2 | 5.4 / 8.6 / 10.7 | 7.3 / 17.6 / 30.9 | 14.3 / 57.1 / 133.7 |
| End-to-end (receivedAt → stored) p95 / p99 ms | 22 / 38 | 22 / 31 | 198 / 740 | 300 / 452 |
| CPU %: HAProxy, Collectors, Kafka, Processors, ClickHouse | 6, 11+12, 39, 14+11, 135 | 29, 42+41, 67, 31+29, 160 | 63, 70+70, 61, 22+28, 237 | 153, 84+84, 89, 18+22, 256 |
| Load generator (cores); host CPU % | 0.19; 38 | 0.39; 36 | 0.65; 49 | **8.88; 83** |

Batch size distribution (successful batches during the steady interval):

- 100/s: ≤1: 3086, 2–10: 637
- 1000/s: ≤1: 151, 2–10: 6344, 11–50: 437
- 2000/s: ≤1: 750, 2–10: 3409, 11–50: 3870, 51–1000: 47
- 5000/s: ≤1: 191, 2–10: 1958, 11–50: 1349, 51–500: 147

### Findings

1. **Sustainable rate (docs/04 definition) up to at least 2000 events/s** on this host. At 2000/s: error rate 0 %, client
   p95 11 ms (threshold 250 ms), no lasting growth of committed lag (max 111 ≈ 0.06 s of traffic), oracle exact.
   500/s was not measured, and nothing between 2000 and 5000/s was tested.
2. **At 5000/s the bottleneck is the load-generating host, not the pipeline.** Gatling used 8.9 cores and the host was
   83 % busy. Windows reported `BindException: Address already in use` and connect timeouts to `127.0.0.1:8080`
   (Docker Desktop's port forwarding). Only 1150 requests/s started. The services had capacity to spare: Collectors
   0.84 core each, Processors 0.2 core each, Kafka 0.9 core. The service-side latency increase (Collector HTTP p95
   45 ms) came with the host CPU saturation. **The pipeline's own saturation point was not reached.** A generator on
   a second machine, or inside the Compose network, would be needed to find it (NOT RUN).
3. **Batching adapts to the load** (no `linger` on the consumer side): ~1 record per poll at 100/s, avg 6.5 at 1000/s,
   11 at 2000/s, with occasional 1000-record batches after short stalls. Each Processor needs only 0.2–0.3 core.
   ClickHouse is the most CPU-hungry service (1.35–2.6 cores): almost every small INSERT creates a part, which
   background merges then compact.
4. **Encoding cost is small compared with the network path.** Decode+validate p95 is 1 ms (histogram resolution) for
   JSON at all rates. See E3.

## E3 supplement: codec micro-benchmark (JVM, no Docker)

`./gradlew :load-tests:codecBenchmark`: single thread, 10 000 generated events, 10 warm-up + 10 measured rounds of
200 000 operations; median (min–max) ns/op. A simple harness, not JMH. Raw output: [codec-benchmark.txt](codec-benchmark.txt).

| Operation | JSON ns/op | Protobuf ns/op | JSON / Protobuf |
|---|---:|---:|---:|
| Body size (bytes, avg) | 329.3 | 180.8 | 1.82 |
| Client encode | 2388 (948–2799) | 341 (253–393) | 7.0 |
| Collector decode + validate (the real `WebEventCodec` path) | 4453 (4122–6487) | 2507 (2418–2593) | 1.78 |
| Kafka value (`IngestedEvent` → bytes) | 159 | 159 | 1.00 (same for both: the Kafka payload is always Protobuf) |

Interpretation: on the Collector, JSON costs ≈ 2 µs more CPU per event than Protobuf. At 2000 events/s that is
≈ 4 ms of CPU per second (0.4 % of a core). This is negligible next to the 70 % of a core each Collector used at
2000/s, which went to HTTP and Kafka work. JSON bodies are 1.8× larger on the wire. Kafka serialisation is identical
for both formats, so no difference may be attributed to it.

## Experiments E1–E4 and E6 (fast matrix, 1 repetition)

`PROJECT=r10-perf RATE=1500 load-tests/scripts/experiments.sh fast 1`, run on 2026-12-10, 07:02–07:38 UTC.
Rate 1500 events/s lies between the 1000/s and 2000/s steps, both measured as sustainable.

- **Shared baseline:** E1–E4 compare against one baseline run (2 Collectors, 2 Processors, JSON,
  max.poll.records 1000). Each variant changes exactly one parameter.
- **Phases:** 15 s warm-up + 60 s steady (shortened, allowed by docs/04 if documented). The backlog runs used 30 s of
  traffic.
- **One run per configuration:** the user chose 1 repetition. Every comparison below is a single measurement, with no
  median or spread. Client p99/max values in particular vary from run to run: they are single
  hundred-millisecond pauses on the shared host, seen in unrelated configurations (baseline 97 ms, mp100 396 ms,
  1 Processor 377 ms), and are not attributable to the studied parameter.
- **Runs grouped by topology**, not interleaved.

**All 11 runs: oracle PASS, missing 0, unexpected 0.** Full table: [fast-results-table.md](fast-results-table.md).
Per-run details: `runs/r10-fast-*/summary.md`.

| Run | Variant | Accepted/s | Client p50/p95/p99 ms | Errors % | Stored/s | Committed lag (steady) | Drain s | CPU % (HAProxy; Collectors; Kafka; Processors; CH) | Oracle |
|---|---|---:|---|---:|---:|---|---:|---|---|
| [base-r1](runs/r10-fast-base-1500-r1/summary.md) | baseline 2C+2P, JSON, mp 1000 | 1498 | 9 / 11 / 97 | 0.00 ¹ | 1500 | 69→48, max 69 | 4 | 55; 62+63; 64; 30+30; 155 | PASS, exact |
| [protobuf-r1](runs/r10-fast-protobuf-1500-r1/summary.md) | E3 Protobuf | 1498 | 8 / 11 / 60 | 0.00 | 1499 | 66→64, max 66 | 3 | 37; 43+42; 46; 20+19; 207 | PASS, exact |
| [c1-r1](runs/r10-fast-c1-1500-r1/summary.md) | E1 1 Collector | 1498 | 9 / 10 / 11 | 0.00 | 1499 | 70→97, max 97 | 3 | 37; 68; 40; 24+24; 226 | PASS, exact |
| [p1-r1](runs/r10-fast-p1-1500-r1/summary.md) | E2 1 Processor | 1498 | 8 / 10 / 377 | 0.00 | 1500 | 14→71, max 91 | 5 | 38; 45+48; 40; 21; 169 | PASS, exact |
| [mp100](runs/r10-fast-mp100-1500/summary.md) | E4 max.poll.records 100 | 1498 | 8 / 10 / 396 | 0.00 | 1498 | 91→83, max 91 | 3 | 40; 46+46; 38; 27+29; 210 | PASS, exact |
| [mp1](runs/r10-fast-mp1-1500/summary.md) | E4 max.poll.records 1 | 1498 | 8 / 10 / 11 | 0.00 | **126** | **30 180→96 092** (+1377/s) | **873** | 40; 46+46; 37; 20+21; 227 | PASS, exact |
| [backlog-p2](runs/r10-fast-backlog-p2-1500/summary.md) | E2 backlog, 2 Processors | 1500 | 8 / 12 / 530 | 0.00 | — ² | 45 000 at restart | ² | — | PASS, exact |
| [backlog-p1](runs/r10-fast-backlog-p1-1500/summary.md) | E2 backlog, 1 Processor | 1500 | 8 / 10 / 374 | 0.00 | — ² | 45 000 at restart | ² | — | PASS, exact |
| [e6-processors](runs/r10-fast-e6-processors-1500/summary.md) | E6 all Processors stopped 30 s | 1497 | 8 / 10 / 13 | 0.00 | 1462 | max **60 464**, →76 after restart | 3 | 41; 46+47; 40; 69+62; 61 | PASS, exact, 0 duplicates |
| [e6-collector-noretry](runs/r10-fast-e6-collector-noretry-1500/summary.md) | E6 collector-1 SIGKILL 30 s, no client retry | 1476 | 9 / 39 / 2015 | 1.46 | 1490 | max 146 | 3 | 40; 30+72; 45; 14+15; 208 | PASS (1315 unknown outcomes, 5 duplicates ³) |
| [e6-collector-retry3](runs/r10-fast-e6-collector-retry3-1500/summary.md) | same, 3 client retries (same eventId) | 1498 | 9 / 18 / 2014 | **0.00** | 1502 | max 282 | 3 | 53; 45+78; 38; 12+13; 214 | PASS, **exact**, 0 duplicates |

¹ 30 requests got 503 in seconds 2–4 of the warm-up (outside the steady interval). None of them was stored, as
expected for a 503 ("not published").
² Processors were stopped during the whole load. The drain rate comes from ClickHouse's own INSERT log (below)
because Prometheus loses the burst: the restarted Processors' counters reset, and the drain is shorter than two
scrape intervals.
³ See E6.

### E1: 1 vs 2 Collectors (1500/s)

One Collector handled 1500 events/s alone: 0 % errors, client p95 10 ms, 0.68 core. Two Collectors each used
0.62–0.63 core for half the load. **On this host a second Collector gives no throughput or latency gain at 1500/s**:
the single instance is not saturated (step test: 0.7 core per 1000/s). Its value here is fault tolerance (E6).
Horizontal-scaling gains could only show at rates where one Collector saturates, and on this host the load generator
saturates first (5000/s step).

### E2: 1 vs 2 Processors

- **Same rate (1500/s):** one Processor stored 1500/s with 0.21 core (avg batch 19.3 records), lag max 91, drain
  5 s. Two Processors: 0.30 core each, avg batch 10.7, lag max 69, drain 4 s. **No difference in stored
  throughput**: one Processor is far from saturated.
- **Drain capacity** (backlog of 45 000 events; [drain-from-query-log.txt](drain-from-query-log.txt)):

  | Processors | First INSERT after restart | 45 000 rows drained in | Drain rate | INSERT p95 |
  |---|---:|---:|---:|---:|
  | 2 | 14.2 s | 0.76 s | **≈ 59 000 rows/s** | 15 ms |
  | 1 | 12.2 s | 1.15 s | **≈ 39 000 rows/s** | 12.8 ms |

  Two Processors drain ×1.5 faster: two parallel 1000-row synchronous INSERTs into one ClickHouse node, which is
  shared and therefore below ×2. Recovery time is dominated by **JVM and Spring start-up plus the group join
  (12–14 s)**, not by the drain itself (~1 s).

### E3: JSON vs Protobuf over HTTP (1500/s)

| | JSON | Protobuf |
|---|---:|---:|
| Body bytes (avg) | 329 | 181 (×0.55) |
| Accepted/s, errors | 1498, 0 % | 1498, 0 % |
| Client p50 / p95 ms | 9 / 11 | 8 / 11 |
| Collector HTTP p95 ms (server side) | 8.3 | 8.3 |
| Collector CPU (both instances) | 1.25 cores | **0.85 core (−32 %)** |
| HAProxy CPU | 0.55 core | 0.37 core |

**Latency and throughput are the same**; CPU is lower with Protobuf in this single pair of runs (Collectors −32 %,
HAProxy −33 %, i.e. fewer bytes parsed and proxied). The micro-benchmark confirms the direction: decode+validate is
×1.78 cheaper and the body ×1.82 smaller. With one repetition, the size of the CPU difference is indicative only.
The Kafka payload is Protobuf in both cases, so the Kafka CPU difference (0.64 vs 0.46 core) is **not attributable
to encoding**: it falls within run-to-run variation.

### E4: max.poll.records 1000 / 100 / 1

| max.poll.records | Batch size (steady) | Batches/s | INSERT p50 / p95 ms | Stored/s | Committed lag | End-to-end p95 |
|---:|---|---:|---|---:|---|---:|
| 1000 | avg 10.7, max 670; ≤1: 116, 2–10: 5170, 11–50: 3040, >50: 57 | 140 | 5.6 / 10.2 | 1500 | flat (max 69) | 390 ms |
| 100 | avg 11.1, max 100; ≤1: 47, 2–10: 3975, 11–50: 4026, 51–100: 26 | 135 | 9.4 / 22.5 | 1498 | flat (max 91) | 79 ms |
| 1 | 1 (7580 batches of 1) | 126 | 13.4 / 26.1 | **126** | **grows +1377/s** (max 96 092) | > 30 s (histogram max) |

- At 1500/s the actual batch is ~11 records whatever the limit (100 or 1000). The batch size follows the poll timing,
  not the maximum, so these two limits behave the same at this rate. The 1000 limit only matters after a pause
  (E2/E6 backlogs: full 1000-record batches).
- With 1 record per poll, every event is one synchronous INSERT (~13 ms p50 incl. the commit). Each Processor
  manages ~63 events/s, so 2 Processors store 126/s against 1500/s offered. Lag grows linearly, and draining the
  backlog after the load took **873 s**. All accepted events were still stored exactly once (oracle exact). This is
  why batching is mandatory, not an optimisation.
- The end-to-end p95 of mp 1000 (390 ms) vs mp 100 (79 ms) is a single-run difference with flat lag in both. The
  0.5 s `fetch.max.wait` and short pauses produce occasional larger batches (max 670); one run cannot separate this
  from noise.

### E6: failure recovery (R11)

**All Processors stopped gracefully for 30 s under 1500/s.** Ingestion continued unaffected: 0 % errors, client
p95 10 ms, i.e. Kafka buffers. The committed lag grew to 60 464. No consumption lasted 46.7 s from "down" to "ready":
30 s stopped + ~16 s start-up. The first INSERT came 15.5 s after the restart command. The backlog of ~71 000
rows drained in 1.3 s (≈ 54 500 rows/s, from query_log). Lag was back to steady (76) at the next sample. **No loss,
0 duplicates** (graceful stop commits the last batch), oracle exact.

**collector-1 killed (SIGKILL) for 30 s under 1500/s, no scenario-level client retry:**
- HAProxy (Prometheus counter, authoritative) returned **2370 × 5xx** in the steady interval. The access log shows
  their kinds:
  - `502 SH--` for the requests in flight on collector-1 at the kill (server aborted mid-request);
  - `503 SC--` (connection refused);
  - mostly `503 sC--`, whose connect attempt to the vanished container ran into `timeout connect 2s` (Tt ≈ 2000 ms,
    hence the ~2 s client p99 in both Collector-kill runs).
- All 503s fall within **3.5 s after the kill** (07:08:46.88–07:08:50.36). After that HAProxy no longer sent requests
  to collector-1 (its address stopped resolving and health checks failed), and the server rejoined after the restart
  ("is DOWN/READY (resolves again)"). **HAProxy did not retry any POST**: the retry counter is 0 on every logged line.
- The access log is **lossy under load**: HAProxy logs to stdout without blocking and dropped ~21 % of the lines in
  this run (89 126 of 112 500 requests logged). Counts taken from it are lower bounds; the totals above come from
  the Prometheus counter.
- The client recorded **1315 unknown outcomes (1.46 %)**: 1296 × 503 and 19 × 502. The oracle found 6 of them stored
  (published to Kafka just before the kill, response lost). Collector-2 carried the traffic (1516/s).
- **The load generator hid about 1050 of HAProxy's 2370 failures.** `gatling-http-client` 3.16.1 transparently
  re-sends a request on a new connection when its connection fails ("Retrying with new HTTP/1.1 connection").
  HAProxy answers immediately and closes the connection, and the re-sent request then succeeded through collector-2.
  These requests appear to the scenario as plain 202s. The same mechanism explains the **5 physical duplicates**:
  - their two rows have different `received_at` values (~80 ms apart), so they are two HTTP deliveries;
  - the first went to collector-1, which published to Kafka and died before answering;
  - Gatling's re-send went to collector-2;
  - this is a client retry with the same eventId, the case the design allows: raw rows +5, **logical counts
    unchanged**, oracle PASS.

  A truly retry-free client would therefore have seen ~2.6 % failed requests in this window, not 1.46 %. The
  generator's connection-level retry cannot be switched off in this setup. This is recorded as a limitation.

**Same with 3 client retries of unknown outcomes (same eventId):** **0 % errors, all 112 500 events accepted, stored
exactly once** (exact match, 0 duplicates in this run). The cost is latency for the retried requests: p99 2.0 s, max
2.3 s (1 s backoff). This demonstrates the documented contract: when the client retries with the same eventId, no
event is lost and logical analytics are correct.

**Not measured:** ClickHouse shard outage (needs 2×1, S05). Kafka broker loss is out of scope (RF 1 by design).

### Summary of findings

1. The pipeline sustains ≥ 2000 events/s on this laptop with exact correctness. The first bottleneck is the
   load-generating host (5000/s), not the services.
2. Scaling Collectors or Processors 1→2 brings **no throughput gain at 1500/s**: no instance is saturated. It brings
   fault tolerance (E6) and drain speed (×1.5 with 2 Processors on one ClickHouse node).
3. Batching is what makes ClickHouse ingestion work. One record per INSERT caps the pipeline at ~126 events/s; poll
   batching adapts to load (avg ~11 at 1500/s, 1000 after a pause).
4. Protobuf saves ~45 % of bytes and, here, ~1/3 of Collector/HAProxy CPU; latency is the same.
5. Failures behave as designed: a Processor outage builds lag and drains in about a second after a ~15 s start-up.
   A Collector crash gives 502/503 without POST retries by HAProxy, and client retries with the same eventId restore
   completeness; duplicates appear only as extra raw rows.

## Limitations

- One host for the generator and the system under test. At high rates the generator and the Windows → WSL port
  forwarding compete with the pipeline (5000/s step). Desktop applications ran in the background.
- 1×1 storage only. Single Kafka broker with RF 1 (no broker fault tolerance, by design).
- Shortened phases: step test 15 s + 45 s, experiments 15 s + 60 s. **One run per step and per experiment
  configuration, no repetitions** (user decision): every comparison is a single measurement.
- Experiment runs were grouped by topology, not interleaved. Slow host drift can bias a group; background desktop load
  varied host CPU between 28 % and 49 % across the runs.
- `docker stats` CPU values are ~2 s samples. Prometheus `increase()` over the steady window is accurate to about
  ±5 s (scrape interval). Committed lag is sampled every ~12 s. Histogram quantiles are bucket-interpolated.
- The client latency of the 5000/s step includes time spent waiting for a connection in the generator.
- Gatling's HTTP client transparently re-sends a request on a new connection after a connection failure, so
  "no retry" runs are retry-free only at scenario level (E6 Collector kill: ~1050 of 2370 HAProxy 5xx hidden).
  HAProxy's stdout access log drops lines under load (~21 %); totals come from Prometheus counters.

## Files per run (`runs/<id>/`)

`summary.md` (all figures), `manifest.properties` / `dataset.properties` / `sites.csv` / `run.properties`
(configuration, seed, commit), `outcomes.csv.gz` (raw per-request CSV: index, outcome, status, start, latency, bytes),
`gatling-report/` (HTML report; Gatling's binary `simulation.log` is omitted because `outcomes.csv.gz` has the same
data), `prometheus.json` (every instant query and its response), `prometheus-range.json` (rate series),
`lag.csv` and `partitions.txt` (committed group lag, partition assignment), `docker-stats.csv`, `host-cpu.csv`,
`events.csv` + `haproxy.log.gz` (outage runs: timestamps, HAProxy access log),
`stored.tsv.gz` + `oracle-report.json` + `lag-after-drain.txt` (oracle), `gatling.log`, `oracle.log`.
