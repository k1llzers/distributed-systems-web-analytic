# 04. Тестування, експерименти та критерії готовності

## 1. Автоматизовані тести

JUnit 5, Kotlin test/AssertJ, Testcontainers або окремий ізольований Compose integration test suite. Unit tests не залежать від Docker; integration tests запускаються окремою Gradle task або документованим скриптом. Не підміняти інтеграційний тест JDBC чи Kafka моками.

| ID | Сценарій | Очікування |
|---|---|---|
| T01 | Register + get site | 201, Location, 200, ті самі метадані |
| T02 | Одночасна реєстрація того самого domain | Одна 201, інші 409; рівно один рядок |
| T03 | JSON та Protobuf тієї самої логічної події | Однаковий canonical WebEvent; два 202; логічна статистика не подвоєна |
| T04 | Invalid event fields, nil UUID, unknown enum, missing timestamp, malformed body, oversized chunked body, unsupported media | 400/413/415; жодної публікації |
| T05 | Kafka відсутня / producer timeout | Немає 202; 503 або network/proxy error; retry без нового ID |
| T06 | Golden dataset (див. нижче) | Усі чотири analytics endpoints дають точні результати |
| T07 | Дублікати й повторний запис batch | Raw rows можуть зрости; logical counts незмінні |
| T08 | Unknown site та відсутність подій | Unknown 404; registered empty: zeros/empty items |
| T09 | UTC, межі `[from,to)`, day/hour buckets, out-of-order timestamps | Коректне включення/виключення і групування |
| T10 | PostgreSQL unavailable | Analytics 503; ingestion і processing залишаються незалежними |
| T11 | ClickHouse unavailable | Offset не просувається повз failed batch; ingestion приймає; після відновлення drain і oracle match |
| T12 | Crash після DB write і до offset commit | Retry/replay; після drain усі прийняті logical events присутні один раз у метриках |
| T13 | Обидва Processor активні | Реально призначені партиції різним consumers; shared group, без окремого повного replay |
| T14 | Two-shard routing | Події одного сайту лише на одному shard; різні сайти займають обидва; Distributed query повертає correct totals |
| T15 | Один shard відключено | Запит, що звертається до недоступного shard, не повертає частковий 200; запис не ACK/commit до підтвердження всіх цільових shards |
| T16 | Invalid direct Kafka record | Listener не пропускає record; readiness false; offset не комітиться за проблемним batch |
| T17 | HAProxy балансування, stop/recreate Collector | Обидва ready instances отримують трафік; після health-check convergence трафік лише до healthy backend; після recreate знову до обох без restart HAProxy |
| T18 | Усі Collector not ready / failure during POST | Немає fake 202; 503/502/504 або network error; HAProxy не повторює POST; явний client retry того самого eventId не подвоює logical analytics |
| T19 (v2 1×2) | Replication init, schema/settings, convergence | ReplicatedMergeTree; однаковий shard/path, різні replica IDs; internal_replication=true; async_insert=0, distributed_foreground_insert=1, skip_unavailable_shards=0, effective insert_quorum=0; після drain і bounded polling logical IDs/analytics збігаються з oracle на кожній репліці |
| T20 (v2 1×2) | Stop/restart non-coordinator replica | Записати фактичну read/write availability та lag; за здорового coordinator/Keeper без quorum=2 перевірити продовження роботи; після recovery bounded catch-up і повнота accepted IDs на обох репліках, physical duplicates окремо |
| T21 (v2 1×2) | Stop coordinator clickhouse-1 | Поточний JDBC endpoint недоступний, немає fake storage success/commit або partial 200; прямий SELECT surviving replica перевіряється окремо, без заяви про automatic API failover; після recovery drain/convergence та oracle |
| T22 (v2 1×2) | Stop/restart single Keeper | Зафіксувати поведінку writes, replica state/session/read-only і читання; можливі write errors без commit, bounded recovery і oracle; це перевірка SPOF, не доказ HA |

Для T17 перевірити per-instance accepted counters або HAProxy access logs; не вимагати точного 50/50 для короткого run. Після stop/recreate чекати convergence через bounded polling (deadline 30s у локальному середовищі), а не вимагати відсутності in-flight errors. Для T18 перевірити `retries 0` у фактичній конфігурації та fault test із POST, що переривається після передавання backend; не вважати кожен network timeout доказом відсутності запису.

Для T12 дозволено test-only latch/fault injection між INSERT і listener return з примусовим stop/kill; production path не містить fault endpoint. Test-only fixture не активувати в default Compose. Перевіряти raw row count і logical distinct окремо. Для T15 обрати конкретний сайт, що маршрутизується на недоступний shard, або batch на обидва shards. Якщо оптимізатор виключає недоступний нерелевантний shard, повний коректний результат допустимий.

T01–T18 залишаються baseline acceptance. Golden dataset/storage correctness повторити на 1×1 та 2×1; T14/T15 стосуються двох нереплікованих shards. T19–T22 — додатковий обов'язковий v2 replication profile 1×2; 2×2 не потрібний. В усіх профілях перевіряти незмінний INSERT/schema/endpoint contract 02 §4. Для 1×2 не очікувати миттєвої видимості на обох репліках після synchronous ACK: зупинити ingestion, дочекатися committed lag=0, потім bounded polling convergence з явним deadline (початково 60s), snapshots `system.replicas` і `system.replication_queue`, timestamps/lag та oracle per replica. При timeout показати стан і позначити failure; не підміняти convergence довільним sleep. Не сумувати physical copies двох реплік як різні logical events і не вимагати однакового raw count при retries.

### Golden dataset

Створити сайти A/B і C (порожній), використати стабільні UUID. Для A window `[2026-12-01T10:00:00Z, 2026-12-01T11:00:00Z)` зафіксувати Clock у тестах або підібрати минулий інтервал. `v1/s1`, `v2/s2`, `v1/s3` — пари visitor/session ID, не літеральні рядки у wire payload.

| ID | Time UTC | Site | Visitor/session | Type | Page | Country |
|---|---|---|---|---|---|---|
| e1 | 10:00 | A | v1/s1 | PAGE_VIEW | / | UA |
| e2 | 10:05 | A | v1/s1 | PAGE_VIEW | /p | UA |
| e3 | 10:10 | A | v2/s2 | PAGE_VIEW | /p | PL |
| e4 | 10:15 | A | v1/s1 | PURCHASE | /p | UA |
| e5 | 10:40 | A | v1/s3 | CLICK | /p | UA |
| e2 duplicate | 10:05 | A | v1/s1 | PAGE_VIEW | /p | UA |
| e6 | 11:00 | A | v2/s2 | PAGE_VIEW | / | PL |
| e7 | 10:30 | B | v1/s1 | PAGE_VIEW | / | ZZ |

Відправити в перемішаному порядку та різними форматами. Після повного drain очікування для A:

- summary: totalEvents=5, pageViews=3, uniqueVisitors=2, sessions=3, purchaseEvents=1.
- top-pages: `/p`=2, `/`=1.
- traffic hour: один bucket 10:00, pageViews=3, uniqueVisitors=2; day bucket 00:00, ті ж значення.
- countries: UA=2, PL=1.
- raw rows для A у window = 6 при відсутності інших retry; загалом по таблиці може бути більше при replay. Site B не впливає; e6 виключено верхньою межею.

Для asynchronous assertions використовувати polling із deadline (наприклад, 30–60s у CI), а не fixed sleep. Після timeout показати lag, стан контейнерів та actual query result.

## 2. Load generator

Окремий Gradle module `load-tests`, Gatling Java DSL із використанням shared event-contracts і generated Protobuf. Перед тестом зареєструвати потрібні сайти (не включати setup у measured interval). Fixed seed, deterministic UUID generation (scope run + sequence; унікальний run ID), synthetic visitor IDs, session IDs supplied by generator, UTC event timestamps у виділеному test window. Зберігати manifest: expected event IDs / deterministic regeneration rules, accepted IDs, timed-out/unknown requests, payload sizes and scenario parameters. Не логувати кожну подію в application logs. На великому наборі oracle рахує streaming/partitioned способом або офлайн після тесту.

Навантаження: open workload model (arrival rate), одна HTTP подія на request; для JSON та Protobuf однаковий логічний dataset, однакові event fields, network/connection reuse та concurrency settings. Основні performance runs без HTTP retry, щоб не приховувати помилки; окремий resilience run із bounded retries тим самим eventId. Не вимірювати тільки requests offered: реєструвати offered/started/accepted/failed rate.

Baseline data distribution: 100 sites, 1000 visitors per site, 20 page paths, ~90% PAGE_VIEW, 5% CLICK, 3% SESSION_START/END сумарно, 2% PURCHASE. Значення — генераторні defaults, не реальна статистика. Окремий skew scenario: один сайт генерує 80% подій. Для повторюваних тестів використовувати новий run window або clean environment; не змішувати статистику різних запусків.

## 3. Матриця експериментів

| ID | Експеримент | Конфігурації | Ключовий результат |
|---|---|---|---|
| E1 | Collector horizontal scaling | 1 vs 2 collectors, 2 processors, same CH topology | accepted throughput, p95/p99, CPU, errors |
| E2 | Processor scaling | 1 vs 2 processors, 2 collectors, same CH topology | stored throughput, group lag, drain time |
| E3 | Encoding | JSON vs Protobuf, same data and topology | payload bytes, accepted throughput, latency, CPU |
| E4 | Batching | max.poll.records 1 vs 100 vs 1000 | actual batch distribution, stored throughput, lag, write latency |
| E5 | Sharding | 1 vs 2 CH shards, uniform then skewed data | insert rate, per-shard rows/resources, query latency |
| E6 | Failure recovery | pause/stop processors for 30s or temporarily stop CH; resume | backlog, recovery time, accepted logical event completeness |
| E7 | Analytics under ingestion | queries alone vs same queries during ingestion | p95/p99 query latency, ingestion impact |
| E8 (v2, обов'язковий) | Replication | 1×1 vs 1×2, same logical dataset; T19–T22 | write throughput, query latency, CPU/RAM/disk, replication lag/convergence, replica recovery, oracle та coordinator/Keeper SPOF evidence |

E1–E4, E6 та correctness — основні експерименти. E5 — обов'язкова перевірка two-shard correctness, повний performance comparison за можливості; E7 — після основного набору. PostgreSQL vs ClickHouse на однаковому event dataset не входить у MVP: PostgreSQL не має event table. Можна додати окремий offline benchmark після виконання P0, не змінюючи runtime architecture.

У v2 додатково обов'язковий E8 (S06/S10): окремі project names/fresh volumes, зафіксовані versions і effective insert_quorum, однаковий workload для 1×1/1×2. Порівняння quorum=2 та 2×2 — лише stretch; не блокують baseline і не замінюють 1×2. Single-host contention, asynchronous replication, single coordinator та single Keeper явно вказуються у висновках; production HA і zero data loss не заявляються.

### Методика

1. Зафіксувати hardware (CPU/RAM/disk), OS/Docker resource limits, image/dependency versions, JVM heap, конфігурації Kafka/CH, dataset seed, git commit. Load generator на тому самому host може конкурувати за ресурси: виміряти й зазначити це.
2. Smoke test при 10–100 events/s. Потім step rates 100, 500, 1000, 2000, 5000, 10000 events/s до saturation або ресурсної межі. Не продовжувати тест, якщо закінчується диск/RAM або система стає нестабільною.
3. Для порівнянь обрати 1–2 репрезентативні rates, які реально доступні; warm-up 30s, steady interval 120s (за потреби коротше, зазначити), drain після завершення. Повторити ключові порівняння 3 рази, якщо вистачає часу; показати median та розкид, не cherry-pick.
4. Перед кожним run зафіксувати lag=0 та baseline row counts або чистий dataset. Змінювати лише досліджуваний параметр. При one-vs-two nodes чесно вказати додаткові ресурси/спільний host. Для queries використовувати однаковий dataset та однаковий cold/warm regime, фіксовані запити і concurrency.
5. Після тесту перевірити committed group lag=0 на всіх partitions (немає нового producer traffic), після чого oracle. Accepted IDs — ті, для яких отримано 202. Усі вони повинні бути присутні у ClickHouse, за відсутності documented data loss. Unknown outcome IDs можуть бути присутні або відсутні. Логічні події не повинні містити невідомих generator IDs. Для нормального run без timeout/failed requests очікується exact equality.
6. Обчислити `missing = accepted_ids - stored_ids`, `unexpected = stored_ids - submitted_ids`, `physical_duplicates = raw_rows - logical_distinct` у test dataset. Для багатьох сайтів identity = `(website_id,event_id)`. Не робити висновок про відсутність втрат лише з рівності загальних counts.

Sustainable throughput — observed accepted rate, при якому committed lag не має стійкого росту, error rate <1%, ingestion p95 <250 ms у steady interval (навчальний поріг для порівняння, не production SLA), а після drain oracle проходить. Якщо жодна конфігурація не проходить, показати фактичні дані та bottleneck. Збережені події/s з processor counter не рівнозначні logical events/s при retries; враховувати duplicate rows.

### Формат результатів

`docs/results/` під час реалізації: config manifest, raw Gatling reports/CSV або посилання на них у репозиторії, Prometheus exports, Docker stats, lag snapshots, oracle report, короткі висновки. Таблиця результатів (порожні значення до реального тесту):

| Run | Topology | Offered/s | Accepted/s | p95 ms | p99 ms | Errors % | Stored/s | Lag trend | Drain s | Missing | CPU/RAM | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---|

Не генерувати вигадані вимірювання. Якщо тест не проведено, позначити `NOT RUN` і причину.

## 4. План робіт (7 днів)

| День | Розробник A — ingestion/pipeline | Розробник B — storage/analytics |
|---|---|---|
| 1 | Gradle modules, event contracts, Kafka compose | PostgreSQL/CH schemas, Analytics module, API contract |
| 2 | Collector JSON, Kafka producer, tests | Website API, Flyway, ClickHouse init |
| 3 | Processor batch insert, offset handling, Protobuf input | Analytics queries, golden dataset tests |
| 4 | HAProxy, active health checks, second instances, retry/failure tests | Two-shard config, metrics, storage correctness tests |
| 5 | Gatling scenarios, E1/E2/E3 | E4/E5, query/load oracle, dashboard |
| 6 | Failure recovery, measurement runs | Verify correctness, results and limitations |
| 7 | Fixes, final run, individual report | Fixes, documentation, individual report |

Перший vertical slice має працювати до кінця дня 3. Зміни wire contract/DDL узгоджувати між двома розробниками; власники модулів не дублюють роботу. Кожен готує опис своїх рішень і власні experiment results; maintain git history.

## 5. Definition of Done

- [ ] Gradle wrapper, build/test commands, pinned versions; clean checkout компілюється.
- [ ] Три незалежні Spring Boot applications; один shared contract module.
- [ ] Default Compose піднімає всі P0 компоненти; smoke test автоматизований.
- [ ] HAProxy config validation пройдена; T17–T18 перевіряють balancing, health checks, recovery та відсутність автоматичних POST retries.
- [ ] JSON і Protobuf входи дають ідентичну семантику; Kafka payload — Protobuf.
- [ ] API registration/get, summary, top-pages, traffic, countries реалізовані за контрактом.
- [ ] 202 лише після Kafka ACK; commit лише після storage success; retry/failure tests пройдені.
- [ ] Дублікати не спотворюють logical analytics на golden dataset.
- [ ] 1/2 Collector, 1/2 Processor та one/two-shard configurations перевірені.
- [ ] v2 окремо: 1×2 ReplicatedMergeTree + Keeper, T19–T22 та E8 з реальними evidence; lag/convergence/recovery, coordinator/Keeper SPOF, без обов'язкового quorum=2. 2×2 не є критерієм готовності.
- [ ] Metrics dashboard і достатні дані для основних експериментів.
- [ ] Задокументовані реальні результати, bottlenecks, обмеження, невиконані тести та внесок кожного.
- [ ] README містить точні відтворювані команди; spec deviations зафіксовані.
- [ ] Немає нових компонентів чи функцій з out-of-scope списку.
