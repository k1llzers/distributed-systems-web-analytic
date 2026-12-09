# 05. Архітектурні рішення та прийняті trade-offs

Статус: запропоновані як прийняті для baseline; переглядати лише за узгодженою зміною специфікації. Рішення навмисно оптимізують реалізовність за один тиждень, а не production readiness.

## ADR-01. Три мікросервіси замість моноліту або великої кількості сервісів

**Рішення:** Collector, Processor, Analytics API. **Перевага:** незалежне масштабування write ingress, storage pipeline і query workload; зрозумілий поділ роботи. **Ціна:** мережа, deployment, schema/contracts, eventual consistency. **Альтернатива:** один застосунок простіший в розробці, але приховує навчальні аспекти; окремий Website Service або API Gateway збільшують операційну складність без необхідності. Перегляд: якщо управління сайтами набуде окремого workload/ownership.

## ADR-02. Kafka між Collector і Processor замість прямого запису в БД

**Рішення:** async pipeline з durable broker buffer та consumer group. **Перевага:** burst absorption, independent scaling, replay, isolation from temporary DB outage. **Ціна:** lag, storage overhead, broker dependency, повторна доставка. **Альтернатива:** прямий INSERT простіший і може мати меншу latency до видимості, але ingestion залежатиме від CH. Немає необмеженого буфера: 72h retention і disk capacity обмежують відновлення.

## ADR-03. Broker ACK перед HTTP 202

**Рішення:** синхронне очікування Kafka acknowledgment із timeout; асинхронна подальша обробка. **Перевага:** 202 не видається на непідтверджену публікацію. **Ціна:** HTTP latency залежить від Kafka, blocking threads, timeout ambiguity. **Альтернатива:** fire-and-forget швидше відповідає, але можливі непомітні втрати; чекати ClickHouse — зайва залежність. Kafka producer idempotence не гарантує дедуплікацію HTTP retries.

## ADR-04. At-least-once та логічна дедуплікація на читанні

**Рішення:** commit offset лише після синхронного INSERT; append-only MergeTree; публічні event counts через `uniqExact(event_id)` / conditional distinct; клієнт гарантує незмінний payload при повторі ID. **Перевага:** немає складної координації Kafka/CH, бізнес-метрики коректні для ідентичних логічних повторів. **Ціна:** physical duplicates, більший disk footprint і CPU/RAM для exact distinct; conflicting duplicates не підтримуються. **Альтернативи:** ReplacingMergeTree (merge eventual, потрібна правильна query-time семантика); окремий dedup store/outbox (потребує координації); at-most-once (можливі втрати). Exactly-once end-to-end не заявляємо. Це базова семантика доставки, не додатковий проєкт з distributed counters.

## ADR-05. Запис у Distributed table синхронний

**Рішення:** `distributed_foreground_insert=1`, `async_insert=0`, no skip unavailable shards. **Перевага:** успішна відповідь означає підтвердження цільових shard writes, після чого можна комітити offsets. **Ціна:** нижча throughput/availability при проблемах із shard, можливий частковий фізичний запис та повторний batch; не атомарність між shards. **Альтернатива:** async distributed forwarding швидше підтверджує локальний queue, але зміщує delivery boundary і потребує окремого контролю черги та durability.

## ADR-06. PostgreSQL для метаданих, ClickHouse для подій

**Рішення:** polyglot persistence, OLTP/OLAP розділено. **Перевага:** transactional unique website registry, columnar analytical scans. **Ціна:** дві БД, різні драйвери/операції, немає cross-DB transaction/foreign key. **Альтернатива:** PostgreSQL-only — простіший deployment і сильніші транзакційні інваріанти; ClickHouse-only — незручний transactional registry. Не заявляти, що PostgreSQL повільніший, без реального порівняльного benchmark. Analytics read-only до event store — прагматичний shared read model, не database-per-service у строгому розумінні.

## ADR-07. Шардінг ClickHouse за websiteId

**Рішення:** hash website ID, рівноважні static shards. **Перевага:** усі події сайту локалізовані, прості query-time aggregations для сайту. **Ціна:** popular site створює hot shard; shard count не можна просто змінити без redistributing existing data; coordinator SPOF. **Альтернатива:** hash eventId або visitorId краще розподіляє великий сайт, але його queries охоплюють кілька shards. Не реалізовувати resharding/automatic migration у MVP. Дві shards — partitioning даних, не дві replicas.

## ADR-08. Kafka key = websiteId + visitorId

**Рішення:** статичні 6 partitions; key за відвідувачем у межах сайту, а не тільки websiteId. **Перевага:** один популярний сайт може використовувати кілька Kafka partitions; порядок append для одного ключа за незмінної конфігурації. **Ціна:** один активний visitor може бути hot key; немає global order та event-time order; максимум 6 active listener threads для group. **Альтернатива:** eventId key — більш рівномірний розподіл, але немає locality відвідувача. Kafka partition key і CH sharding key вирішують різні задачі.

## ADR-09. Poll-based batching замість поштучного або складного time/size buffer

**Рішення:** один Kafka poll batch → synchronous JDBC batch INSERT, configurable max 1000. **Перевага:** менше SQL operations, проста межа commit, bounded memory. **Ціна:** batch size залежить від потоку; при низькому трафіку маленькі inserts; latency batch write, retry amplification та можливі дублікати. **Альтернатива:** buffered batching з flush timer ефективніше за low load, але складніше offset coordination/shutdown. Не додавати внутрішню in-memory чергу, якщо не змінено spec.

## ADR-10. Query-time analytics замість pre-aggregation

**Рішення:** SELECT + GROUP BY + exact distinct над raw data. **Перевага:** проста модель, легко перевірити правильність, пізні події автоматично потрапляють до свого інтервалу після запису. **Ціна:** query latency/RAM зростають з обсягом і cardinality; ingestion та queries конкурують за CH resources; eventual consistency. **Альтернативи:** materialized views, real-time counters, HyperLogLog. Відкладено спеціально, оскільки викладацькі ускладнення ще не включено. Baseline дає еталон для майбутнього порівняння.

## ADR-11. JSON та Protobuf на HTTP, лише Protobuf усередині

**Рішення:** два еквівалентні wire formats на ingress, єдиний binary Kafka contract. **Перевага:** легкий ручний тест JSON, менший binary payload у багатьох сценаріях, експеримент з encoding без зміни downstream. **Ціна:** два parsers/validation tests, generated schema/build, Protobuf не self-describing. **Альтернатива:** JSON-only простіший; gRPC додає transport complexity без потреби. E3 порівнює HTTP encodings; він не є експериментом JSON-vs-Protobuf усередині Kafka. Якщо потрібно, окремий serialization microbenchmark можна додати пізніше.

## ADR-12. Немає synchronous website validation на ingestion path

**Рішення:** Collector перевіряє формат websiteId, не його існування. **Перевага:** відсутня залежність від PostgreSQL/Analytics, менше per-event I/O та latency. **Ціна:** можливі orphan events і підроблені website IDs; немає tenant isolation. **Альтернативи:** REST lookup per event (latency, coupling), cached registry (invalidation, stale cache), replicated auth metadata. Для синтетичного local-only MVP прийнятно; не відкривати публічно без auth, verification та quotas.

## ADR-13. Single-node Kafka, PostgreSQL; CH shards без replication

**Рішення для baseline 2×1 та контрольного 1×1:** одна копія даних у кожному shard, MergeTree без Keeper, single broker RF=1, single PG, single HAProxy та CH coordinator. **Перевага:** менше інфраструктурних компонентів і RAM, простий Compose. **Ціна:** SPOFs, втрата диска може означати data loss; sharding не дає failover. **Альтернатива:** replicated Kafka brokers, PostgreSQL replica, ReplicatedMergeTree + Keeper. У baseline replication не тестуємо і HA не заявляємо. Погоджене v2 розширення — окремий обов'язковий 1×2 experiment за ADR-19; воно не змінює default baseline і не реплікує Kafka/PostgreSQL.

## ADR-14. Точні часові межі та client-provided sessions

**Рішення:** event time для аналітики, receivedAt для ingestion measurements; UTC, `[from,to)`, max 31 days, sessionId надає клієнт. **Перевага:** детерміновані метрики, відсутність stateful sessionization/race. **Ціна:** довіра до timestamp та ID клієнта, дані можуть доповнюватися після запиту, немає coherent snapshot між endpoints. **Альтернатива:** server-time buckets, watermarks та автоматичне формування сесій — окремий наступний етап.

## ADR-15. Простота локального прототипу та bounded failure handling

**Рішення:** Docker Compose, no UI/auth, Spring MVC/JDBC, bounded requests, whole-batch retries, poison record stops consumer. **Перевага:** час на реальні distributed experiments замість операційної платформи та CRUD. **Ціна:** manual recovery для некоректного broker record, retry backlog, blocking I/O, невідтворюваність multi-host network behavior на одному ноутбуці. **Альтернативи:** DLT, circuit breakers, Kubernetes, reactive stacks, fully automated recovery. DLT потребує політики reprocessing і не повинен тихо втрачати події. У baseline poison message є видимим failure, а не silently dropped record.

## ADR-16. HAProxy OSS замість Nginx OSS

**Контекст:** потрібен тільки L7 HTTP load balancer для двох stateless Collector, не вебсервер. **Рішення:** HAProxy OSS, round-robin, активні HTTP readiness probes, без автоматичних повторів POST (див. 03). **Переваги:** вбудовані active health checks, автоматичне виключення та повернення backend, явне керування retries, просте спостереження за розподілом трафіку. **Ціна:** немає повноцінної роздачі статичних файлів як у Nginx; ліміт body забезпечує Collector; HAProxy сам є SPOF. Readiness detection не миттєвий, можливі in-flight errors. **Альтернатива:** Nginx OSS підтримує HTTP reverse proxy, round-robin, пасивну перевірку upstream та зручний body limit; active health checks у стандартному Nginx доступні в комерційному NGINX Plus або через додаткові рішення. Nginx доречний, якщо потрібні статичні ресурси, кешування чи інші web-server features. Обидва достатні для нормального ingress; вибір не заснований на непроведеному performance benchmark. Перегляд: якщо ingress має стати повноцінним вебсервером або потрібні інші gateway features.

## ADR-17. Apache Kafka замість RabbitMQ

**Контекст:** web event — незмінний факт, а не лише задача для одноразового виконання. **Рішення:** Kafka KRaft, topic `web-events.v1`, 6 partitions, RF=1, retention 72h, consumer group для Processor; гарантії та key у ADR-02/03/04/08. **Переваги:** replay у межах retention навіть після commit; незалежні consumer groups можуть читати один log із власними offsets; partitioning за ключем; природне batch consumption та вимірювання lag. Це дозволить пізніше додати нові обчислення, не змінюючи ingestion contract. **Ціна:** зберігаємо вже оброблені події, витрати диска; rebalancing, обмеження паралелізму кількістю partitions у звичайній group, offset-based commit замість індивідуального ACK. RF=1 не дає broker HA. **Альтернативи:** RabbitMQ classic/quorum queues підтримують acknowledgments, competing consumers, routing через exchanges, at-least-once за відповідної конфігурації. Для кількох незалежних обробників потрібні окремі queues/bindings; після ACK звичайна queue не надає replay. RabbitMQ Streams/Super Streams підтримують retained log, replay і partitioning, тому також є реальною альтернативою; її не відкидаємо на підставі моделі звичайних queues. Kafka вибрана через відповідність event-log workload, Spring Kafka та навчальні експерименти з consumer groups/partitions/lag, а не через неперевірену перевагу в RPS. Перегляд: якщо основною задачею стане work queue зі складною routing policy або індивідуальними ACK; replay тоді може бути менш важливим.

## ADR-18. ClickHouse замість Apache Druid або DuckDB

**Контекст:** потрібне серверне OLAP-сховище append-only подій для паралельних writers/readers, exact query-time analytics та явних експериментів зі static sharding. **Рішення:** ClickHouse MergeTree + Distributed table, два shards за websiteId, synchronous batch inserts через власний Processor. **Переваги:** колонкові scans/aggregations, SQL, контроль sharding key і топології; можна запустити базовий кластер із двох серверів без окремого Keeper за відсутності replication. **Ціна:** batching критичний для ефективності, exact distinct витрачає RAM/CPU, дедуплікація та узгодження Kafka commits — наша відповідальність; немає атомарного міжшардового запису або HA у MVP.

- **Apache Druid:** сильна альтернатива для clickstream та time-oriented real-time OLAP; має Kafka ingestion, ingestion-time rollup, сегментне розподілення, deep storage та незалежне масштабування компонентів. Kafka ingestion підтримує exactly-once ingestion у межах своєї моделі offsets/segments (не універсальна end-to-end гарантія від HTTP клієнта). Для нашого тижневого прототипу типовий Druid deployment потребує більше координації між логічними ролями (ingestion, query, segment management, metadata/deep storage); ролі можна суміщати. Нативний ingestion забирає частину навчальної роботи Processor. ClickHouse теж має нативний Kafka engine — свідомо не використовуємо його, щоб реалізувати batch, retries та commit boundary самостійно. Druid не відхиляється через неперевірену швидкодію; перегляд, якщо пріоритет — готова streaming ingestion/rollup або специфічні time-series queries.
- **DuckDB:** сильний embedded OLAP engine для локального аналізу, CSV/Parquet і offline benchmarks. Звичайний embedded режим має concurrent writers у межах одного процесу, а не еквівалент незалежних Spring Boot writers у нативний шардований кластер. Для нашої топології потрібні додаткові server/catalog/storage чи coordination рішення; сучасні розширення на кшталт Quack/DuckLake не є частиною базового embedded порівняння. DuckDB простіше запустити локально, але нативні distributed sharding/replication experiments не відповідають базовій моделі. Можна використати його окремо для offline аналізу, але не додавати runtime dependency у MVP.

**Перевірка:** E4/E5/E7 оцінюють обрану ClickHouse topology; не є benchmark ClickHouse vs Druid/DuckDB. Порівняння технологій тут якісне, не заявляємо виміряну перевагу. PostgreSQL для website metadata залишається без змін (ADR-06).

## ADR-19. Окремий обов'язковий replication experiment v2 (1×2)

**Рішення:** зберегти baseline 2×1 і локальний/контрольний 1×1; додати окремий 1×2 profile із ReplicatedMergeTree та одним ClickHouse Keeper (S06), ізольованими fresh volumes і незмінним integration contract 02 §4. У replicated shard `internal_replication=true`: Distributed layer пише одній доступній репліці, а ReplicatedMergeTree реплікує асинхронно. Один shard id/path, різні replica IDs; не робити подвійний INSERT.

**Гарантії:** synchronous INSERT (`async_insert=0`, `distributed_foreground_insert=1`, `skip_unavailable_shards=0`) не означає ACK двох реплік. Основний experiment — `insert_quorum=0` (перевірити effective setting), без обов'язкового quorum=2; convergence/lag перевіряються bounded polling та oracle після drain. Можлива block deduplication не є physical exactly-once: identity залишається `(website_id,event_id)`, immutable payload, logical counts через exact distinct. Відмова репліки не дає права на silent skip або commit failed batch.

**Перевага:** окремо досліджуємо replication/recovery, не змішуючи їх із sharding. **Ціна:** додаткова копія, ресурси та coordination; replication lag, ризик втрати ще не реплікованих даних, coordinator `clickhouse-1` та single Keeper — SPOF. Пряме читання surviving replica не є automatic JDBC/API failover. Production HA, strong consistency та zero data loss не заявляються. Quorum=2 знижує write availability при відмові однієї з двох реплік і є лише optional comparison. 2×2 — тільки stretch після 1×2, не реалізація S01 і не acceptance requirement.

**Ownership/перевірка:** Саша — storage definitions і S06/S10, Рінат — root Compose integration та writer/retry/offsets. T19–T22/E8 фіксують фактичну поведінку реплік, coordinator і Keeper; у S01 ці тести NOT RUN, інфраструктура не створюється. PostgreSQL/Kafka/HAProxy topology незмінні.

## Межі гарантій (коротко)

| Властивість | Baseline |
|---|---|
| HTTP 202 | Kafka підтвердила прийняття, не гарантія готової аналітики |
| Доставка | At-least-once за наявності збереженого log та відновлення pipeline |
| Логічна точність | Exact distinct за незмінними ID/payload після drain |
| Фізична дедуплікація | Немає |
| Ordering | Kafka append order per partition, не global/event-time order |
| Consistency | Eventual; немає cross-store transaction або global snapshot |
| Шардінг | Статичний, два шарди, одна копія на шард |
| Replication / HA | Не реалізовано |
| Security | Local demo only, без auth та tenant isolation |
| Performance | Вимірюється, цільовий RPS не гарантується |

Таблиця описує baseline. Для v2 1×2 replication є окремою обов'язковою вимогою ADR-19, а не твердженням про вже реалізовану HA; стан реалізації та NOT RUN — в implementation-notes-sasha.md.

## Технічні довідки для реалізації

Ці посилання допомагають перевірити API та налаштування після вибору pinned versions. Вони не є додатковими вимогами до продукту.

- Spring Kafka listener containers and offset commit modes: https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html
- Spring Kafka batch error handling: https://docs.spring.io/spring-kafka/reference/3.3/kafka/annotation-error-handling.html
- ClickHouse Distributed engine: https://clickhouse.com/docs/engines/table-engines/special/distributed
- ClickHouse settings (`distributed_foreground_insert`): https://clickhouse.com/docs/operations/settings/settings#distributed_foreground_insert
- ClickHouse exact distinct: https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqexact

- HAProxy active health checks: https://www.haproxy.com/documentation/haproxy-configuration-tutorials/reliability/health-checks/
- HAProxy retries and redispatch: https://www.haproxy.com/documentation/haproxy-configuration-tutorials/reliability/retries/
- RabbitMQ Streams: https://www.rabbitmq.com/docs/streams
- Apache Kafka documentation: https://kafka.apache.org/documentation/
- Apache Druid architecture: https://druid.apache.org/docs/latest/design/architecture/
- Druid Kafka ingestion: https://druid.apache.org/docs/latest/ingestion/kafka-ingestion/
- DuckDB concurrency: https://duckdb.org/docs/stable/connect/concurrency
