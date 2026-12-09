# Distributed Web Analytics — специфікація MVP

Версія: 2.0 · Статус: baseline 2×1 збережено; додано обов'язковий окремий replication experiment 1×2 (S01). Термін: 7 днів, 2 розробники.

## 1. Мета та межі

Розробити прототип розподіленої системи збору та аналітичної обробки подій відвідування вебсайтів. Система має приймати високий потік подій, асинхронно записувати їх до аналітичного сховища та надавати статистику через REST API. Навчальна мета — дослідити горизонтальне масштабування, асинхронну комунікацію, OLTP/OLAP, шардінг, формати кодування й поведінку системи під навантаженням.

Цільовий сценарій: до 1 000 модельних сайтів, навантаження від 100 до 10 000 подій/с (останнє — ціль експерименту, а не гарантований SLA). Сайт і відвідувач моделюються генератором; реальні сайти не потрібні. Доставка подій та коректність статистики важливіші за досягнення фіксованої цифри RPS.

### Обов'язково (P0)

- Реєстрація вебсайтів, отримання метаданих.
- Приймання PAGE_VIEW, CLICK, SESSION_START, SESSION_END, PURCHASE через JSON або Protobuf.
- Kafka як буфер; пакетний запис у ClickHouse; REST API для історичної аналітики за сайтом і часовим проміжком.
- Два інстанси Collector за HAProxy і два інстанси Processor в одній consumer group; конфігурація для запуску одного інстансу кожного.
- ClickHouse з двома шардами і однією копією кожного; окрема одновузлова конфігурація для порівняння.
- Метрики, інтеграційні та навантажувальні тести, документовані результати.

### За межами baseline

Автоматичне формування сесій, real-time aggregation, розподілені лічильники, race-condition експерименти зі спільним станом, Redis, outbox/inbox, exactly-once, атрибуція конверсій, складна аналітика воронок, auth/RBAC, UI, SDK, Kubernetes, динамічний resharding, реплікація БД у baseline та Kafka-кластер з кількома брокерами. У v2 реплікація ClickHouse обов'язкова лише як окремий experiment profile нижче; PostgreSQL і Kafka залишаються одновузловими. Не реалізовувати додаткові компоненти без зміни специфікації.

### Storage profiles v2 (shards × replicas)

| Профіль | Призначення | Локальний engine / Keeper |
|---|---|---|
| 2×1 | Default baseline, два рівноважні шарди без реплікації | MergeTree, без Keeper |
| 1×1 | Локальний vertical slice і контроль для порівнянь | MergeTree, без Keeper |
| 1×2 | Обов'язковий окремий v2 replication experiment (S06/S10) | ReplicatedMergeTree, один ClickHouse Keeper |
| 2×2 | Лише stretch goal; не реалізовувати в S01 | Поза обов'язковою реалізацією |

У 1×2 `internal_replication=true`: Distributed INSERT надсилається одній доступній репліці shard, решту забезпечує asynchronous replication. Обов'язкового `insert_quorum=2` немає; synchronous INSERT не означає синхронного запису обох реплік. `clickhouse-1` залишається єдиним JDBC coordinator endpoint; він і single Keeper — SPOF. Production HA, physical exactly-once та zero data loss не заявляються. Кожен профіль має окремі fresh volumes; логічний storage contract незмінний (02 §4). Схема архітектури нижче показує baseline 2×1.

## 2. Архітектура

Три логічні мікросервіси; HAProxy, Kafka та БД — інфраструктура, а не додаткові сервіси бізнес-логіки.

```mermaid
flowchart TD
    W[Websites / Load generator] -->|HTTP JSON / Protobuf| LB[HAProxy]
    LB --> C1[Event Collector 1]
    LB --> C2[Event Collector 2]
    C1 -->|Protobuf bytes| K[Kafka: web-events.v1]
    C2 -->|Protobuf bytes| K
    K --> P1[Event Processor 1]
    K --> P2[Event Processor 2]
    P1 -->|Synchronous batch INSERT| D[ClickHouse Distributed table]
    P2 -->|Synchronous batch INSERT| D
    D --- S1[Shard 1: events_local]
    D --- S2[Shard 2: events_local]
    O[Website owner / REST client] -->|HTTP JSON| A[Analytics API]
    A -->|JDBC| PG[PostgreSQL: websites]
    A -->|JDBC SELECT| D
```

Collector приймає події і публікує в Kafka. Processor читає їх і пише в ClickHouse. Analytics API незалежно читає ClickHouse та керує реєстром сайтів у PostgreSQL. Синхронні HTTP-виклики між мікросервісами відсутні. Сховище аналітичних подій належить pipeline; Analytics має read-only доступ до нього. PostgreSQL належить Analytics API. Не додавати таблиці метаданих до Collector/Processor.

| Зв'язок | Протокол / модель |
|---|---|
| Клієнт → HAProxy → Collector | HTTP POST; JSON або Protobuf; round-robin, active readiness checks |
| Collector → Kafka | Kafka producer; binary Protobuf; очікування broker ACK |
| Kafka → Processor | Consumer group; pull, batch, at-least-once |
| Processor → ClickHouse | JDBC HTTP, синхронний batch INSERT |
| Клієнт → Analytics API | HTTP REST, JSON |
| Analytics API → PostgreSQL | JDBC, транзакційні метадані |
| Analytics API → ClickHouse | JDBC SELECT через Distributed table |

## 3. Функціональні вимоги

| ID | Вимога | Пріоритет |
|---|---|---|
| FR-01 | Зареєструвати сайт та отримати серверний UUID | P0 |
| FR-02 | Отримати метадані сайту за UUID | P0 |
| FR-03 | Прийняти одну валідну подію JSON/Protobuf, відповісти після ACK Kafka | P0 |
| FR-04 | Відхилити невалідну подію до публікації | P0 |
| FR-05 | Асинхронно прочитати Kafka і записати події батчем у ClickHouse | P0 |
| FR-06 | Підрахувати загальну кількість подій, переглядів, унікальних відвідувачів, сесій та подій покупки | P0 |
| FR-07 | Отримати топ сторінок, часову динаміку переглядів і відвідувачів, розподіл переглядів за країнами | P0 |
| FR-08 | Повторна доставка незмінної події не збільшує логічні показники | P0 |
| FR-09 | Підтримати два шарди ClickHouse з маршрутизацією за websiteId | P0 |
| FR-10 | Зберігати можливість відновлення споживання після перезапуску Processor | P0 |

## 4. Нефункціональні вимоги

| ID | Вимога / спосіб перевірки |
|---|---|
| NFR-01 | Незалежне масштабування Collector і Processor; перевірка 1 vs 2 інстанси |
| NFR-02 | At-least-once за наявності збережених Kafka-даних, доступного сховища та відновленого споживача; не гарантія при втраті дисків/retention |
| NFR-03 | Eventual consistency: 202 не означає готовність аналітики; після повного drain дані збігаються з еталоном |
| NFR-04 | Вимірювані p50/p95/p99, accepted events/s, stored events/s, Kafka lag, error rate, CPU/RAM |
| NFR-05 | Відтворюваний локальний запуск Docker Compose; persistent volumes, healthchecks HAProxy та Compose, smoke test |
| NFR-06 | Всі дати UTC; параметризований SQL; обмеження запитів, timeouts, відсутність логування повних подій |
| NFR-07 | API та результати аналітики документовані; бізнес-метрики точні за умов незмінності eventId/payload |

## 5. Стек та структура

Стек: Kotlin/JVM, Java 21 toolchain для всіх модулів, Spring Boot 3.5.x (не обов'язково остання версія), Gradle Kotlin DSL, Spring MVC, Spring Kafka, JDBC, PostgreSQL, ClickHouse, Apache Kafka (KRaft), HAProxy, Protobuf, Micrometer/Prometheus, Grafana, Docker Compose, Gatling Java DSL із генерацією Protobuf у JVM. Фактичний стан R01: Analytics на Kotlin, event-contracts/Collector/Processor на Java 21; це наявне відхилення від Kotlin-вимоги AGENTS.md, зафіксоване для review, без переписування коду в S01. Поточні pins та межі перевірки сумісності зафіксовано в `docs/implementation-notes-sasha.md`; root version catalog веде Рінат. Не використовувати floating tags.

```text
web-analytics/
  AGENTS.md
  CLAUDE.md
  SPEC.md
  README.md                     # створити під час реалізації
  settings.gradle.kts
  build.gradle.kts
  gradle/                       # wrapper, version catalog
  event-contracts/              # .proto, generated classes, DTO validation
  event-collector/               # Spring Boot application
  event-processor/               # Spring Boot application
  analytics-service/             # Spring Boot application, Flyway PG migrations
  load-tests/                    # Gatling simulations and oracle
  infra/                         # haproxy, Kafka init, ClickHouse SQL/config, metrics
  compose.yaml
  compose.single.yaml            # overlay: 1 collector, 1 processor
  compose.clickhouse-single.yaml # overlay: one local shard; fresh environment
  compose.clickhouse-replicated.yaml # planned S06: separate 1×2 + Keeper, fresh volumes
  .env.example
  docs/
```

Базовий package: `com.example.webanalytics` з підпакетами `contracts`, `collector`, `processor`, `analytics`. Для кожного сервісу достатньо простого поділу на transport/controller, application/service, infrastructure/repository; не будувати зайві framework layers. Shared module не залежить від сервісів; немає спільної бізнес-БД.

Storage ownership: Саша — `analytics-service`, storage DDL/init/config та окремі storage overlays; Рінат — root Gradle/Compose/README, event-contracts/Collector/Processor і підключення storage definitions. S01 змінює лише документацію за прямим дорученням користувача; інфраструктура та S02 тут не реалізуються.

## 6. Нормативні документи

- [HTTP та Kafka контракти](docs/01-contracts.md)
- [Сервіси, моделі даних і запити](docs/02-services-and-storage.md)
- [Інфраструктура та спостережуваність](docs/03-infrastructure.md)
- [Тестування, критерії готовності, план робіт](docs/04-testing-and-acceptance.md)
- [Прийняті trade-offs і обмеження](docs/05-tradeoffs.md)
