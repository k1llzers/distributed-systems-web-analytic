# 01. Контракти HTTP і Kafka

Нормативний документ. HTTP base path `/api/v1`. JSON у camelCase, UTF-8, дати ISO 8601 UTC (`Z`), максимум 3 цифри дробової частини секунди; інтервали `[from, to)`. У JSON всі UUID — канонічні lowercase strings. Усі приклади даних синтетичні.

## 1. Website API (Analytics Service)

### POST /api/v1/websites

Content-Type: application/json

```json
{"name":"Demo shop","domain":"shop.example.com"}
```

`name`: 1–120 символів після trim. `domain`: лише ASCII hostname (DNS labels, lowercase після trim, 1–253 символи; без схеми, порту, path, query; IP не підтримувати). Один domain на один сайт, case-insensitive через нормалізацію. Сервер створює random UUID, `createdAt` від server clock UTC.

Успіх: `201 Created`, header `Location: /api/v1/websites/{websiteId}`.

```json
{"websiteId":"11111111-1111-4111-8111-111111111111","name":"Demo shop","domain":"shop.example.com","createdAt":"2026-12-07T12:00:00Z"}
```

Повтор домену → `409 WEBSITE_ALREADY_EXISTS` (атомарно, на основі unique constraint); API створення не є ідемпотентним. `GET /api/v1/websites/{websiteId}` повертає 200 та той самий об'єкт або 404. Список, редагування, видалення сайтів — поза MVP.

## 2. Event API (Collector)

`POST /api/v1/events` — одна подія на запит. Підтримувані Content-Type: `application/json` та `application/x-protobuf`; формат визначати за Content-Type, а не sniffing. Protobuf payload — серіалізований `WebEvent`, без length prefix/gRPC envelope. Request body ≤ 16 KiB для обох форматів. Немає HTTP bulk endpoint у baseline.

```json
{
  "eventId":"22222222-2222-4222-8222-222222222222",
  "websiteId":"11111111-1111-4111-8111-111111111111",
  "visitorId":"33333333-3333-4333-8333-333333333333",
  "sessionId":"44444444-4444-4444-8444-444444444444",
  "eventType":"PAGE_VIEW",
  "pagePath":"/products/phone",
  "country":"UA",
  "deviceType":"MOBILE",
  "timestamp":"2026-12-07T12:00:01.123Z"
}
```

| Поле | Тип | Обмеження |
|---|---|---|
| eventId | UUID | Required, non-nil; генерує клієнт, незмінний при retry; унікальний у межах сайту |
| websiteId | UUID | Required, non-nil; генерує Website API; Collector перевіряє тільки формат |
| visitorId | UUID | Required, non-nil; псевдонім відвідувача, створений клієнтом; scope = сайт |
| sessionId | UUID | Required, non-nil; задає клієнт; scope = сайт і відвідувач; автоматичного визначення сесій немає |
| eventType | enum | PAGE_VIEW, CLICK, SESSION_START, SESSION_END, PURCHASE |
| pagePath | string | Required для всіх типів; 1–512 UTF-8 bytes, починається з `/`, без query, fragment, control chars; exact case-sensitive grouping, без URL normalization |
| country | string | Optional; ISO 3166-1 alpha-2 або `ZZ`; uppercase; absent/null/empty → `ZZ`; перевірити формат `[A-Z]{2}` (без повного довідника країн) |
| deviceType | enum | Optional: DESKTOP, MOBILE, TABLET, UNKNOWN; absent/null → UNKNOWN; інші значення невалідні |
| timestamp | instant | Required; UTC, epoch ms у Protobuf, event time; від 1970-01-01T00:00:00Z до server now + 5 min; точність ms |

Всі required поля повинні бути задані. Нульовий timestamp Protobuf технічно є валідною датою epoch, тому використати `optional` та перевіряти presence. Не приймати `receivedAt` від клієнта; Collector додає server ingestion time. Невідомі JSON fields → 400; невідомі protobuf fields дозволені для forward compatibility, але ігноруються при канонізації v1. Невідомі значення enum → 400. Не використовувати `UNSPECIFIED` як бізнес-тип.

Collector не робить DB lookup для `websiteId`; валідний UUID невідомого сайту може бути прийнятий. Analytics повертає 404 для незареєстрованого сайту незалежно від наявності подій. Це свідомий trade-off, не security guarantee. Генератор використовує лише зареєстровані сайти.

Успіх обох форматів: `202 Accepted`, `Content-Type: application/json`:

```json
{"eventId":"22222222-2222-4222-8222-222222222222","status":"ACCEPTED"}
```

202 означає Kafka ACK, не наявність у ClickHouse. При timeout результат публікації може бути невідомим. Клієнт повторює ідентичну логічну подію з тим самим eventId; повторна успішна публікація допустима. Заборонено змінювати payload, timestamp чи websiteId для того самого eventId у межах сайту; conflicting duplicates у MVP не детектуються і не мають гарантованого аналітичного результату.

## 3. Protobuf schema (shared module)

Path: `event-contracts/src/main/proto/web_event_v1.proto`.

```proto
syntax = "proto3";
package webanalytics.v1;
option java_package = "com.example.webanalytics.contracts.proto";
option java_multiple_files = true;

message WebEvent {
  string event_id = 1;
  string website_id = 2;
  string visitor_id = 3;
  string session_id = 4;
  EventType event_type = 5;
  string page_path = 6;
  string country = 7;
  DeviceType device_type = 8;
  optional int64 timestamp_ms = 9;
}

enum EventType {
  EVENT_TYPE_UNSPECIFIED = 0;
  PAGE_VIEW = 1;
  CLICK = 2;
  SESSION_START = 3;
  SESSION_END = 4;
  PURCHASE = 5;
}

enum DeviceType {
  UNKNOWN = 0;
  DESKTOP = 1;
  MOBILE = 2;
  TABLET = 3;
}

message IngestedEvent {
  WebEvent event = 1;
  optional int64 received_at_ms = 2;
}
```

JSON mapping реалізувати через explicit DTO + mapping, не через JSON-format Protobuf (назва `timestamp` та формат відрізняються). Після валідації обидва input formats перетворюються на однаковий canonical `WebEvent`, country/device defaults включено. Не повторно використовувати field numbers; breaking change потребує v2 topic/contract.

## 4. Kafka contract

- Topic: `web-events.v1`; 6 partitions, replication factor 1; retention 72h; cleanup.policy=delete. Створити явно, auto topic creation вимкнути.
- Key: UTF-8 string `<websiteId>:<visitorId>`, canonical lowercase. Один visitor на одному сайті має той самий ключ. Зміна числа партицій під час тесту заборонена; Kafka ordering лише в межах partition за порядком append, а не за event time.
- Value: `IngestedEvent.toByteArray()`. `StringSerializer` + `ByteArraySerializer`, відповідні deserializers у Processor. Одна Kafka record = одна подія. Не додавати JSON envelope або schema registry.
- Consumer group: `web-event-processors-v1`; обидва Processor використовують однаковий group ID. `auto.offset.reset=earliest`, `enable.auto.commit=false`. Див. гарантії в 02.

## 5. Analytics API

Усі endpoints повертають 200 JSON, якщо сайт існує. Для кожного запиту обов'язкові `from` та `to` як UTC instants; `from < to`, range ≤ 31 дні, `from >= epoch`, `to <= now + 5 min`. Верхня межа виключна. Дати URL-encode за необхідності. Не повертати 404 для зареєстрованого сайту без подій. Відсутність подій — zero counts або `[]`. Сайт перевірити в PostgreSQL до ClickHouse query.

### GET /api/v1/analytics/{websiteId}/summary?from=...&to=...

```json
{"totalEvents":1000,"pageViews":750,"uniqueVisitors":300,"sessions":350,"purchaseEvents":25}
```

### GET /api/v1/analytics/{websiteId}/top-pages?from=...&to=...&limit=10

`limit`: default 10, allowed 1..100. Тільки PAGE_VIEW. Order views DESC, pagePath ASC.

```json
{"items":[{"pagePath":"/products/phone","views":120},{"pagePath":"/","views":90}]}
```

### GET /api/v1/analytics/{websiteId}/traffic?from=...&to=...&granularity=hour

`granularity`: `hour` (default) або `day`; UTC calendar buckets. Лише непорожні buckets; не заповнювати пропуски нулями. Перший/останній bucket може бути неповним. Unique visitors для всіх event types, pageViews тільки PAGE_VIEW. Order bucket ASC.

```json
{"items":[{"bucketStart":"2026-12-07T12:00:00Z","pageViews":120,"uniqueVisitors":80}]}
```

### GET /api/v1/analytics/{websiteId}/countries?from=...&to=...

Тільки PAGE_VIEW, групування за `country`; `ZZ` включається як unknown. Order views DESC, country ASC.

```json
{"items":[{"country":"UA","views":120},{"country":"ZZ","views":5}]}
```

`totalEvents`, `pageViews`, `uniqueVisitors`, `sessions`, `purchaseEvents`, `views` — non-negative 64-bit integers. Дані не є глобальним атомарним snapshot: різні запити під час ingestion можуть бачити різні набори подій. Немає pagination крім top-pages limit. Немає endpoint для raw PII або event lookup.

## 6. Помилки

Уніфікована відповідь сервісу (не проксі) `application/json`:

```json
{"code":"VALIDATION_ERROR","message":"Request validation failed","details":[{"field":"eventId","message":"Must be a non-nil UUID"}]}
```

`details` — array (може бути порожнім), без stack trace/секретів/повного payload. Обов'язкові code/message. HTTP status визначає категорію.

| HTTP | Code | Умова |
|---|---|---|
| 400 | VALIDATION_ERROR | Поля, UUID, query params, interval invalid |
| 400 | MALFORMED_BODY | Синтаксично невалідний JSON/Protobuf |
| 404 | WEBSITE_NOT_FOUND | Сайт не зареєстровано (Analytics) |
| 409 | WEBSITE_ALREADY_EXISTS | Домен вже зареєстровано |
| 413 | PAYLOAD_TOO_LARGE | Body > 16 KiB (Collector) |
| 415 | UNSUPPORTED_MEDIA_TYPE | Unsupported Content-Type |
| 503 | KAFKA_UNAVAILABLE | Публікація не підтверджена (timeout/broker error) |
| 503 | STORAGE_UNAVAILABLE | PostgreSQL або ClickHouse недоступний / query timeout |
| 500 | INTERNAL_ERROR | Unexpected error; не розкривати internals |

HAProxy може повернути 502/503/504 без цього JSON; клієнт обробляє HTTP status. Ліміт body та JSON-помилка 413 — відповідальність Collector, включно з chunked requests. HAProxy не повторює POST автоматично. Для Collector 503/502/504 або network timeout — retry з backoff і тим самим eventId. Для інших 4xx retry без виправлення запиту не виконувати.
