# Distributed Web Analytics — instructions for coding agents

## 1. Authority and scope

Implement the baseline MVP described in `SPEC.md` and `docs/`. These documents are normative for this repository. Read all of them before changing code. The project is a one-week university prototype for two developers, not a production SaaS. Explanations in the specification are in Ukrainian; code, API identifiers, tests and commits use English.

- `SPEC.md` — product scope, architecture, requirements and repository structure.
- `docs/01-contracts.md` — HTTP and Kafka contracts, validation, error semantics.
- `docs/02-services-and-storage.md` — service behavior, delivery guarantees, database schemas and query semantics.
- `docs/03-infrastructure.md` — local deployment, configuration, operational behavior and observability.
- `docs/04-testing-and-acceptance.md` — tests, experiment protocol, acceptance and implementation plan.
- `docs/05-tradeoffs.md` — accepted architectural decisions, limitations and future work.

Do not implement sessionization, real-time counters, distributed locking, Redis, outbox, Kafka Streams, approximate counters, authentication, frontend, production multi-tenancy, or additional microservices. Do not silently expand scope or replace technologies. In case of an actual conflict in requirements, document the conflict and choose the smallest solution that preserves observable contracts and delivery guarantees; flag the decision for review. The specific contract/data documents take precedence over general descriptions.

## 2. Implementation rules

- Kotlin/JVM, Java 21, Spring Boot 3.5.x, Gradle Kotlin DSL. Use compatible, pinned dependency and Docker image versions; no `latest`. Use stable Java APIs and Spring MVC. Use Spring Kafka and JDBC. Do not add reactive frameworks without an explicit decision.
- All three services must be independently runnable and have separate Spring Boot entry points. Shared module contains only wire contracts and pure validation/serialization helpers, not service internals or persistence.
- JSON and Protobuf must represent the same event semantics; Kafka values are always Protobuf bytes. Never send JSON into the event topic.
- Return HTTP 202 only after Kafka acknowledges the record; do not claim that it is already in ClickHouse. Never commit a Kafka batch before successful synchronous storage of every valid record in it. Do not swallow failed writes or silently discard records.
- Keep raw data append-only; exact logical counts use event IDs. No stateful deduplication service or exactly-once claims.
- Use prepared statements, bounded inputs/timeouts, UTC, explicit testable validation and centralized error mapping. No personal data or full event payloads in logs.
- Use HAProxy OSS for HTTP load balancing: round-robin, active Collector readiness checks, no transparent POST retries. Enforce the 16 KiB body limit in Collector, including chunked requests. Do not introduce Nginx or alternate brokers/databases without a spec change.
- Keep infrastructure reproducible. Configuration belongs in environment variables and Docker Compose; provide `.env.example`, no real secrets. Make actual integration tests exercise real Kafka, PostgreSQL and ClickHouse, not only mocks.
- Prefer straightforward code over generic abstractions. Do not build all optional extensions before the required vertical slice works.

## 3. Workflow

1. Inspect repository state; if empty, scaffold modules and the Gradle wrapper.
2. Implement one vertical slice: register site → accept event → Kafka → ClickHouse → analytics query.
3. Add the second encoding, second collector/processor instances, two-shard topology and failure handling.
4. Implement tests and reproducible load scenarios. Run relevant tests after each increment. Never fabricate performance results or claim unexecuted tests passed.
5. Update README with exact startup, smoke-test, load-test and teardown commands. Record deviations from this spec in `docs/implementation-notes.md` with reasons and outstanding risks.

For Claude Code, put a root `CLAUDE.md` containing `@AGENTS.md` (provided with this package). The agent should also read the normative documents listed above.
