# Test-only ClickHouse fixtures

These files exist **only** for Processor integration tests (Testcontainers). They are copied from
docs/02 §4 and are **not** the project's storage DDL/config: storage init, users and the real cluster
configuration are owned by the storage/analytics part (Sasha) and live outside this module. Replace these
fixtures with the real init scripts once they exist, so the tests run against the production schema.
