# ADR-0005: Real PostgreSQL from embedded binaries for tests and local dev (no Docker)

- Status: Accepted; amended by ADR-0007 (multi-process tests, Compose deployment, arm64 binaries)
- Date: 2026-12-05
- Milestone: M2
- Amends: ADR-0002 (where integration tests live, and when)

## Context

The specification asks for JUnit 5 with **Testcontainers** for database tests. On 2026-12-05 the development machine has no Docker, Podman, Colima or OrbStack, and no local PostgreSQL. Testcontainers needs a container runtime. M2's gate (deduplicated submission, restart resume, atomic dependency updates) cannot be checked meaningfully against an in-memory database such as H2: it depends on PostgreSQL-specific behaviour (`FOR UPDATE SKIP LOCKED`, `ON CONFLICT`, advisory locks, `jsonb`, triggers, and READ COMMITTED re-check semantics).

## Decision

- Tests use **`io.zonky.test:embedded-postgres` 2.2.3**. It unpacks official PostgreSQL server binaries, pinned through `embedded-postgres-binaries-bom` **18.7.0** (PostgreSQL 18.x), and runs a real `postgres` server process. No Docker is involved. One server is started per test JVM, and each test class or application context gets a fresh database on it (`TestDatabases`).
- `RunStoreIT.runsAgainstRealPostgres` asserts that the server version starts with `18.`, so tests can't silently run against something else.
- Local development uses the same binaries: `./gradlew :orchestrator:devPostgres` starts PostgreSQL on port 54329 with a persistent data directory (`orchestrator/build/dev-postgres`).
- Integration tests live in `orchestrator/src/test` for now (`*IT` classes). A separate `integration-tests` module (ADR-0002) is deferred until multi-process tests (M3) need one.
- Testcontainers and Docker Compose return in M3, which needs containers for independent worker processes anyway. CI (GitHub-hosted Ubuntu) can run either.

## Alternatives considered

- *Install Docker first*: blocks M2 on machine setup outside the repository. It remains the plan for M3.
- *H2 in PostgreSQL mode*: doesn't implement `SKIP LOCKED` semantics, advisory locks or `jsonb` faithfully, so the concurrency evidence would be worthless.
- *Mocking JDBC*: tests nothing about transactions or locking.

## Consequences

- The tests exercise a real PostgreSQL 18 server, but not a containerised one. Server configuration is zonky's default: trust auth on localhost, small shared buffers.
- Binaries are platform-specific Maven artifacts. Platforms other than macOS arm64 and Linux amd64 have not been tried.
- `devPostgres` is a development convenience only and is not a deployment mechanism.

## Amendment (2026-12-05, M3)

- zonky's default binary artifacts are `darwin-amd64`, `linux-amd64`, `linux-amd64-alpine` and `windows-amd64`. The darwin-amd64 artifact contains a universal (x86_64 + arm64) Mach-O, so it already ran natively on Apple Silicon. Linux arm64 has no default artifact: tests failed there with "Missing embedded postgres binaries". Both `embedded-postgres-binaries-linux-arm64v8` and `-darwin-arm64v8` are now explicit test dependencies.
- Docker became available on 2026-12-05 during M3. It is used for the Compose deployment and to run the test suite on JDK 21, but database tests still use embedded binaries.
