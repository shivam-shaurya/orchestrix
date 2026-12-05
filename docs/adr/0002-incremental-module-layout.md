# ADR-0002: Add Gradle modules at the milestone that first needs them

- Status: Accepted; amended by ADR-0005 (integration tests stay in `orchestrator/src/test` until M3)
- Date: 2026-12-05
- Milestone: M0

## Context

The specification suggests the modules `engine-core`, `orchestrator`, `worker`, `contracts` and `integration-tests`. It also says to avoid speculative boilerplate, and it allows a simpler layout if the decision is recorded.

## Decision

The target layout is unchanged. Modules are created only when the milestone that first needs real code in them starts:

| Module | Created in | Purpose |
|---|---|---|
| `engine-core` | M0/M1 (exists) | Pure domain: DAG, state machines, readiness, local executor |
| `orchestrator` | M2 | Spring Boot API, persistence, scheduler, reaper |
| `integration-tests` | M2 | Testcontainers PostgreSQL tests |
| `contracts` | M3 | Worker protocol DTOs shared by orchestrator and worker |
| `worker` | M3 | Worker JVM, handler hosting, bounded execution |

## Consequences

- M0 builds only `engine-core`, so there are no empty Spring Boot modules and no unverified framework versions.
- Module boundaries for M2 and M3 remain a plan, not a fact, until those milestones land.
