# ADR-0001: Core architecture choices

- Status: Accepted
- Date: 2026-12-05
- Milestone: M0

## Context

`ORCHESTRIX_MASTER_PROMPT.md` proposes a database-backed DAG engine with independent workers. The baseline `docs/ARCHITECTURE.md` listed these as "initial proposals (not finalized ADRs)". M0 needs them accepted (or revised) so that M1 to M3 build in one direction.

## Decision

1. **Scheduling, claims, leases, fencing, retries and recovery are implemented in this codebase.** No Temporal, Airflow, Quartz, Celery, BullMQ or managed workflow engine as the execution core.
2. **PostgreSQL is the only durable store and the work queue** (claims via `SELECT … FOR UPDATE SKIP LOCKED`, from M2/M3). No message broker in v1.
3. **Modular-monolith control plane** (API, engine, scheduler and reaper in one JVM). Workers are separate JVMs that pull work over the network.
4. **REST first** for the worker protocol and public API; gRPC only if measurements show a need.
5. **Pure domain core.** DAG validation, the state machines and readiness logic live in `engine-core` with no Spring, SQL or serialization dependencies, so they can be unit-tested without infrastructure.

## Alternatives considered

- *Broker (Kafka/RabbitMQ/Redis) for dispatch*: decouples dispatch from storage but needs a second durable system kept consistent with PostgreSQL (dual-write problem). Rejected for v1.
- *Microservice control plane*: more deployment and network failure modes with no benefit at this scale.
- *Adopting an existing engine*: would hide exactly the mechanisms the project exists to demonstrate.

## Consequences

- PostgreSQL and the single control plane are availability single points of failure. This gives recovery after restart, not high availability.
- Queue throughput is bounded by PostgreSQL row locking. It must be measured in M6, not assumed.
- One transactional store keeps state transitions atomic without distributed transactions.
