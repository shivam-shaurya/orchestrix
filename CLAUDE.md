# Orchestrix repository instructions

Read `ORCHESTRIX_MASTER_PROMPT.md`, `docs/ARCHITECTURE.md` and relevant `docs/adr/` before any substantive implementation. The master prompt is the intended specification; the architecture document is the canonical verified current state. If they conflict, explain the discrepancy and update through a recorded decision rather than quietly changing the scope.

- Work in small, reviewable milestones; implement core scheduling, durable transitions, worker claims, leases, fencing and retry behavior ourselves. Keep Java domain logic independently testable. No workflow engine dependency.
- Preserve user work. Inspect git status and diffs; do not overwrite unrelated changes or push/deploy without approval.
- Explain concurrency assumptions, transaction order, failure semantics and trade-offs. Never imply exactly-once external execution, high availability or production readiness without proof.
- For every meaningful change, run relevant tests and update `docs/ARCHITECTURE.md` current state and dated history (or state no architecture change in milestone summary), `CHANGELOG.md`, ADRs, API/schema/benchmark docs as relevant. Documentation updates are part of the same change. Never remove prior history; supersede decisions explicitly.
- Mark planned, in progress, implemented and verified separately. Include evidence (commands, observed results, relevant code/test files). Never fabricate test results, metrics, dates of changes, commit hashes or deployment status.
- Use bounded demo workloads, registered handlers, synthetic data, restricted failure controls and no direct web-facing host/container management access. No arbitrary code or URLs in public demo.
- At milestone end report changes, verification, known risks, doc updates, next steps and interview learning points. Stop at milestone boundary unless instructed otherwise.

## Build commands (verified 2026-12-05)

- No JDK 21 is installed locally. Run Gradle with JDK 25: `export JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-25.jdk/Contents/Home` (ADR-0003). Code must still compile with `--release 21`.
- `./gradlew build` compiles and runs all tests. `./gradlew :engine-core:runLocalDemo` runs the synthetic local demo.
- `engine-core` must stay free of Spring, SQL and serialization dependencies.
- Integration tests (`orchestrator/src/test/**/*IT.java`, `integration-tests/`) use embedded PostgreSQL 18 binaries, not Docker (ADR-0005). `integration-tests` launches real orchestrator and worker JVMs; process logs are in `integration-tests/build/it-logs/`.
- Docker Desktop is installed (since 2026-12-05), but its CLI is not on PATH: use `/Applications/Docker.app/Contents/Resources/bin/docker`. Run `docker compose up --build -d` with `.env` (never commit `.env`).
- To check Java 21 at runtime, run `./gradlew build` inside `eclipse-temurin:21-jdk-noble` as a non-root user (embedded PostgreSQL refuses to run as root).
- `./gradlew :orchestrator:devPostgres` starts a local DB on :54329. Then use `./gradlew :orchestrator:bootRun` plus `./gradlew :worker:run`.
- The orchestrator never executes handlers (ADR-0007). Handlers live in `worker`; the orchestrator only validates against `orchestrix.task-types`.
- Every run-state mutation must lock the `workflow_runs` row first and go through `RunStore` / `WorkflowRun` (ADR-0006). Never update `task_runs` outside that path. That includes lease renewal and reaping (ADR-0008).
- Spring tests disable the lease reaper (`DatabaseTest`). Drive expiry by moving `lease_expires_at` / `attempt_deadline` in SQL and calling `RunStore.reapExpired`. Multi-process tests start the orchestrator with a 2 s lease and use `ORCHESTRIX_WORKER_FAULTS` on workers.
- Jackson 3 rejects missing primitive fields in records. New optional protocol fields must be boxed (for example `Boolean retryable`) so older clients keep working.
- Console (`ui/`): Node is not installed on the host. Run npm inside the pinned image `node@sha256:454d0b047f8c94058fee4e5c4c05c6ff84eb61989321c334cbb6f343f295a9eb` as the host user (`-u $(id -u):$(id -g) -e HOME=/tmp -v $PWD/ui:/app -w /app`). Gate: `npm run typecheck && npm test && npm run build`. The console must show only server state (ADR-0009): no client-side simulation of recovery, and countdowns come from `serverTime`.
- Demo controls (`/api/v1/demo`) stay disabled by default. Faults reach only workers started with `ORCHESTRIX_WORKER_ACCEPT_DEMO_FAULTS=true`, and they are delivered as heartbeat commands. Never add Docker-socket or host process control to a web-facing service.
- When you add or change a public route, update `orchestrator/src/main/resources/static/openapi.yaml`; `OpenApiContractIT` fails otherwise.
- A browser smoke test of the Compose stack can run in `mcr.microsoft.com/playwright:v1.65.2-noble` on the `orchestrix_orchestrix` network against `http://ui:8080`. It is manual and not in CI.
- Metrics (M6, ADR-0010): record scheduler metrics through `RunMetrics.Batch` and `commit()`, which publishes on `afterCommit`. Never increment a meter directly inside transaction code, because a rolled-back transition must count nothing (`MetricsIT`). Tags stay low-cardinality: never use a run, task or worker id as a tag. `RunStore` takes a `RunMetrics` bean (Spring-wired everywhere; nothing constructs `RunStore` by hand).
- Regression suite: `RandomizedScheduleIT` (seeded random schedules against an oracle; prints per-seed stats) and `DatabaseOutageIT` (stops and restarts PostgreSQL under load) must keep passing. When you change claim, report, renewal or reap logic, also run the oracle test with a deliberately broken check to confirm it still catches the bug.
- Benchmarks: `./gradlew :benchmarks:bench` (full, about 15 min) or `:benchmarks:benchSmoke` (about 1 min). Options: `-Pscenarios=a,b`, `-Pout=dir`, `-Pseed=n`. Results go to `benchmarks/results/<UTC stamp>-<suite>/`. Never delete or edit a results directory; add a note file next to it instead (see `20261205-123031-full/ANOMALIES.md`). On macOS the harness holds `caffeinate -i`, and it flags any trial whose wall-clock time exceeds its monotonic time (`hostSuspendedMs`). Keep the laptop on power and do not close the lid. Update `docs/BENCHMARKS.md` from the raw files only.
- `scripts/demo.sh up|stop|reset` is the one-command Compose demo. It creates `.env` with random secrets only if `.env` is missing. Never read, print or overwrite an existing `.env`.
