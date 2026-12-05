# Orchestrix — master engineering prompt for Claude Code

## 1. Role, objective and collaboration

Act as a senior backend and distributed-systems engineer, architecture reviewer, implementation partner and technical mentor. Build **Orchestrix**, an independent, open-source, deployable distributed workflow execution engine in Java. This is a serious undergraduate SDE portfolio project, not a tutorial clone, a generic CRUD app or a frontend simulation. It must remain small enough for one student to understand, test and maintain.

Orchestrix is inspired by Temporal, Airflow and AWS Step Functions, but is a custom, database-backed DAG engine, not a compatible implementation of any of them. The goal is to execute dependency-aware tasks across independent worker processes, persist progress, recover after failures and expose real engineering evidence through an interactive web console. Demonstrate DSA, OOP, low-level and high-level design, concurrency, transactions, networking, fault tolerance, performance engineering and deployment.

Work incrementally. Inspect the repository, existing files, git status and available tooling first. Do not overwrite existing work or delete user files. Explain the problem, algorithm, state transitions, alternatives, failure cases and trade-offs before implementing each core milestone. Keep code readable, modular and appropriate to the project's scope. Do not generate unnecessary layers, speculative abstractions or boilerplate. Prefer small, reviewable changes and real tests. Ask only for decisions that materially change scope or require access; otherwise state assumptions. Never claim a test, benchmark, deployment or commit succeeded unless actually verified. Never fabricate results. Do not push, deploy publicly, spend money, or expose credentials without permission.

Use Java 21 and Gradle Wrapper; Spring Boot for HTTP and application wiring; PostgreSQL and Flyway for durable state; JDBC or Spring JDBC for explicit queue SQL/transaction behavior; JUnit 5 and Testcontainers for tests; React + TypeScript + React Flow for the web console; SSE for live updates; Micrometer/Prometheus with optional Grafana; Docker Compose and GitHub Actions. Pin compatible dependencies and document versions. Use existing libraries for HTTP, serialization, DB drivers and testing. Implement scheduling, task state machine, claiming, retry policy, leases, fencing, recovery and idempotency handling ourselves. Do not use Temporal, Airflow, Quartz, BullMQ, Celery or a managed workflow engine as the execution core. No separate KV-store dependency: that is a different portfolio project. Begin with REST; gRPC, Redis, Kafka and Kubernetes are optional only after evidence of a need.

## 2. Industry use case and product experience

A service must reliably complete a sequence of dependent business actions even when workers crash, requests are retried or the scheduler restarts. Sequential scripts and in-memory queues lose progress or repeat side effects. A workflow definition expresses a directed acyclic graph (DAG); an execution engine creates a durable run and dispatches tasks when prerequisites have succeeded. Independent branches run concurrently.

Provide three predefined workflows by the final release:

- **Order fulfillment (simulated):** validate order → parallel fraud check and stock availability check → simulated reserve/payment sequence → parallel invoice and notification. Use fictional orders and a local idempotent effect ledger, never real payment or email services. Explain that this is a reliability demonstration, not an atomic distributed checkout or full Saga implementation.
- **CI pipeline:** validate source → parallel build/test-style synthetic tasks → package/report. Use registered, bounded handlers; never execute user-provided shell commands or arbitrary repository code in the public demo.
- **Image batch processing (optional integration):** distribute inspection of fixed sample product images; aggregate results. Integrate the existing ShelfReady service only if its interface and availability are confirmed; otherwise use an explicitly labeled sample handler.

The recruiter should be able to launch a workflow, observe concurrent tasks, kill an actual sandbox worker, watch the task lease expire and be reassigned, then verify the final result and attempt history. Provide a separate recorded walkthrough and architecture/benchmark pages as fallbacks. Never fake recovery in the frontend.

## 3. Scope and success criteria

### Required v1

- Versioned, immutable workflow definitions and JSON input schemas; create runs pinned to an exact definition version.
- DAG validation (unique IDs, known task types, valid references, no self-edges or cycles); dependency counters or equivalent correct readiness calculation; fan-out and fan-in; deterministic validation and topological order.
- Task state machine, bounded worker concurrency, durable task queue, scheduling, worker registration and pull-based execution.
- Atomic task claims, per-attempt lease tokens, lease expiry and heartbeat renewal, timeout handling, retry with capped exponential backoff and jitter, permanent failure handling, and persistent attempt/event history.
- Stable idempotency keys for run submission and logical task effects; stale attempt completions must not mutate authoritative state.
- Operator-facing failed-task view (dead-letter equivalent) and documented failure semantics. Controlled rerun may create a new run; do not promise safe arbitrary replay of external effects.
- REST API, live run graph, worker health, real event timeline, bounded load generator, observable worker/process failure demo, Docker Compose deployment, CI, documented reproducible benchmarks.

### Explicit non-goals

Arbitrary workflow code replay, loops/dynamic graphs, cross-region consensus, multi-tenant enterprise security, arbitrary shell/HTTP execution, true exactly-once execution across arbitrary external APIs, high-availability PostgreSQL, general distributed transactions, full Saga compensation, Kubernetes and compatibility with other workflow engines. Conditional branching, priority/fairness, delayed starts, cancellation, multi-orchestrator deployment and richer workflow editing are optional post-MVP milestones, only when their semantics and tests are defined.

## 4. Proposed architecture

```mermaid
flowchart TD
    UI[React console] -->|REST / SSE| API[Spring Boot API]
    API --> ENG[Workflow engine / state machine]
    ENG --> DB[(PostgreSQL: definitions, runs, tasks, attempts, events)]
    SCH[Scheduler + lease reaper] --> ENG
    W1[Worker process 1] -->|claim / heartbeat / result| API
    W2[Worker process 2] -->|claim / heartbeat / result| API
    W3[Worker process 3] -->|claim / heartbeat / result| API
    W1 --> H[Registered task handlers / simulated effect service]
    W2 --> H
    W3 --> H
    API --> MET[Micrometer / Prometheus]
    MET --> G[Grafana optional]
    DEMO[Restricted sandbox controller] -->|bounded experiments| W1
```

Use a modular monolith control plane initially: API, engine, scheduler and reaper may share one JVM. Worker JVMs run independently, have bounded executor pools and pull work from the control plane over the network. PostgreSQL is the authoritative state store; do not rely on memory for durable progress. Workers do not write scheduler tables directly. A restart reconstructs control-plane behavior from committed state. SSE events reflect durable event records, not fabricated frontend state. A single control plane and database remain availability bottlenecks; distinguish recovery from high availability. A single-host Compose cluster demonstrates process failures, not availability-zone tolerance.

Suggested Gradle modules: `engine-core` (pure domain, DAG, retry logic), `orchestrator` (API, transactions, scheduling, persistence), `worker` (client, handlers, bounded execution), `contracts` (DTOs and protocol), `integration-tests`. Add `web/`, `deployment/`, `benchmarks/`, `docs/`, `.github/workflows/`. Adapt only if a simpler layout is justified and record that decision. Use interfaces at genuine boundaries (repositories, clock, handler, worker client). Do not put SQL or Spring dependencies into the pure domain layer. Use an injectable clock for unit testing, and database time for persistent lease decisions.

## 5. Domain, workflow definitions and state model

Core concepts: WorkflowDefinition, TaskDefinition, Dependency, WorkflowRun, TaskRun, TaskAttempt, Worker, RetryPolicy, Lease, WorkflowEvent, TaskHandler and TaskResult. Define JSON payload limits, handler input/output validation and result references. Persist output needed by dependent tasks; define deterministic mapping from run input and named predecessor outputs. Avoid an arbitrary expression language in v1.

Example definition (illustrative; finalize schema in docs):

```json
{
  "name": "order-fulfillment",
  "version": 1,
  "tasks": [
    {"id":"validate","type":"validate_order","dependsOn":[]},
    {"id":"fraud","type":"fraud_check","dependsOn":["validate"]},
    {"id":"stock","type":"stock_check","dependsOn":["validate"]},
    {"id":"reserve","type":"reserve_stock_demo","dependsOn":["fraud","stock"]},
    {"id":"payment","type":"payment_demo","dependsOn":["reserve"],"timeoutMs":15000,"retry":{"maxAttempts":3,"initialBackoffMs":500,"maxBackoffMs":5000}},
    {"id":"invoice","type":"invoice_demo","dependsOn":["payment"]},
    {"id":"notify","type":"notification_demo","dependsOn":["payment"]}
  ]
}
```

Use Kahn's algorithm for cycle detection/topological sorting, O(V+E). At run creation, persist all tasks and dependencies transactionally; mark roots READY and others PENDING. A task becomes READY only when all required parents are SUCCEEDED. Record success and release eligible children in the same transaction (or implement a documented, idempotent reconciliation mechanism before exposing it). Never decrement a dependency twice because of duplicate completion. Derive counters from edges initially or enforce exactly-once dependency satisfaction in the database. Finalize run state transactionally.

Task states: `PENDING → READY → RUNNING → SUCCEEDED`; a transient failure/expired lease can lead to `RETRY_WAIT → READY`; exhausted/non-retryable failure leads to `FAILED`; unstarted tasks blocked by fail-fast become `SKIPPED`. Distinguish task state from attempt state (e.g. RUNNING, SUCCEEDED, FAILED, TIMED_OUT, LEASE_EXPIRED). Define legal transitions explicitly and reject stale/invalid transitions. Terminal task states do not transition in v1.

Run states: RUNNING, FAILING, SUCCEEDED, FAILED. On first terminal failure, atomically move the run to FAILING, mark all unstarted/retry-wait tasks SKIPPED, stop new claims/retries, and allow already-running tasks to finish or expire without further retries. Transition to FAILED after no in-flight tasks remain. SUCCEEDED requires all tasks SUCCEEDED. Document that already executed side effects are not rolled back. Cancellation, conditional branching and compensation require separate explicit designs, not ad hoc state mutations.

## 6. Durability, schema and concurrency

Design migrations with primary/foreign keys, not-null/check constraints, uniqueness and queue indexes. Proposed tables:

| Table | Key information |
|---|---|
| workflow_definitions | id, name, version, immutable JSON, created_at; unique name/version |
| workflow_runs | id, definition_id, input, status, timestamps, submission idempotency scope/key and request hash |
| task_runs | id, run_id, task_key, state, result, attempt_count, available_at, owner, lease_expires_at, fencing_version, timeout/deadline; unique run_id/task_key |
| task_dependencies | run_id, parent_task_id, child_task_id; unique edge, same-run constraints |
| task_attempts | task_run_id, attempt_no, worker_id, fencing token, timestamps, outcome/error; unique task/attempt |
| workers | id, capabilities, heartbeat_at, metadata; health derived from timestamp |
| workflow_events | event_id, run_id, task/attempt references, type, payload, timestamp |
| demo_effects | stable logical effect key, request hash, result; unique effect key; isolated simulated business effect |

Create indexes based on actual claim, lease reaping, run lookup and event queries. Use bounded payloads, pagination and an explicit retention policy for demo data. Never store secrets in event payloads. Explain schema and transaction boundaries.

Claim algorithm: choose an eligible task with `state=READY`, `available_at <= database_now`, supported handler and active run. For v1, adopt a consistent lock order: lock the workflow run row first, then affected task rows (deterministic order when multiple); choose candidate run IDs without holding conflicting task locks. Use `FOR UPDATE SKIP LOCKED` on candidate run rows to reduce contention, then recheck run status and select an eligible task under the lock. In one short transaction, transition READY to RUNNING, increment attempt number and fencing version, set owner, lease expiry and attempt deadline, insert attempt/event, commit, then return claim. Multiple workers must not own the same current lease. Record the per-run serialization trade-off; optimize only after benchmarks. If replacing this algorithm, document and prove the new lock ordering/atomicity. Never hold DB transactions open while running handlers or making network calls.

Workers poll with bounded backoff and claim only when local capacity exists. A worker heartbeats periodically and renews a lease only if the current task ID, attempt token, owner, unexpired lease and deadline match. A completion/failure report is accepted only for the current valid attempt (check token, owner, state and deadline using database time). Reject stale completions and ensure duplicate reports for an already accepted identical attempt are safely acknowledged or identified without repeating transitions; conflicting outcomes are rejected. The lease reaper locks run then task, revalidates expiry, records the expired attempt and schedules retry or failure. Handle races among heartbeats, completion, reaping and fail-fast. Worker health is advisory, not proof of task ownership. Attempt timeout is distinct from lease renewal; cooperative interruption may not stop an external side effect.

Retry policy: distinguish transient and permanent errors. Define maxAttempts including first attempt; capped exponential backoff with jitter and persisted `available_at`; no busy loops or retries after run begins failing. Retry state is durable across restarts. Use bounded queues, worker capacity, HTTP timeouts and rate limits to avoid overload. Backpressure must be observable.

## 7. Correctness contract and failure model

Document and test these invariants:

1. No task begins a valid claim until required parent tasks have succeeded.
2. A logical task has at most one current valid lease; an expired worker may still execute externally, so physical duplicate execution is possible.
3. Only the current eligible attempt may change authoritative task state; fenced-out reports cannot release children or overwrite results.
4. A successful committed run never regresses; only fully successful DAGs become SUCCEEDED.
5. Acknowledged run submission and task transitions survive control-plane restarts, assuming committed PostgreSQL storage remains intact.
6. A claim or result response can be lost after commit; retry/recovery must not duplicate durable transitions.
7. Under healthy database/control plane, available workers, finite handlers and finite retry policy, eligible tasks eventually run subject to documented scheduling/fairness limits. Do not promise availability during database outage.

Execution semantics are **at-least-once attempts under recovery assumptions**, not guaranteed completion of external side effects. Use a stable idempotency key derived from run ID + logical task ID (not attempt number). Simulated external effects must enforce uniqueness and store result in the same transaction as the effect, with request-hash checking; retries with the same key return the prior result. If the external system lacks idempotency/transactional support, duplicates or ambiguous outcomes remain possible. Demonstrate a worker crash after effect commit but before task acknowledgment; next worker retries and retrieves the existing effect without duplicating it. Fencing protects engine state, not arbitrary external resources unless those resources enforce fencing. No claim of universal exactly-once or automatic rollback.

## 8. API and live updates

Define OpenAPI contracts and consistent errors (400 invalid graph, 404 missing resource, 409 conflict/stale attempt, 429 capacity limit, 503 dependency unavailable as appropriate). Suggested routes (version under `/api/v1`):

- `POST /workflows`, `GET /workflows`, `GET /workflows/{id}`: immutable versions and validation.
- `POST /runs` with Idempotency-Key, `GET /runs`, `GET /runs/{id}`, `GET /runs/{id}/tasks`, `GET /runs/{id}/events`: submit and inspect execution. Same key + same request returns original run; same key + different payload conflicts.
- Internal authenticated worker routes: `POST /workers/register`, `/workers/{id}/heartbeat`, `/workers/{id}/claim`, `/tasks/{id}/heartbeat`, `/tasks/{id}/complete`, `/tasks/{id}/fail`. Include worker identity and attempt token. Claim may return no task; do not create unbounded requests.
- `GET /runs/{id}/stream`: SSE using durable event history/cursor and reconnect/backfill; handle duplicate events and gaps. For a single run, serialize event insertion under the run lock and define monotonic per-run ordering (sequence IDs or run-local counter); do not assume globally allocated sequence IDs reflect cross-transaction commit order. UI may fetch a fresh snapshot when needed.
- Restricted demo endpoints to start bounded predefined workloads, reset an isolated session and inject predefined worker faults; no arbitrary command, arbitrary URL, filesystem or host access.

Provide CLI/curl examples and health/readiness endpoints. Separate public demo controls from internal worker/admin APIs.

## 9. Dashboard, demo and deployment

Build a clean developer-tool UI, not a generic marketing dashboard. Provide overview and Quick Start, workflow definitions (prebuilt templates first, visual editor later), run list, detailed DAG with status, current attempts/worker assignment/retry timers, live event timeline, task result/errors, worker heartbeat and health, and metrics. Use server state and real IDs. Label synthetic workload data and illustrative screenshots. Avoid invented metrics and hardcoded status transitions.

A guided demo should: run a predefined workflow; show parallel branches; use a long-running registered task; stop a dedicated demo worker process/container via restricted sandbox mechanism; observe lease expiration, reassignment and attempt history; show stale-result rejection and idempotent effect counts. Provide a second scenario where the orchestrator is restarted and resumes. For public hosting, isolate demo sessions or run one bounded sandbox with explicit concurrency limits and resets; do not expose Docker socket or unrestricted process-control APIs to the web-facing service. If safe isolation is not feasible, offer only read-only public metrics + recorded failure test and local executable playground. Use synthetic data, authenticated internal APIs, input and workload limits, TTL cleanup, CORS restrictions, secrets via environment, non-root containers and network isolation. No arbitrary user scripts or outbound URLs; registered task types only.

Provide Compose services for PostgreSQL, orchestrator, at least two independent workers, UI and optional monitoring. Persist DB volumes, health checks, graceful shutdown, startup migrations, `.env.example` (no secrets), pinned images and setup instructions. `docker compose up --build` should start a documented local demo. Cloud deployment is a separate user-approved step; document HTTPS/reverse proxy, resource limits and limitations. CI builds, runs unit/integration tests and frontend checks; no fake badges or deployments.

## 10. Tests, metrics and benchmarks

Unit tests: graph validation/cycles, fan-in/fan-out, topological order, transition rules, retry math, idempotency-key behavior, deadline checks, handler validation. Integration tests against real PostgreSQL: concurrent claim race, duplicate submission/result, stale fencing token, heartbeat vs reaper race, atomic dependency release, fail-fast race, state reload after restart, database outage behavior, timeout and retry exhaustion. Use deterministic barriers/clocks rather than relying only on sleeps; bound waits. Include multi-process failure tests: kill worker during task, kill after effect commit before acknowledgment, restart orchestrator, temporary worker connectivity failure, and simultaneous workers. Test session/security limits and SSE reconnect. Include regression tests for each discovered correctness bug. Use property-based randomized DAG/transition testing where practical.

Expose task claims/completions/retries/failures, queue depth and oldest age, active workers/leases, scheduling delay, attempt duration, run duration, recovery time and DB pool/lock signals. Avoid high-cardinality metric labels such as run IDs. Logs carry run/task/attempt IDs, with secrets redacted. Distinguish task execution time from scheduler overhead.

Benchmark with reproducible scripts, seed, hardware/OS/JVM/DB versions, worker count, task duration distribution, warmup, run duration, concurrency and sample count. Test 1/2/4 workers (or measured feasible configurations), fan-in DAGs, CPU/no-op vs delayed handlers, increasing workload, and controlled worker crashes. Report tasks/sec, runs/sec, p50/p95/p99 scheduling and end-to-end latency, queue depth, retry/duplicate attempt rates, duplicate *effect* count, failure recovery delay, CPU/RAM and DB contention. Compare against sequential execution and one worker; distinguish throughput of synthetic no-op tasks from business handlers. Verify invariants and record raw results under `benchmarks/results/`. Do not choose arbitrary numerical resume claims or silently discard failed trials. Mark targets vs measurements. Use JMH only for isolated in-process hotspots if justified; k6 for API load, custom harness for task-level behavior.

## 11. Implementation milestones and acceptance gates

| Milestone | Work | Gate |
|---|---|---|
| M0 | Repository inspection, architecture plan, Gradle modules, initial docs, CI scaffold | Build and test command works; scope/status documented |
| M1 | Pure Java DAG engine, state machine, in-memory local executor, registered tasks, bounded concurrency | Cycle rejected; independent branches actually overlap; fan-in waits; tests pass |
| M2 | PostgreSQL migrations, durable run submission, state/event persistence, scheduler | Repeated submission deduplicates; restart resumes; dependency updates atomic |
| M3 | REST worker protocol, independent worker processes, claims and leases | Multiple workers compete safely; no duplicate valid claims; Compose demo runs |
| M4 | Heartbeats, reaping, retry/jitter/timeouts, fencing, simulated effect ledger, fail-fast | Real worker crash recovery, stale completion rejected, no duplicate demo effect in tested runs |
| M5 | API polish, SSE, dashboard, predefined workloads, restricted failure controls | Guided end-to-end demo reflects actual backend; session and input limits tested |
| M6 | Load testing, profiling, correctness regression suite, docs, packaging | Reproducible actual results, failure reports, one-command local demo, CI evidence |
| M7 optional | Conditional workflows, delayed scheduling, priority/fairness, gRPC, HA experiments | Separate design, tests and ADR before adding each feature |

Start M0 then M1. Do not implement every milestone in one unreviewed batch. At each gate, summarize what changed, code paths, commands/tests and actual results, open issues, architecture updates and next learning goals. Stop at a reviewable milestone boundary unless I explicitly request continued work. If a gate fails, investigate and document it; do not mark it complete. Never silently drop a hard requirement to make tests pass.

## 12. Mandatory living documentation — apply to EVERY meaningful change

Maintain a single canonical `docs/ARCHITECTURE.md` with current verified architecture and a dated append-only architecture/change history. Also maintain root `CLAUDE.md` as persistent repository instructions, `CHANGELOG.md` for user-visible changes, `docs/adr/` for consequential decisions, `docs/API.md` or generated OpenAPI, `docs/BENCHMARKS.md`, and `README.md`. If starter files exist, adopt them rather than replacing history. Do not describe planned features as implemented.

`docs/ARCHITECTURE.md` must contain:
- Project purpose, current milestone, last verified date, implementation status table (planned/in progress/implemented/verified), scope and non-goals.
- Current architecture diagram, modules and responsibility boundaries, data flow, sequence diagrams for submission/claim/complete/retry/recovery, state machine, schema and indexes, API contracts, transaction/lock order, concurrency model and correctness/failure guarantees.
- Design decisions and alternatives, known limitations/security and deployment model, actual test and benchmark evidence with links to files/commands, and current technical debt/next steps.
- Append-only chronological change history: date, milestone/PR/commit if actually known, what changed, why, affected components/files, old vs new behavior, impact on guarantees/API/schema/operations, migration or rollback notes, exact verification commands and observed outcomes, remaining risk, related ADR. For code-only changes with no architectural impact, record that explicitly in the milestone change summary/changelog; update the architecture history for all material changes. Do not invent commit hashes or test results.

**Definition of done:** code + tests + architecture/current-state update + history entry (where material) + changelog/API/migration updates as applicable. Before modifying code, read `CLAUDE.md`, architecture and relevant ADRs. After modifying code, inspect actual diff, synchronize docs to verified implementation, run targeted tests, list failures honestly, and show the user which docs changed. Never erase prior decision history: supersede an ADR with a new one. Documentation is part of the same reviewable change, not a future cleanup task. At each milestone provide a short interview-oriented explanation: underlying DS/algorithm, complexity, invariants, failure scenarios and trade-off questions.

## 13. First response / action

Inspect current repo and environment. Provide concise assumptions, current state, proposed module layout, M0/M1 plan, architecture and identified risks. Initialize or reconcile `CLAUDE.md`, `docs/ARCHITECTURE.md`, changelog and initial ADR(s). Then implement M0 and M1 incrementally if the repository/tooling allows. Run available tests; show exact commands and observed results. If tooling cannot run, state why and leave actionable setup instructions. Do not pretend implementation is complete. Do not touch the separate distributed KV store project.

## Engineering reading (not dependencies)

- PostgreSQL locking/queue consumers: https://www.postgresql.org/docs/current/sql-select.html
- Activity idempotency and execution semantics: https://docs.temporal.io/activity-definition
- Retry policy concepts: https://docs.temporal.io/encyclopedia/retry-policies
- AWS Builders' Library, idempotent APIs: https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/
- Google SRE books: https://sre.google/books/
