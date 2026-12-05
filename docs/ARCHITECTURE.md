# Orchestrix — living architecture and engineering history

> Status: **M0–M6 implemented and verified locally on 2026-12-05**: the pure Java DAG engine; a Spring Boot control plane that persists runs in PostgreSQL; independent worker processes that pull tasks over an authenticated REST protocol, runnable with Docker Compose; (M4) attempt leases, a lease reaper, retries with backoff and jitter, attempt timeouts and an idempotent demo effect ledger; and (M5) a React web console with live SSE updates, predefined workloads and restricted, opt-in demo fault controls; and (M6) scheduler metrics, a reproducible benchmark harness with measured results (`docs/BENCHMARKS.md`), a randomized correctness regression suite and a one-command demo script. Sections 2a–2f describe what exists (each later section amends the earlier ones); sections 2–6 otherwise describe the planned design.

## 1. Project overview and current status

Orchestrix is a standalone Java-based DAG workflow execution engine. It aims to execute dependent tasks across independent worker processes, persist progress in PostgreSQL, recover expired task leases, and expose real execution history through a web console. It is independent of the separate distributed KV-store project.

- Current milestone: M6 complete (local verification). All spec milestones M0–M6 are done. CI has still never run, because there is no remote repository; pushing needs the owner's approval.
- Last verified implementation date: 2026-12-05. `./gradlew clean build`: 112 tests passed (51 engine-core unit, 53 orchestrator integration, 8 multi-process) both on the host (macOS arm64, JDK 25, `--release 21`) and on **Temurin 21.0.13.1** in a Linux arm64 container (M6; section 8). The M5 counts were 106. Console: `npm run typecheck`, 9 vitest unit tests and `npm run build` pass in the pinned Node container; a headless-Chromium smoke test of the guided crash demo passed. GitHub Actions CI is configured but has not run (no remote repository).
- Deployment (M3, M5): Docker Compose (Docker Desktop 29.10.1, Compose v5.8.1) with PostgreSQL 18.7, the orchestrator, three workers and the console (nginx). Verified locally; see section 8.
- Console (M5): React 19.3, TypeScript 7.0, Vite 8.4, @xyflow/react (React Flow) 13.0, vitest 5.1; built with Node 26 LTS; served by nginx 1.30 (nginx-unprivileged).
- Stack (M2): Spring Boot 4.2.0 (Spring Framework 7.1.0, Jackson 3.1.8), Flyway 12.11.0, PostgreSQL JDBC 42.7.14, HikariCP 7.1.0. Tests use embedded PostgreSQL 18 binaries (ADR-0005).
- Build: Gradle Wrapper 9.9.3; see `docs/adr/0003-java-21-target-and-toolchain.md`.
- Specification: `../ORCHESTRIX_MASTER_PROMPT.md`.
- Repository rules: `../CLAUDE.md`.

| Component | Status | Evidence |
|---|---|---|
| DAG validation, topological order | Implemented, verified (unit) | `engine-core/.../dag/DagValidator.java`, `DagValidatorTest` (12 tests incl. 300-seed randomised property check) |
| Task and run state machines | Implemented, verified (unit) | `state/TaskState.java`, `state/RunState.java`, `StateMachineTest` (exhaustive transition table) |
| In-memory run aggregate (readiness counters, fail-fast, events, attempt counting, retry decisions) | Implemented, verified (unit) | `run/WorkflowRun.java`, `WorkflowRunTest` (21 tests) |
| Local executor and bounded concurrency | Implemented, verified (unit) | `local/LocalExecutor.java`, `LocalExecutorTest` (9 tests incl. barrier-based overlap proof) |
| Build, CI scaffold | Build verified locally; CI configured, not yet run | `settings.gradle.kts`, `engine-core/build.gradle.kts`, `.github/workflows/ci.yml` |
| Durable definitions, runs, tasks, dependencies, events (PostgreSQL + Flyway) | Implemented, verified (integration) | `orchestrator/src/main/resources/db/migration/V1__initial_schema.sql`, `run/RunStore.java`, `RunStoreIT` (12 tests) |
| Idempotent run submission | Implemented, verified (integration) | `RunService`, `RunStore.submit`; `RunStoreIT.concurrentSubmissionsWithSameKeyCreateExactlyOneRun`, `idempotentReplay...`, `requestHashIgnoresJsonKeyOrder`; `ApiIT` |
| ~~Durable in-process scheduler~~ | M2: implemented and verified. **Removed in M3** (ADR-0007) | Claim (`SKIP LOCKED`) and fenced-completion logic live on in `RunStore` |
| ~~Restart recovery of in-process attempts (single instance)~~ | M2: implemented and verified. **Removed in M3** (unsafe with remote workers; ADR-0007) | Replaced by worker-side retries; worker-crash recovery planned in M4 |
| REST API (definitions, runs, events, workers) | Implemented, verified (integration) | `api/*Controller.java`, `worker/WorkerQueryController.java`, `docs/API.md`, `ApiIT` (3 tests) |
| Worker protocol (register, heartbeat, claim, complete, fail), token auth, capability routing, ownership, attempt history, idempotent claims | Implemented, verified (integration) | `contracts/`, `worker/WorkerProtocolController.java`, `WorkerAuthFilter`, `V2__workers_and_attempts.sql`; `WorkerProtocolIT` (5), `RunStoreIT` (15) |
| Independent worker processes | Implemented, verified (multi-process) | `worker/` module; `integration-tests/.../MultiProcessIT` (2 tests: 3 worker JVMs; orchestrator SIGKILL) |
| Docker Compose deployment | Implemented, verified locally (manual) | `Dockerfile`, `docker-compose.yml`, `.env.example`; section 8 |
| Attempt leases, per-attempt renewal, lease reaper, attempt timeouts | Implemented, verified (integration + multi-process) | `V3__leases_retries_effects.sql`, `RunStore.renewLease/reapExpired`, `run/LeaseReaper.java`, worker `WorkerRuntime`; `LeaseAndRetryIT` (12), `WorkerLeaseIT` (3), `WorkerFailureIT` (3) |
| Retry policy (capped exponential backoff, equal jitter), transient vs permanent failures | Implemented, verified (unit + integration) | `dag/RetryPolicy.java`, `WorkflowRun.markFailed/markAttemptLost`; `RetryPolicyTest` (4), `WorkflowRunTest`, `LeaseAndRetryIT` |
| Idempotent simulated effects (demo effect ledger) | Implemented, verified (integration + multi-process) | `effect/EffectLedger.java`, worker `DemoEffectHandlers`; `LeaseAndRetryIT` effect tests, `WorkerFailureIT` |
| Worker fault injection (crash after effect, stall before report) | Implemented, test-only via env var | worker `WorkerFaults.java` |
| Web console (overview, workflows, runs, run detail with live DAG, attempts, lease/retry timers, event timeline, effects; failed tasks) | Implemented, verified (unit + headless browser, manual) | `ui/src/**`; `dag.test.ts`, `events.test.ts`, `time.test.ts` (9 vitest tests); Playwright smoke run (section 8) |
| SSE event stream with `Last-Event-ID` resume | Implemented, verified (integration + through nginx) | `stream/RunEventStreams.java`, `stream/RunStreamController.java`; `RunStreamIT` (3), `GuidedDemoIT` |
| Restricted demo controls (sessions, quotas, predefined workloads, opt-in crash/partition commands) | Implemented, verified (integration + multi-process) | `V4__demo_controls.sql`, `demo/DemoSessions.java`, `demo/DemoController.java`, worker `WorkerFaults`/`WorkerRuntime`; `DemoControlsIT` (6), `GuidedDemoIT` (2) |
| API polish (task attempts, leases, effects, rerun, failed tasks, stats, 503 on DB outage, OpenAPI) | Implemented, verified (the 503 mapping since M6) | `run/RunQueries.java`, `api/*`, `static/openapi.yaml`; `ApiIT` (4), `OpenApiContractIT` (1), `DatabaseOutageIT` (1) |
| Console deployment (nginx same-origin proxy, CSP, rate limit) | Implemented, verified locally (manual) | `Dockerfile` target `ui`, `ui/nginx/default.conf`, `docker-compose.yml` |
| Scheduler metrics (events, scheduling delay, attempt and run duration, queue/lease/worker gauges; Prometheus) | Implemented, verified (integration) | `metrics/RunMetrics.java`, `metrics/QueueMetrics.java`, `RunStore`; `MetricsIT` (1) |
| Benchmark harness and results (scaling, business, contention, ramp, worker and orchestrator crash, profile, sequential baseline) | Implemented; measured on one laptop | `benchmarks/`, `benchmarks/results/20261205-124917-full/`, `docs/BENCHMARKS.md`, ADR-0010 |
| Correctness regression suite (seeded random schedules with an oracle; concurrent variant; database outage) | Implemented, verified (integration + multi-process) | `RandomizedScheduleIT` (2), `DatabaseOutageIT` (1); mutation check in section 8 |
| One-command local demo | Implemented; verified against Docker (section 8) | `scripts/demo.sh` |

## 2. Proposed architecture (replace with verified current diagrams as implemented)

```mermaid
flowchart TD
  UI[React console] -->|REST / SSE| API[Orchestrator API]
  API --> E[Engine / state machine]
  R[Scheduler and lease reaper] --> E
  E --> DB[(PostgreSQL)]
  W1[Worker process 1] -->|claim heartbeat result| API
  W2[Worker process 2] -->|claim heartbeat result| API
  W1 --> H[Registered handlers]
  W2 --> H
  API --> P[Metrics]
```

Proposed boundaries: pure Java engine-core, Spring Boot orchestrator, independent worker JVMs, protocol contracts, integration tests, React web console. PostgreSQL is authoritative; initial control plane is one process. Use Flyway migrations, explicit transaction SQL and an independent bounded worker executor. Update module names and file paths once actual repository exists.

## 2a. Current implementation (verified M1)

```mermaid
flowchart LR
  WD[WorkflowDefinition] --> V[DagValidator<br/>Kahn O(V+E)]
  HR[HandlerRegistry<br/>registered types only] --> V
  V --> VD[ValidatedDag<br/>immutable, topo order]
  VD --> LE[LocalExecutor<br/>coordinator thread]
  LE -->|markRunning / markSucceeded / markFailed| WR[WorkflowRun<br/>single-owner aggregate]
  LE -->|TaskContext| POOL[Fixed pool: maxConcurrency threads]
  POOL -->|handler.execute| H[TaskHandler]
  POOL -->|Completion via LinkedBlockingQueue| LE
  WR --> SNAP[RunSnapshot + ordered WorkflowEvents]
```

Repository layout (only `engine-core` exists; other modules are added per `docs/adr/0002-incremental-module-layout.md`):

| Package (`engine-core/src/main/java/dev/orchestrix/engine/`) | Responsibility |
|---|---|
| `dag` | `TaskDefinition`, `WorkflowDefinition`, `DagValidator`, `ValidatedDag`, `ValidationError`, `InvalidWorkflowException` |
| `state` | `TaskState`, `RunState` transition tables; `IllegalTransitionException` |
| `run` | `WorkflowRun` (authoritative in-memory state), `RunSnapshot`, `WorkflowEvent` (per-run sequence from 1) |
| `handler` | `TaskHandler`, `TaskContext` (run input + direct-parent outputs, `idempotencyKey() = runId:taskId`), `TaskResult`, `HandlerRegistry` |
| `local` | `LocalExecutor` (non-durable reference executor) |
| `demo` | `OrderFulfillmentDemo`: synthetic order DAG and handlers (`./gradlew :engine-core:runLocalDemo`) |

**Concurrency model (M1).** One coordinator thread per `execute` call owns the `WorkflowRun`, and no other thread touches it. Handlers run on a fixed pool and send completions back through a `LinkedBlockingQueue`, which provides the happens-before edge. The coordinator dispatches at most `maxConcurrency` tasks per run. The pool size bounds concurrent handlers across all runs on one executor. No locks guard the run state, because only the coordinator thread ever touches it.

**Readiness.** `remainingParents[child]` is initialised from the edges at start. `markSucceeded` is legal only from RUNNING, so a duplicate completion throws before any counter changes. Each edge is therefore decremented at most once (tested: `duplicateCompletionIsRejectedAndDoesNotReleaseChildrenTwice`).

**Fail-fast (implemented).** On the first `markFailed` while the run is RUNNING, all PENDING, READY and RETRY_WAIT tasks become SKIPPED. The run goes to FAILING if tasks are still running, otherwise to FAILED. Running tasks may finish; their success is recorded but releases no children. When the last one finishes, FAILING becomes FAILED. Nothing is rolled back.

**M1 limitations.** No durability (progress lost on JVM exit), no retries, timeouts or cancellation (a hung handler blocks its run), and RETRY_WAIT is defined but never entered. Every handler failure is terminal.

## 2b. Current implementation (verified M2): durable orchestrator

```mermaid
flowchart LR
  C[Client / curl] -->|REST /api/v1| API[WorkflowController / RunController]
  API --> WS[WorkflowService<br/>DagValidator + registered types]
  API --> RS[RunService<br/>limits, request hash]
  WS --> DS[DefinitionStore]
  RS --> ST[RunStore<br/>run-locked transactions]
  SCH[DurableScheduler<br/>loop + fixed handler pool] -->|claimNext / complete| ST
  SCH --> H[Registered handlers in-process]
  ST -->|restore / apply / persist| AGG[engine-core WorkflowRun]
  ST --> DB[(PostgreSQL 18)]
  DS --> DB
  LCK[SchedulerLock<br/>advisory lock] --> DB
```

Module `orchestrator` (`dev.orchestrix.orchestrator`): `api` (controllers, RFC 9457 problem responses), `definition` (immutable versioned definitions, DAG cache), `run` (`RunStore` transactions, `RunQueries` read model, `RunService`), `scheduler` (`DurableScheduler`, `SchedulerLock`), `config` (properties, `JsonCodec`, handler registry, predefined workflow registration).

**Schema** (`V1__initial_schema.sql`): `workflow_definitions` (unique name+version, an immutability trigger), `workflow_runs` (status check; unique idempotency key with a request hash; `event_seq` cursor; `finished_at` iff terminal), `task_runs` (state check; unique run+key and run+topo_index; `attempt_count`, `fencing_version`, `available_at`; output required when SUCCEEDED; RUNNING requires attempt ≥ 1), `task_dependencies` (composite foreign keys force both ends into the same run; no self-edges), `workflow_events` (unique run+seq). Indexes: partial `workflow_runs(created_at,id) WHERE status='RUNNING'` for the claim scan; partial `task_runs(run_id,available_at) WHERE state='READY'` for claim eligibility; partial `task_runs(run_id) WHERE state='RUNNING'` for recovery; `task_dependencies(child_task_id)`; `workflow_runs(created_at DESC)` for listing. The tables `task_attempts`, `workers` and `demo_effects` are deferred to M3/M4.

**Transactions** (READ COMMITTED; see ADR-0006):

```mermaid
sequenceDiagram
  participant S as Scheduler loop
  participant DB as PostgreSQL
  participant H as Handler thread
  S->>DB: BEGIN; SELECT run FOR UPDATE SKIP LOCKED (oldest RUNNING run with READY task)
  S->>DB: load tasks, WorkflowRun.restore, markRunning(first READY)
  S->>DB: UPDATE task (READY→RUNNING, attempt+1, fencing+1) WHERE state='READY'; INSERT TASK_STARTED; UPDATE run.event_seq; COMMIT
  S->>H: execute(context)  (no transaction open)
  H->>DB: BEGIN; SELECT run FOR UPDATE; load; check token==fencing_version AND state=RUNNING
  H->>DB: markSucceeded → UPDATE task, UPDATE children PENDING→READY, INSERT events, UPDATE run; COMMIT
```

- **Submission:** insert the run (`ON CONFLICT` on the key), then all task rows, edges, `RUN_STARTED` and `TASK_READY` events in one transaction.
- **Recovery at start:** take the advisory lock; for each run with RUNNING tasks, lock the run and apply RUNNING → RETRY_WAIT → READY (or FAILED if the run is FAILING); commit per run.

**Concurrency model.** All mutations of one run are serialised by its row lock. Different runs are claimed in parallel because candidate selection uses `SKIP LOCKED`. In-process concurrency is bounded by a semaphore (claims never exceed `max-concurrency`) and a fixed pool of the same size. The claim loop backs off from 20 ms to 500 ms when idle, and a finishing handler wakes it immediately.

**M2 limitations.** Handlers run in the orchestrator JVM. No retry policy: any handler failure fails its task, and fail-fast follows. No timeouts or leases: if a report cannot be written, the task stays RUNNING until restart. Only one orchestrator per database. Claim order is oldest run first, with no fairness. Event `created_at` is transaction start time, so events of one transaction share a timestamp; ordering comes from `seq`.

## 2c. Current implementation (verified M3): remote workers

```mermaid
flowchart LR
  subgraph compose[docker compose network]
    PG[(PostgreSQL 18)]
    O[orchestrator<br/>control plane only]
    W1[worker-1] & W2[worker-2] & W3[worker-3]
  end
  U[Client] -->|/api/v1 on 127.0.0.1:8080| O
  W1 & W2 & W3 -->|/internal/v1 + token: register, heartbeat, claim, complete/fail| O
  O --> PG
```

M3 amends 2b. Handler execution, `DurableScheduler`, `SchedulerLock` and startup recovery are gone; the orchestrator is a control plane. Modules: `contracts` (protocol records, no dependencies), `worker` (plain JVM: `WorkerRuntime`, `OrchestratorClient`, `WorkerMain`), `integration-tests` (spawns real JVM processes).

**Schema V2:** `workers` (capabilities `text[]`, heartbeat); `task_runs.owner_worker_id` with `CHECK (state <> 'RUNNING' OR owner_worker_id IS NOT NULL) NOT VALID` (enforced for new and updated rows); `task_attempts` (unique task+attempt_no, unique `claim_request_id`, outcome RUNNING/SUCCEEDED/FAILED/LOST, `finished_at` iff not RUNNING); index `task_runs(run_id, task_type, available_at) WHERE state='READY'`.

```mermaid
sequenceDiagram
  participant W as Worker
  participant O as Orchestrator
  participant DB as PostgreSQL
  W->>O: POST /workers/{id}/claim {claimRequestId}
  O->>DB: prior attempt with this claimRequestId? → redeliver if still current
  O->>DB: SELECT run FOR UPDATE SKIP LOCKED (READY task of an advertised type) → markRunning; owner, attempt+1, fencing+1; INSERT task_attempts; COMMIT
  O-->>W: 200 TaskAssignment (or 204)
  Note over W: handler runs; no lock or transaction held
  W->>O: POST /tasks/{id}/complete {workerId, fencingToken, output}
  O->>DB: lock run; require RUNNING ∧ token ∧ owner; apply; close attempt; release children; COMMIT
  O-->>W: 200 APPLIED | DUPLICATE, or 409 (REPORT_REJECTED event recorded)
```

**Failure behaviour (M3):**
- *Orchestrator crash or restart:* workers keep running handlers. Claims are retried with the same request id and reports for up to 10 minutes. No work is lost or repeated (`MultiProcessIT`, Compose kill test).
- *Lost claim response:* resolved by claim-request-id redelivery.
- *Worker crash:* its RUNNING tasks stay RUNNING until M4 leases expire them. **Not handled yet.**

## 2d. Current implementation (verified M4): leases, reaper, retries, effect ledger

M4 amends 2c (ADR-0008). A claim now grants a **lease** and an **attempt deadline**. Workers renew per attempt; the orchestrator reaps attempts whose lease lapsed or whose deadline passed; the engine's **retry policy** decides between RETRY_WAIT and FAILED.

```mermaid
sequenceDiagram
  participant W as Worker
  participant O as Orchestrator
  participant R as LeaseReaper (in O)
  participant DB as PostgreSQL
  W->>O: claim
  O->>DB: lock run; markRunning; lease = now()+min(lease,timeout); deadline = now()+timeout; COMMIT
  O-->>W: TaskAssignment {fencingToken, leaseDurationMs, timeoutMs}
  loop every lease/3 while the handler runs
    W->>O: POST /tasks/{id}/heartbeat {workerId, token}
    O->>DB: lock run; UPDATE lease = LEAST(now()+lease, deadline) WHERE RUNNING ∧ token ∧ owner ∧ deadline > now()
    O-->>W: 200, or 409 → worker interrupts the handler and discards its result
  end
  Note over W: worker dies: renewals stop
  R->>DB: candidate runs (lease ≤ now() ∨ deadline ≤ now()); lock run SKIP LOCKED; re-check under lock
  R->>DB: markAttemptLost → RETRY_WAIT (available_at = now()+backoff) or FAILED; attempt LOST / TIMED_OUT; COMMIT
  Note over O: a later claim takes the RETRY_WAIT task once available_at ≤ now() (new token)
```

**Schema V3:** `task_runs.lease_expires_at`, `attempt_deadline` (with a validated `CHECK` that RUNNING rows have both; pre-M4 RUNNING rows were backfilled with a 1-minute lease and a 1-hour deadline so the reaper recovers them); partial indexes for the reaper and for claimable RETRY_WAIT tasks; `task_attempts.outcome` gains `TIMED_OUT`; new table `demo_effects`.

**Retry policy:** `TaskDefinition.retry {maxAttempts, initialBackoffMs, maxBackoffMs}` (default 3 / 500 ms / 10 s) and `timeoutMs` (default 60 s). Delay after the n-th failed attempt is uniform in `[b/2, b]`, `b = min(max, initial·2^(n−1))`. Retried: lost and timed-out attempts, handler exceptions, `retryableFailure`. Not retried: `TaskResult.failure` (permanent), anything while the run is FAILING. Fail-fast skips RETRY_WAIT tasks.

**Report acceptance (amends 2c):** RUNNING ∧ current token ∧ owner ∧ `attempt_deadline > now()`. A report after the lease lapsed but before reaping is accepted; a report after the deadline is refused and times the attempt out in the same transaction. Duplicate detection now compares against the attempt's recorded outcome, so a report arriving after its attempt was reaped is STALE, not DUPLICATE.

**Effect ledger:** `POST /internal/v1/demo-effects {effectKey, effectType, request}`. `INSERT … ON CONFLICT DO NOTHING` on the key picks one performer; the same key with the same canonical request hash replays the stored result (`replayed: true`, `request_count` incremented); a different request gets 409. The worker's `payment_demo` and `reserve_stock_demo` handlers use the task's idempotency key `runId:taskId`.

**Failure behaviour (M4):**
- *Worker crash (SIGKILL, `Runtime.halt`):* its attempts are reaped after at most lease + reaper interval and retried on another worker. Verified with real processes (`WorkerFailureIT`) and in Compose.
- *Worker stall or partition:* the attempt is reaped and retried; the stalled worker's late report gets 409 and a `REPORT_REJECTED` event. Its renewals also get 409, which makes it abandon the attempt.
- *Orchestrator restart:* unchanged from M3, plus the reaper's startup grace of one lease duration lets live workers renew before anything is reaped.
- *Crash after the side effect, before the report:* the retry calls the effect service with the same key and gets the original result back. The effect happened once.

## 2e. Current implementation (verified M5): console, SSE, demo controls

M5 adds a read-mostly console and a guided failure demo on top of 2d (ADR-0009).

```mermaid
flowchart LR
  B[Browser: React console] -->|same origin :3000| N[nginx-unprivileged\nCSP, rate limit]
  N -->|/api/, /openapi.yaml, /actuator/health| O[Orchestrator]
  N -.->|/internal/, other /actuator/ → 404| X((refused))
  O --> DB[(PostgreSQL)]
  W1[worker-1..3\nopted into demo faults] -->|/internal/v1 heartbeat ← command| O
```

**Live view.** The run page opens `EventSource(/api/v1/runs/{id}/stream?afterSeq=0)`.
- The server sends `workflow-event` (id = seq) for each committed event, then `end` once the run is terminal.
- Each event makes the page refetch `GET /runs/{id}` (coalesced to one fetch per 200 ms); everything drawn comes from that snapshot.
- The DAG colours, owner and fencing token, attempt history, the effects ledger and the lease, deadline and retry countdowns all come from the server. Countdowns use the server time from the snapshot.
- A gap in the received seqs triggers a backfill from `GET /events`.
- If the stream is refused (for example 429), the page polls instead and says so.

**Guided fault.**
1. The console's "Crash worker" or "Partition" button calls `POST /api/v1/demo/workers/{id}/crash|partition` with `X-Demo-Session`.
2. The orchestrator checks that controls are enabled, the session is alive, the fault quota allows it and the worker is opted in and HEALTHY. It then stores one pending command (`workers.pending_command`).
3. The worker's next heartbeat takes the command atomically.
4. The worker obeys:
   - `CRASH` → `Runtime.halt(137)`; Compose restarts the container, which registers under a new worker id.
   - `PARTITION:<ms>` → no heartbeats, renewals, claims or reports for that long.
5. Recovery is the M4 path, unchanged: the lease lapses, the reaper marks the attempt LOST, a retry is scheduled, another registration claims it with a new fencing token, and the payment effect replays from the ledger. A partitioned worker's late report is rejected (`REPORT_REJECTED`).

**Schema V4:**
- `workers.accepts_demo_faults` and `workers.pending_command`, with a `CHECK` on the command format;
- table `demo_sessions` with TTL and counters;
- `workflow_runs.demo_session_id` (`ON DELETE SET NULL`);
- indexes for failed tasks and in-flight runs.

**Limits (server-enforced; defaults in `application.yml` under `orchestrix.demo` and `orchestrix.streams`):**
- session TTL 30 min;
- 20 active sessions;
- 30 runs and 10 faults per session;
- 10 runs per request;
- 100 active runs (soft cap);
- `holdMs` ≤ 20 s; partitions 1–60 s;
- 100 open streams.

Over a quota the server returns 429; a missing or expired session returns 401; disabled controls return 404. nginx adds a 30 requests/s per-IP limit (burst 60) and a 64 KiB body cap.

## 2f. Current implementation (verified M6): metrics, benchmarks, regression suite

M6 adds observation and evidence. The scheduling path is unchanged except that `RunStore` now reports what it did (ADR-0010).

**Metrics.**
- `RunStore.persist`, `appendEvent` and `insertEvents` fill a `RunMetrics.Batch`:
  - events by type;
  - claim scheduling delay, measured as `now() - available_at` of the claimed row;
  - attempt duration by outcome (from the `UPDATE task_attempts … RETURNING`);
  - run duration by terminal status.
- `Batch.commit()` publishes on `afterCommit`, so a rolled-back transition counts nothing.
- `QueueMetrics` samples gauges every 5 s with one query per gauge: claimable depth, oldest claimable age, retry backoff, active leases, active runs and healthy workers. This keeps scrape cost fixed.
- Export at `/actuator/prometheus` and `/actuator/metrics`. Neither is proxied by nginx.

**Benchmarks.** `benchmarks/` starts real processes for each trial (embedded PostgreSQL, the orchestrator jar, worker JVMs) and computes everything from database timestamps; `docs/BENCHMARKS.md` has the method and results. Headline measurements, from one laptop:
- **About 900 no-op tasks/s, flat from 1 to 4 workers.** The ceiling is the control plane and database, not the workers.
- Sleep-bound tasks scale to 13.7× at 16 slots.
- Below saturation, median scheduling delay is 5–14 ms.
- Worker-crash recovery takes lease + 0.2–0.9 s to reap.
- The claim's candidate-run query is the most expensive engine statement.

**Regression suite.**
- `RandomizedScheduleIT`: 60 seeded random DAGs with random claim, report, duplicate, expire-and-reap and non-owner actions. A sequential oracle predicts every report's outcome (APPLIED, DUPLICATE or STALE).
- A 6-thread concurrent variant.
- Both check the same SQL invariants that the benchmark harness runs after every trial.
- `DatabaseOutageIT`: stops and restarts PostgreSQL under a two-worker load.

## 3. Data flow and state model (proposed)

```mermaid
sequenceDiagram
  participant C as Client
  participant O as Orchestrator
  participant D as PostgreSQL
  participant W as Worker
  C->>O: Submit DAG run + idempotency key
  O->>D: Validate and persist run, tasks, roots READY
  D-->>O: Commit
  O-->>C: Run ID
  W->>O: Claim eligible task
  O->>D: Atomic claim, lease, attempt, event
  D-->>O: Commit
  O-->>W: Task and fencing token
  W->>W: Execute registered handler
  W->>O: Report result with token
  O->>D: Validate token, record outcome, release children
  D-->>O: Commit
  O-->>W: Acknowledge result
```

Task states: PENDING → READY → RUNNING → SUCCEEDED; transient errors/expiry → RETRY_WAIT → READY; exhausted/permanent failure → FAILED; unstarted fail-fast work → SKIPPED. Run states: RUNNING, FAILING, SUCCEEDED, FAILED. Fail-fast blocks new work and lets in-flight attempts finish or expire. No automatic rollback of side effects. Detailed legal transitions, retry timing and error semantics must be synchronized with implementation.

## 4. Persistence and transaction model (proposed)

> M2 implemented the definitions, runs, tasks, dependencies and events tables, plus the lock order below. See section 2b and ADR-0006. ~~`task_attempts`, `workers` and `demo_effects` remain proposed.~~ `workers` and `task_attempts` were added in M3 (V2), and leases plus `demo_effects` in M4 (V3); see 2c and 2d. Every transition, renewal and reap locks the run row first.

Tables: workflow_definitions, workflow_runs, task_runs, task_dependencies, task_attempts, workers, workflow_events, demo_effects. See specification for fields. Actual migration paths, schema diagram, indexes and transaction isolation: not implemented. Initial lock order: run row then task rows; candidate run locking with SKIP LOCKED and eligibility recheck. Keep transactions short, no handler/network operations inside them. Document any changed locking strategy and proof/test evidence.

## 5. Correctness and failure model

Verified for M2 (single orchestrator, in-process handlers, PostgreSQL storage intact):

| Guarantee | Evidence |
|---|---|
| A task is claimed only when READY, i.e. after all its parents SUCCEEDED | Engine rule (`WorkflowRunTest`) applied under the run lock; `fanInChildIsReleasedExactlyOnceUnderConcurrentParentCompletions` (40 parents completed from 8 threads; the child gets exactly one TASK_READY) |
| No two claims of the same READY task | `concurrentClaimersNeverClaimTheSameTask` (8 threads, 90 tasks, 0 duplicates, every row attempt=1, fencing=1) |
| Stale or duplicate reports change nothing | `staleAndDuplicateReportsChangeNothing`; `recoveryRequeuesOrphanedAttemptAndFencesOutTheOldToken` |
| A transition is all-or-nothing | `transitionRollsBackCompletelyWhenTransactionFailsMidway` (fault injected after task rows were written: nothing persisted) |
| Repeated submission deduplicates | `idempotentReplay...`, `concurrentSubmissionsWithSameKeyCreateExactlyOneRun` (8 concurrent: 1 run), `ApiIT` (201 → 200 → 409) |
| ~~In-flight in-process work resumes after restart~~ (M2) | Verified in M2 by `RestartRecoveryIT`; the mechanism was removed in M3 (ADR-0007) |
| Orchestrator SIGKILL mid-workload loses no work and repeats none (workers alive) | `MultiProcessIT.orchestratorKilledWhileWorkersAreBusyLosesNoWork`: 20 runs × 7 tasks, every task attempt_count = 1, no REPORT_REJECTED; Compose kill test (section 8) |
| No duplicate valid claims across independent processes | `MultiProcessIT.independentWorkerProcessesCompeteSafely`: 3 worker JVMs, 210 tasks, 210 attempts, fencing 1 everywhere |
| Only the owning worker's current attempt changes state | `RunStoreIT.reportFromNonOwningWorkerIsRejectedAndRecorded`, `WorkerProtocolIT.claimReportAndFencingOverHttp` |
| Lost claim response does not strand a task | `RunStoreIT.claimRetryWithSameRequestIdRedeliversTheSameAttempt`; logged retry after SIGKILL in `MultiProcessIT` |
| Workers receive only task types they advertise | `RunStoreIT.claimsAreFilteredByWorkerCapabilities`, `WorkerProtocolIT.workersOnlyReceiveTasksTheyAdvertise` |
| Per-run event sequence is contiguous from 1 | asserted in `RunStoreIT` and `ApiIT` |
| **(M4)** A real worker crash is recovered: its attempts are reaped and retried elsewhere | `WorkerFailureIT.workerCrashAfterThePaymentEffect…` (exit 137; payment attempts `1:LOST,2:SUCCEEDED`), `WorkerFailureIT.workerKilledMidWorkload…` (SIGKILL while holding 2 attempts; 20/20 runs SUCCEEDED), `LeaseAndRetryIT.expiredLeaseIsReaped…` |
| **(M4)** A stale completion is rejected and recorded | `WorkerFailureIT.stalledWorkersLateReportIsRejected` (real process; 409 + `REPORT_REJECTED`), `LeaseAndRetryIT` (reaped attempt's report and renewal refused; report after deadline refused) |
| **(M4)** No duplicate demo effect in the tested runs | `WorkerFailureIT` (crash after the payment effect: 1 ledger row, `request_count` 2, task output equals the original `paymentId`; worker kill: 40 effect rows for 40 effectful tasks, every output matches its row), `LeaseAndRetryIT.concurrentEffectRequestsWithOneKeyPerformOnce` (8 concurrent requests → 1 performed) |
| **(M4)** Renewal and reaping never both succeed for one attempt | `LeaseAndRetryIT.renewalAndReapingNeverBothWin` (25 concurrent races: renewed ⇒ still RUNNING and not reaped; refused ⇒ reaped) |
| **(M4)** Retries stop at `maxAttempts`; permanent failures are not retried; fail-fast skips RETRY_WAIT | `WorkflowRunTest` (7 new cases), `LeaseAndRetryIT.exhaustedRetries…`, `retryableFailureIsRetriedButPermanentFailureIsNot`, `failFastSkipsTasksWaitingForRetry` |
| **(M4)** A worker abandons an attempt whose renewal is refused or whose timeout elapsed, and reports nothing | `WorkerLeaseIT` (3 tests with a real `WorkerRuntime` over HTTP) |
| **(M5)** The guided demo shows the backend's real recovery: a crash commanded from the API kills the worker process, and the payment attempt is reaped and retried, with the effect performed once | `GuidedDemoIT.crashButtonKills…` (exit 137; attempts `1:LOST@sandbox, 2:SUCCEEDED@rescuer`; ledger `request_count` 2; SSE backfill contains `TASK_ATTEMPT_LOST` and `end`); Compose + headless browser (section 8) |
| **(M5)** A partitioned worker's late report is rejected; the worker survives | `GuidedDemoIT.partitionButton…` (`REPORT_REJECTED`, process still alive) |
| **(M5)** Demo commands are delivered at most once, and only to opted-in, healthy workers | `DemoControlsIT.crashCommandIsDeliveredOnceToAnOptedInWorker`, `staleWorkersCannotBeCommanded` |
| **(M5)** Session quotas hold under concurrency; session, active-run and input limits are enforced | `DemoControlsIT.runQuotaIsEnforcedEvenUnderConcurrency`, `activeRunCapAndSessionCapReturn429`, `workloadsNeedALiveSessionAndValidInput`, `ApiIT.failedTasksStatsAndDisabledDemoControls` (controls off → 404) |
| **(M5)** The event stream delivers every event in order, live, and resumes after `Last-Event-ID` with no gaps or duplicates | `RunStreamIT` (3: live order + `end`; reconnect resume; invalid cursor 400, unknown run 404, connection cap 429) |
| **(M5)** Documented routes equal implemented routes | `OpenApiContractIT.documentedRoutesEqualImplementedRoutes` |
| **(M6)** Under random interleavings of claims, reports, duplicate reports, lease expiry and reaping, and non-owner reports, every report outcome matches a sequential oracle, and the SQL invariants hold | `RandomizedScheduleIT.randomSchedulesMatchTheOracleAndPreserveInvariants` (60 seeds, 4,322 steps, 1,463 claims, 211 reaps; 65 runs SUCCEEDED, 79 FAILED). Disabling the fencing check made it fail ("seed 3 step 19: … expected STALE but was DUPLICATE") |
| **(M6)** Concurrent claimers and reporters preserve the invariants (no oracle) | `RandomizedScheduleIT.concurrentRandomWorkloadsPreserveInvariants` (6 threads, 20 runs). It did **not** catch the disabled fencing check |
| **(M6)** A PostgreSQL outage under load returns 503 and loses no work; on restart every run completes | `DatabaseOutageIT` (about 8 s outage: `/api/v1/runs` 503, health 503 DOWN; then 12/12 runs SUCCEEDED, 96 attempts, 0 lost, 0 rejected) |
| **(M6)** Metrics count only committed transitions | `MetricsIT` (a rolled-back transition records nothing) |
| **(M6)** Invariants hold under benchmark load and injected crashes | 106 benchmark trials across two full runs (including 18 worker- and orchestrator-crash trials): 0 violations of the 10 SQL checks; 0 duplicate demo effects (`docs/BENCHMARKS.md`) |

Execution semantics: in M2, `RestartRecoveryIT` showed an interrupted task running twice (at-least-once). M3 had no re-claim path, so a worker crash left its task stuck. **From M4, execution is at-least-once again**, this time with worker-crash recovery: a reaped attempt may still be running on a presumed-dead worker. Fencing protects engine state only. External effects are deduplicated only where the handler uses a keyed idempotent service, as the two demo effect handlers do; other handlers can run twice.

Targets for later milestones:

- Dependencies must succeed before valid claims. One current lease per logical task; stale reports cannot modify engine state.
- Durable state resumes after control-plane restart if committed database storage is intact. No availability guarantee while PostgreSQL is down.
- At-least-once attempts under recovery assumptions; stable logical idempotency keys for supported effect handlers, not arbitrary exactly-once execution. Expired attempts can still execute outside the engine.
- Retry limits, lease renewal, fencing, deadline checks and fail-fast must be enforced in DB transactions; duplicate completion must not release dependencies twice.
- Single-host Compose illustrates process faults, not independent host/AZ failures. Database and control plane are initial single points of availability failure.

Add test references, precise acceptance conditions and verified outcomes beside each guarantee once implemented.

## 6. APIs, UI and operations

**M5 update:** the public API, SSE stream, demo controls and OpenAPI document are implemented; the console exists (section 2e); and the Compose deployment includes PostgreSQL, the orchestrator, three workers and the UI. Failure controls are opt-in, quota-limited heartbeat commands, never container or host control. Public hosting is **not** attempted (section 9). The paragraph below is the earlier text, kept for history.

Implemented (M2/M3), see `docs/API.md`: internal worker protocol under `/internal/v1` (token-authenticated), `GET /api/v1/workers`, and `POST/GET /api/v1/workflows`, `GET /api/v1/workflows/{name}/{version}`, `POST/GET /api/v1/runs`, `GET /api/v1/runs/{id}`, `GET /api/v1/runs/{id}/events?afterSeq=`, `/actuator/health`. Still proposed: `/api/v1/workflows`, `/runs`, run tasks/events/stream, internal worker registration/heartbeat/claim/report, health and restricted demo controls. Actual OpenAPI contract: not available. UI: guided order workflow, DAG state, attempts, workers, event history and measured metrics. Deployment: proposed Docker Compose with PostgreSQL, orchestrator, multiple workers and UI. Public failure injection requires isolation/limits; otherwise read-only demo and recorded local tests. No secrets, user scripts or host control in public API.

## 7. Decisions and alternatives

Accepted ADRs (see `docs/adr/`):

- ADR-0001 Core architecture choices: self-implemented scheduling and leases, PostgreSQL as store and queue, modular monolith, REST first, pure domain core. Accepted 2026-12-05, replacing the "initial proposals" in the baseline.
- ADR-0002 Gradle modules are added at the milestone that first needs them.
- ADR-0003 Java 21 target via `--release 21`, Gradle 9.9.3, local JDK 25, CI on JDK 21.
- ADR-0004 M1 in-memory run model and single-coordinator local executor.
- ADR-0005 Real PostgreSQL from embedded binaries for tests and local dev, because no Docker is available; amends ADR-0002 (integration tests in `orchestrator/src/test` until M3).
- ADR-0006 M2 durable transitions via run-locked aggregate rehydration; restart recovery under a single-instance advisory lock. Items 6 and 7 superseded by ADR-0007.
- ADR-0007 M3 remote pull-based workers and a pure control plane (protocol, ownership, idempotent claims, Compose deployment). Amended by ADR-0008.
- ADR-0008 M4 attempt leases with per-attempt renewal, a lease reaper with startup grace, retry policies with equal jitter, failure classification and the demo effect ledger. Amended by ADR-0009.
- ADR-0009 M5 console (React, React Flow, nginx same-origin proxy), SSE from the durable event table, demo sessions as quotas, and faults as opt-in heartbeat commands instead of container control.
- ADR-0010 M6 custom process-level benchmark harness (not k6/JMH), bounded benchmark handlers, after-commit Micrometer metrics, and the randomized oracle and database-outage regression suite.

Document limitations and trade-offs, not just technology names.

## 8. Verification and benchmarks

Correctness evidence (2026-12-05, macOS arm64, Temurin JDK 25.0.5.1 running Gradle 9.9.3, bytecode `--release 21`):

| Command | Observed result |
|---|---|
| `./gradlew build` | BUILD SUCCESSFUL; JUnit XML: DagValidatorTest 12/12, LocalExecutorTest 9/9, WorkflowRunTest 9/9, StateMachineTest 3/3 (33 tests, 0 failures, 0 skipped) |
| `./gradlew :engine-core:test --rerun-tasks` ×5 | 5/5 passes (flakiness spot-check of timing-sensitive executor tests) |
| `./gradlew :engine-core:runLocalDemo` | Run SUCCEEDED. The event log shows `fraud` and `stock` both TASK_STARTED at ~58 ms and both succeeding at ~212 ms (overlap), and `reserve` starting only after both |

M1 gate: cycle rejected ✔ (`rejectsSimpleCycleAndNamesIt` and the randomised back-edge check); independent branches actually overlap ✔ (`independentBranchesActuallyRunConcurrently`: two handlers must meet at a `CyclicBarrier`, and the control test `singleSlotExecutorCannotOverlapBranches` shows a one-slot executor fails it); fan-in waits ✔ (`fanInStartsOnlyAfterAllParentsSucceededAndSeesTheirOutputs`); tests pass ✔.

M2 evidence (same environment; embedded PostgreSQL 18.x from `embedded-postgres-binaries` 18.7.0):

| Command | Observed result |
|---|---|
| `./gradlew build` | BUILD SUCCESSFUL: 56 tests, 0 failures. engine-core: DagValidatorTest 12, LocalExecutorTest 9, WorkflowRunTest 14, StateMachineTest 3. orchestrator: RunStoreIT 12, ApiIT 3, RestartRecoveryIT 3 |
| `./gradlew build --rerun-tasks` ×3 | 3/3 passes |
| `RestartRecoveryIT` log | "Handlers still running after PT0.3S; interrupting", "Abandoned attempt 1 of task slow … during shutdown", then on the second start "Recovered 1 orphaned attempt(s) across 1 run(s)"; the second instance was refused with "Another orchestrator holds the scheduler lock" |
| Manual: `:orchestrator:devPostgres`, `java -jar orchestrator-0.1.0-SNAPSHOT.jar`, `POST /api/v1/runs` (order-fulfillment, Idempotency-Key) | 201; run SUCCEEDED with 7 tasks at attempt 1; after an orchestrator restart, replaying the key gave 200 and the run still had 23 events ending RUN_SUCCEEDED. After a database restart, `devPostgres` reported "reused data dir" and the run row was still present |

M2 gate: repeated submission deduplicates ✔; restart resumes ✔; dependency updates atomic ✔ (see section 5).

M3 evidence (2026-12-05):

| Command | Observed result |
|---|---|
| `./gradlew build --rerun-tasks` (host, JDK 25) | PASS: 63 tests. engine-core 38; orchestrator RunStoreIT 15, WorkerProtocolIT 5, ApiIT 3; integration-tests MultiProcessIT 2 |
| Same build in `eclipse-temurin:21-jdk-noble` (Linux arm64, non-root, only JDK 21.0.13 present) | BUILD SUCCESSFUL, same 63 tests, 0 failures. The first attempt failed with "Missing embedded postgres binaries" until linux-arm64 binaries were added (ADR-0005 amendment) |
| `MultiProcessIT` logs (`integration-tests/build/it-logs/`) | After the SIGKILL, a worker logged `Claim … failed (… header parser received no bytes); retrying with same id` (a claim cut off mid-request), then succeeded after restart; 0 rejected reports, 0 give-ups |
| `docker compose build` / `docker compose up -d` | Images built (orchestrator 484 MB, worker 440 MB). postgres and orchestrator healthy; 3 workers registered and HEALTHY via `GET /api/v1/workers`; containers run as uid 10001 |
| Compose workload: 30 order-fulfillment runs, `docker compose kill -s SIGKILL orchestrator` after ~1 s, `docker compose start orchestrator` | 38/210 tasks done before the kill; then 30/30 runs SUCCEEDED, 0 tasks with attempt_count ≠ 1, attempts worker-1 = 71, worker-2 = 72, worker-3 = 67, 0 REPORT_REJECTED. Replaying an Idempotency-Key returned 200 |
| Repeat with rebuilt workers (report-retry logging added) | 60/60 runs SUCCEEDED, 0 re-attempts, 30 report retries logged during the outage, 0 claim retries (all slots were busy retrying reports) |

M3 gate: multiple workers compete safely ✔; no duplicate valid claims ✔; Compose demo runs ✔ (manual verification above; no automated Compose test yet).

M4 evidence (2026-12-05):

| Command | Observed result |
|---|---|
| `./gradlew clean build` (host, JDK 25) | PASS: 93 tests, 0 failures, 0 skipped. engine-core 49 (DagValidatorTest 12, LocalExecutorTest 9, WorkflowRunTest 21, StateMachineTest 3, RetryPolicyTest 4); orchestrator 39 (RunStoreIT 15, LeaseAndRetryIT 12, WorkerProtocolIT 6, WorkerLeaseIT 3, ApiIT 3); integration-tests 5 (MultiProcessIT 2, WorkerFailureIT 3) |
| Same build in `eclipse-temurin:21-jdk-noble` (pinned digest, Linux arm64, non-root) | Java `21.0.13.1`; engine-core 49, orchestrator 39, integration-tests 5; 0 failures, 0 errors, 0 skipped |
| `WorkerFailureIT` logs (`integration-tests/build/it-logs/`) | crasher: `FAULT: halting JVM after task payment (… attempt 1) succeeded, before reporting`, exit code 137; orchestrator: `Reaped 1 expired attempt(s)`. staller: `FAULT: stalling 8,000 ms before reporting … lease renewals suspended`, then `Report for task payment (… attempt 1) rejected: HTTP 409`. Worker kill: `attempts LOST = 2, total attempts = 142`, `Reaped 2 expired attempt(s)` |
| Compose (V3 migrated onto the existing M3 volume) | `flyway_schema_history` 1, 2, 3 all `success = t` |
| Compose: 60 order-fulfillment runs, `docker kill --signal KILL orchestrix-worker-2-1` while it held 2 RUNNING attempts (default 15 s lease) | 60/60 runs SUCCEEDED about 16 s after the kill; 0 non-succeeded tasks; attempts 420 SUCCEEDED + 2 LOST (both `fraud`, `1:LOST@worker-2, 2:SUCCEEDED@worker-3`); orchestrator `Reaped 2 expired attempt(s)` 15.4 s after the kill; 120 effect rows, max `request_count` 1, 0 outputs mismatching their ledger row; 0 REPORT_REJECTED. The lost attempts were not effectful tasks, so this run did **not** exercise effect replay; `WorkerFailureIT` does |

M4 gate: real worker crash recovery ✔ (`WorkerFailureIT`, Compose); stale completion rejected ✔ (`WorkerFailureIT.stalledWorkersLateReportIsRejected`, `LeaseAndRetryIT`); no duplicate demo effect in tested runs ✔ (`WorkerFailureIT`, `LeaseAndRetryIT`). Each multi-process test was run once on each JDK in this milestone; no repeated-run flakiness study was done.

M5 evidence (2026-12-05):

| Command | Observed result |
|---|---|
| `./gradlew build` (host, JDK 25) | Exit 0. JUnit XML: 106 tests, 0 failures, 0 errors, 0 skipped. engine-core 49 (unchanged); orchestrator 50 (RunStoreIT 15, LeaseAndRetryIT 12, WorkerProtocolIT 6, DemoControlsIT 6, ApiIT 4, RunStreamIT 3, WorkerLeaseIT 3, OpenApiContractIT 1); integration-tests 7 (MultiProcessIT 2, WorkerFailureIT 3, GuidedDemoIT 2) |
| Same build in `eclipse-temurin:21-jdk-noble` (pinned digest, Linux arm64, non-root; `JAVA_HOME` = Temurin 21.0.13.1, the only JDK in the image) | 106 tests, 0 failures, 0 errors |
| `npm run typecheck && npm test && npm run build` in `node@sha256:454d…` (Node 26.14.0) | tsc clean; vitest 3 files, 9 tests passed; Vite bundle 492 kB JS (161 kB gzip). The same steps run in the `ui-build` Docker stage |
| `docker compose up --build -d` | 6 containers healthy/up; images orchestrator 484 MB, worker 440 MB, ui 91 MB. V4 migrated onto the existing volume: `flyway_schema_history` 1–4 all `success = t` |
| Guided crash through nginx (`127.0.0.1:3000`, Python client): recovery-demo, `holdMs` 15000, crash the payment owner | Payment attempts `1 LOST @worker-2 (11d76ac7)`, `2 SUCCEEDED @worker-2 (3937c073)`: the retry ran on the **restarted** container under a new registration (restart count 1; worker log `DEMO FAULT: crash command received; halting JVM with exit code 137`). Ledger `payment_demo` `request_count` 2, one `paymentId`; events `TASK_ATTEMPT_LOST`, `TASK_RETRY_SCHEDULED`; run SUCCEEDED 30.8 s after the command |
| Guided partition through nginx (default 20 s) | Attempts `1 LOST @worker-2`, `2 SUCCEEDED @worker-3`; `REPORT_REJECTED` recorded; worker-2 not restarted; ledger `request_count` 2 |
| SSE through nginx (`curl -N`) | Finished run: 28 `workflow-event`s then `event:end`. `Last-Event-ID: 20` resumes at `id:21`. A live recovery-demo run (3 s holds): events arrived at +0.08 s, +0.38 s, +3.41 s, +6.45 s, +6.76 s, in step with the work (not buffered), then `end` |
| Proxy edges | `/internal/v1/workers/register` → 404; `/actuator/env` → 404; `/actuator/health` → 200; CSP and `X-Frame-Options: DENY` present. Through the proxy: workload without a session → 401; `count` 11 → 400; unknown workflow → 400 |
| Headless Chromium (Playwright 1.65.2 container on the Compose network): load overview → start recovery-demo → open payment → "Crash worker" → wait | Run SUCCEEDED in about 33 s. The attempts table showed LOST then SUCCEEDED with different worker ids; the effects row was marked "replayed" with 2 requests; the stream badge read "stream ended"; workflows page DAG drawn; 0 console or page errors. **One of the first four runs failed**: a DAG node was reported "not visible" after live updates. Nodes were then switched to React Flow's controlled-state pattern (`useNodesState`/`onNodesChange`), after which **3/3 consecutive runs passed**. That is evidence, not proof, that the flake is gone |

M5 gate: the guided end-to-end demo reflects the actual backend ✔ (state, attempts, effects and events are server data; `GuidedDemoIT`, Compose, browser run); session and input limits tested ✔ (`DemoControlsIT`, `ApiIT`, proxy checks).

M6 evidence (2026-12-05):

| Command | Observed result |
|---|---|
| `./gradlew clean build` (host, JDK 25) | **First attempt failed:** `MetricsIT` expected SUCCEEDED but saw RUNNING. The Spring test context, and with it the database, is shared across test classes, and `claimNext` claimed a leftover run from an earlier class. Fixed in the test (truncate before each test, as the other ITs do). Then: exit 0; 112 tests, 0 failures, 0 errors, 0 skipped. engine-core 51 (+`BenchmarkHandlersTest` 2); orchestrator 53 (+`MetricsIT` 1, `RandomizedScheduleIT` 2); integration-tests 8 (+`DatabaseOutageIT` 1) |
| Same build in `eclipse-temurin:21-jdk-noble` (pinned digest, Linux arm64, non-root, Java 21.0.13.1) | **First attempt:** `WorkerFailureIT.workerKilledMidWorkload…` failed with 0 LOST attempts. The test saw worker-1 holding attempts, but they finished before the SIGKILL landed: a race in the test, not the engine (all 20 runs succeeded and the effect checks passed). The test now freezes the worker with SIGSTOP, waits 500 ms, counts what it holds, and asserts `LOST == held`. 5/5 host reruns passed (held 1 or 2, lost equal). Then the full Java 21 build passed: 112 tests, 0 failures. A second container run in between took 28 min because the host slept; it was a re-run of the integration tests only, and it passed |
| `RandomizedScheduleIT` mutation check | With the fencing check in `RunStore.complete` disabled, the oracle test failed: "seed 3 step 19: report of t2 token 1 (reaped) expected STALE but was DUPLICATE". The concurrent variant did not fail. The code was restored and the diff verified |
| `DatabaseOutageIT` | PostgreSQL stopped about 8 s under a 2-worker load: `/api/v1/runs` 503, health 503 DOWN, and worker reports and renewals logged 503 and were retried. After restart on the same data directory, 12/12 runs SUCCEEDED 10.1 s later: 96 attempts, 0 LOST, 0 REPORT_REJECTED |
| `./gradlew :benchmarks:bench` (first run, `20261205-123031-full`) | 53 trials, 0 failed, 0 invariant violations. **4 scaling-noop trials invalid:** the host idle-slept, for up to 238 s, according to `pmset -g log`. Kept, with `ANOMALIES.md`. The harness gained `caffeinate -i` and `hostSuspendedMs` |
| `./gradlew :benchmarks:bench` (re-run, `20261205-124917-full`) | 53 trials, 0 failed, 0 violations, 0 host-suspended. Results in `docs/BENCHMARKS.md` |
| `./gradlew :benchmarks:bench -Pdurable=true -Pscenarios=scaling-noop,scaling-sleep,business,worker-crash` (`20261205-130015-full-durable`) | 31 trials, 0 failed, 0 violations. Throughput about 11% lower at noop w1c4, otherwise within noise |
| `scripts/demo.sh` against Docker Desktop | **First attempt failed:** the image build had no `benchmarks/` directory, which `settings.gradle.kts` now includes. Fixed in `Dockerfile` and `.dockerignore` (only `benchmarks/build.gradle.kts` enters the context). Then exit 0: 6 services up and healthy, "Orchestrix console: http://127.0.0.1:3000". The existing `.env` was untouched (same mtime, size and mode `-rw-------`; its contents were not read). An order-fulfillment run through the API SUCCEEDED. `/actuator/prometheus` returned 200 on :8080 with `orchestrix_events_total{type="RUN_SUCCEEDED"} 1.0` and `orchestrix_workers_healthy 3.0`, and **404 through nginx** on :3000 |
| CI (`.github/workflows/ci.yml`, including the new `benchmark-smoke` job) | **Not run.** There is no remote repository, and pushing needs approval |

M6 gate:
- Reproducible actual results ✔: two full runs plus a durable subset, with the seed, environment and raw files, and medians within the stated ranges.
- Failure reports ✔: the host-sleep anomaly, the three test and build failures above, and the "Failure reports" section of `docs/BENCHMARKS.md`.
- One-command local demo ✔: `scripts/demo.sh`.
- **CI evidence ✘:** not produced. The workflow is configured, but it needs a push the owner has not yet approved.

~~No performance measurements yet.~~ (Superseded at M6: see "M6 evidence" below and `docs/BENCHMARKS.md`.) The demo timings above are a single illustrative run, not a benchmark. Record exact commands, environment, tests, pass/fail outcomes, benchmark methodology and paths to raw output. Separate targets from measured results. Track invariant tests, failure injection, workload latency/throughput, recovery delay and effect deduplication. Never invent numbers.

## 9. Known risks / next steps

Initial risks: lease races, duplicate effects, inconsistent dependency transitions, per-run lock contention, stale results, queue fairness, safe public demo isolation, scope creep.

Added at M1:
- Behaviour on a Java 21 runtime is unverified until CI runs (ADR-0003).
- The local executor has no timeouts, so a hung handler blocks its run. This is acceptable for M1 only.
- Task definitions carry no retry or timeout fields yet. The JSON schema for definitions, payload size limits and input validation are still to be designed in M2.

~~Next (M2): …~~ Done 2026-12-05; see history. Testcontainers was replaced by embedded PostgreSQL binaries (ADR-0005).

Added at M2:
- Single-instance assumption: the advisory lock is lost silently if its connection drops (ADR-0006). Removed by M4 leases.
- A task whose completion could not be written stays RUNNING until restart (no lease expiry yet).
- Oldest-run-first claiming has no fairness. Each claim loads the whole run (O(tasks)).
- Handler output size is not bounded (handlers are trusted and registered); input is limited to 16 KiB.
- No authentication on the API yet. It must not be exposed publicly before M5's security work.
- Docker is still not installed. M3 (Compose, independent worker processes) needs it.

~~Next (M3): …~~ Done 2026-12-05; see history.

Added at M3:
- **A worker crash strands its RUNNING tasks** (no leases yet). Highest-priority item for M4.
- A shared static worker token: no per-worker credentials, rotation or TLS. The internal protocol must stay on a private network.
- The `NOT VALID` owner constraint does not re-check M2-era rows. M2 dev databases may hold ownerless RUNNING rows that nothing will ever recover (dev data only).
- The Compose demo is verified manually only; there is no CI job for images or Compose.
- Image sizes (~450 MB) are not optimised.
- The Java 21 runtime risk from M0 is closed: the suite passed on Temurin 21.0.13.

~~Next (M4): …~~ Done 2026-12-05; see history. The original plan read: task leases with heartbeat renewal (`/tasks/{id}/heartbeat`), a lease reaper (lock run → revalidate expiry → `markAttemptLost` → RETRY_WAIT), retry policy with capped exponential backoff and jitter persisted in `available_at`, attempt timeouts, the `demo_effects` idempotent effect ledger, a fail-fast race with in-flight attempts, and tests killing a real worker process (Compose and `MultiProcessIT`), including "crash after effect commit, before acknowledgement".

Added at M4:
- **At-least-once, not exactly-once.** A presumed-dead worker may still be executing. Only keyed idempotent effects (the two demo effect handlers) are protected; other handlers can run twice. The effect ledger is a simulation inside the orchestrator's database, not a real external service.
- The reaper's startup grace delays recovery by up to one lease duration after every orchestrator restart.
- Every in-flight attempt sends a renewal every lease/3, and each renewal takes the run lock. Contention on large parallel runs has not been measured (M6).
- A handler that ignores interruption keeps its thread and its concurrency slot after a timeout or refused renewal (its result is discarded).
- Retry-policy JSON fields that are omitted default to 0 (for example `{"maxAttempts":3}` means no backoff); only `maxAttempts` must be set explicitly to be valid.
- Fault injection is controlled by an environment variable on worker processes. It must never be exposed through a public demo control without isolation (M5).
- The M3 risk "a worker crash strands its RUNNING tasks" is **closed**. The M3 risk about ownerless M2-era RUNNING rows is closed by the V3 backfill: such rows get a lease and are reaped.
- Multi-process tests rely on timing (2 s lease, 8 s stall). They passed on both JDKs, but no repeated-run flakiness study has been done.

~~Next (M5): web console (run list, DAG view with live task states, attempts, workers, event history), event streaming (SSE from the per-run event cursor), API authentication for anything beyond localhost, and restricted, isolated demo controls (for example "kill a worker" only inside a sandboxed demo deployment).~~ Done 2026-12-05 except **API authentication**, which was not implemented (see below).

Added at M5:
- **Not safe for public hosting as configured.**
  - The public API has no authentication.
  - Demo sessions are quotas, not isolation: any session can fault any opted-in worker and see every run.
  - The worker token is shared.
  
  Public hosting was not attempted. It would need at least: authentication, or a read-only API with demo controls off; per-visitor sandboxes; TLS; and per-worker credentials.
- **The demo crash is cooperative.** The worker halts itself when commanded. External SIGKILL is covered by `WorkerFailureIT` and the M4 Compose test, not by the console.
- **The active-run cap (100) is soft.** Count-then-insert can overshoot by up to one request (10 runs) under concurrency. Session quotas are exact.
- **SSE polls the database:** one range query per open stream every 300 ms. Latency is up to one interval. The load is bounded by the 100-connection cap but has not been measured (M6).
- **The 503 mapping for database outages is untested.** (Closed at M6 by `DatabaseOutageIT`.)
- **The worker list grows with every registration.** Restarts and crashes add STALE rows; the console hides them by default. Nothing prunes `workers` beyond the 1-hour listing window.
- **The OpenAPI document is hand-written.** The contract test checks routes and methods only, not schemas.
- **Console tests:** unit tests cover only the pure modules (layout, event merge, clock). The UI itself was checked by a manual headless-browser script, which is not in CI and had one flaky run before a fix (section 8).
- **The CI workflow** gained UI and image-build jobs but has still never run (no remote repository).

~~Next (M6): reproducible benchmarks (claim throughput, run latency, recovery delay, effect deduplication under faults, SSE polling cost), a failure-injection suite, and a written evaluation of results against the targets.~~ Done 2026-12-05 except **SSE polling cost**, which was not measured.

Added at M6:
- **The control plane caps throughput at about 900 tasks/s on the test laptop,** whatever the number of workers.
  - Each task costs two HTTP calls and about 3.4 transactions.
  - The claim's candidate-run query (`EXISTS` over RUNNING runs) is the most expensive statement.
  - Candidate fixes, none implemented: a ready-task partial index or queue table; batched claims; long-poll claims in place of idle polling.
- **Per-run claim serialization.** Wide DAGs with few runs see about 14 times the median scheduling delay of narrow ones (`claimNext` locks the run row). This is acceptable for the demo; it would need a different claim path for large fan-outs.
- **Small tasks are faster in-process.** For CPU tasks of about 0.65 ms, the sequential in-process executor beats every distributed configuration (1,546 vs at most 896 tasks/s).
- **The benchmarks describe one machine.**
  - All processes share 10 cores and talk over localhost.
  - The primary run had `fsync` and `synchronous_commit` off. A durable-settings subset (`-Pdurable=true`) measured about 11% lower throughput at no-op w1c4 and no difference beyond noise elsewhere. macOS fsync is not `F_FULLFSYNC`, so this is still not a power-loss measurement.
  - The ramp never reached saturation, so the latency knee is unknown.
  - Multi-host, Compose and SSE load were not benchmarked.
- **Host sleep corrupted 4 trials of the first run.** The harness now prevents sleep (`caffeinate`) and detects it (`hostSuspendedMs`). The bad run is kept with an explanation.
- **The concurrent property test has no oracle.** It did not catch a disabled fencing check; the sequential oracle test did.
- **The JFR profile is thin** (60 samples). No in-process hotspot was identified, so JMH was not used.
- **CI has never run.** The workflow now includes a `benchmark-smoke` job, but "CI evidence" (the M6 gate) needs a push to a remote repository, which needs the owner's approval.

Next (beyond the spec's milestones): push and run CI; lower the per-task cost of claims (index or queue table, batching); extend the ramp to saturation; benchmark the Compose deployment and SSE load; authentication before any public hosting.

## 10. Append-only engineering change history

### Baseline — proposed specification
- Date: 2026-12-05 (starter document creation).
- Milestone: M0 planned; no code verified.
- Change: initial architecture proposal and documentation contract.
- Reason: establish project scope, design hypotheses, correctness targets and a durable record of future changes.
- Affected files: starter specification, repository instructions, this document.
- Verification: document created only; no implementation, tests or benchmarks performed.
- Remaining risk: all proposed mechanisms require implementation and verification.

### 2026-12-05 — M0: repository and build scaffold
- Date / milestone / commit: 2026-12-05 / M0 / no commit. Local git repository initialised, nothing committed (awaiting user review).
- What changed / why: established a reproducible build so later milestones have a working test command.
- Affected files: `settings.gradle.kts`, `build.gradle.kts`, `gradle/libs.versions.toml`, `gradle/wrapper/*`, `gradlew*`, `engine-core/build.gradle.kts`, `.gitignore`, `.github/workflows/ci.yml`, `README.md`, `CHANGELOG.md`, `docs/API.md`, `docs/BENCHMARKS.md`, `docs/adr/0001`–`0003`, `CLAUDE.md` (build commands section).
- Previous → new behaviour: documents only → buildable single-module Gradle project.
- Architecture impact: accepted ADR-0001 (formalises the baseline proposals unchanged). ADR-0002 defers creating modules other than `engine-core`. ADR-0003 records the toolchain gap (no local JDK 21).
- Migration/rollback: none (no persisted state).
- Verification: `./gradlew build` → BUILD SUCCESSFUL. The CI workflow has not run: there is no remote repository.
- Remaining risk: CI unverified; Java 21 runtime unverified locally.

### 2026-12-05 — M1: pure Java DAG engine and local executor
- Date / milestone / commit: 2026-12-05 / M1 / no commit.
- What changed / why: implemented the scheduling semantics in the pure domain before persistence, per the M1 gate.
- Affected files: `engine-core/src/main/java/dev/orchestrix/engine/{dag,state,run,handler,local,demo}/*`, `engine-core/src/test/java/dev/orchestrix/engine/{dag,state,run,local}/*`, `docs/adr/0004-m1-in-memory-run-model-and-local-executor.md`.
- Previous → new behaviour: none → DAG validation with Kahn's algorithm; explicit task and run transition tables; readiness counters; fail-fast; per-run ordered events; bounded in-process execution; synthetic order-fulfillment demo.
- Guarantee impact: in-memory only. Within one JVM: no task starts before all its parents succeeded; duplicate completions are rejected without releasing dependencies twice; a run is SUCCEEDED only if all tasks succeeded. No durability or restart guarantees yet.
- API/schema/deployment impact: none (no HTTP API or schema yet).
- Alternatives: see ADR-0004.
- Verification: `./gradlew build` → 33 tests, 0 failures. `--rerun-tasks` ×5 → all passed. `runLocalDemo` → SUCCEEDED with overlapping fraud and stock branches.
- Remaining limitations: no retries, timeouts or cancellation; non-durable; the handler input/output schema is untyped `Map<String,Object>`.

### 2026-12-05 — M2: durable orchestrator on PostgreSQL
- Date / milestone / commit: 2026-12-05 / M2 / no commit (local repository, nothing committed).
- What changed / why: made runs durable and schedulable from PostgreSQL per the M2 gate, reusing the engine's transition rules.
- Affected files: new module `orchestrator/` (build, `application.yml`, `db/migration/V1__initial_schema.sql`, packages `api`, `config`, `definition`, `error`, `run`, `scheduler`, tests `RunStoreIT`, `ApiIT`, `RestartRecoveryIT`, `support/*`). In engine-core: `WorkflowRun` (`restore`, `markAttemptLost`, `markRetryReady`, `newEvents`, `contextFor`, `lastSequence`), `WorkflowEvent.Type.TASK_ATTEMPT_LOST`, null-tolerant copies in `TaskContext`/`TaskResult`, 5 new `WorkflowRunTest` cases. Also `settings.gradle.kts`, `gradle/libs.versions.toml`, ADR-0005, ADR-0006, an ADR-0002 status note, `docs/API.md`, `README.md`, `CHANGELOG.md`, `CLAUDE.md`.
- Previous → new behaviour: in-memory execution only → submitted runs persist in PostgreSQL; an in-process scheduler claims with `SKIP LOCKED`, executes registered handlers, records fenced completions and recovers orphaned attempts on restart. REST API for definitions, runs and events.
- Guarantee impact: section 5 now lists verified guarantees. Execution is at-least-once across restarts.
- API/schema impact: new API (`docs/API.md`); schema V1.
- Deployment impact: runnable jar plus a PostgreSQL URL (`ORCHESTRIX_DB_URL`); `devPostgres` for local use. No container deployment yet.
- Alternatives: ADR-0005, ADR-0006.
- Migration/rollback: first migration. Rolling back means dropping the database (synthetic data only).
- Verification: see section 8 (56 tests; 3 clean reruns; manual HTTP and restart check).
- Remaining limitations / risks: see section 9 "Added at M2".

### 2026-12-05 — M3: remote workers, worker protocol, Compose deployment
- Date / milestone / commit: 2026-12-05 / M3 / no commit (local repository, nothing committed).
- What changed / why: moved handler execution into independent worker processes per the M3 gate; made the orchestrator a pure control plane.
- Affected files: new modules `contracts/`, `worker/`, `integration-tests/`. Orchestrator: `V2__workers_and_attempts.sql`, `worker/*` (protocol controller, auth filter, worker store, worker query), `run/RunStore.java` (owner, attempts, idempotent claims, capability filter, REPORT_REJECTED), `config/OrchestrixProperties.java`, `definition/WorkflowService.java`, `application.yml`. Removed `scheduler/DurableScheduler.java`, `scheduler/SchedulerLock.java`, `config/HandlerConfig.java`, `RestartRecoveryIT`. engine-core: `WorkflowEvent.Type.REPORT_REJECTED`. Tests: `RunStoreIT` (rewritten for workers), `ApiIT` (in-JVM HTTP worker), new `WorkerProtocolIT`, `MultiProcessIT`. Deployment: `Dockerfile`, `.dockerignore`, `docker-compose.yml`, `.env.example`, `.gitignore` (`.env`). Docs: ADR-0007, status notes on ADR-0003/0005/0006, API, README, CHANGELOG, CLAUDE.md.
- Previous → new behaviour: in-process execution with startup recovery → remote pull-based workers. An orchestrator restart no longer interrupts work. A worker crash is not yet recovered.
- Guarantee impact: section 5 updated. The M2 restart-recovery guarantee is withdrawn; the orchestrator-crash guarantee is added (workers alive).
- API/schema impact: new internal protocol, `GET /api/v1/workers`, schema V2 (additive).
- Deployment impact: first containerised deployment (Compose, localhost-bound API, non-root read-only containers, resource limits, secrets from `.env`).
- Alternatives: ADR-0007.
- Migration/rollback: V2 is additive. Rolling back to M2 code would re-enable startup recovery and steal live worker tasks, so don't run M2 and M3 binaries against the same database.
- Verification: section 8 "M3 evidence".
- Remaining limitations / risks: section 9 "Added at M3".

### 2026-12-05 — M4: leases, reaper, retries, timeouts, effect ledger
- Date / milestone / commit: 2026-12-05 / M4 / no commit (local repository, nothing committed).
- What changed / why: recover crashed or stalled workers' attempts, retry transient failures with backoff and jitter, bound attempts with timeouts, and keep simulated side effects single across retries, per the M4 gate.
- Affected files: engine-core `dag/RetryPolicy.java` (new), `dag/TaskDefinition.java` (`timeoutMs`, `retry`), `dag/DagValidator.java` and `ValidationError.java` (`INVALID_TIMEOUT`, `INVALID_RETRY_POLICY`), `handler/TaskResult.java` (`retryable`), `handler/HandlerRegistry.java` (`handlers()`), `run/WorkflowRun.java` (attempts, retry decisions, `retryDelays`, `withJitter`, `restore` takes attempts), `run/WorkflowEvent.java` (`TASK_ATTEMPT_FAILED`, `TASK_RETRY_SCHEDULED`); tests `RetryPolicyTest` (new), `WorkflowRunTest`. contracts `WorkerProtocol.java` (lease fields, `retryable`, task heartbeat and effect DTOs). orchestrator `V3__leases_retries_effects.sql`, `run/RunStore.java`, `run/LeaseReaper.java` (new), `effect/EffectLedger.java` (new), `worker/WorkerProtocolController.java`, `config/OrchestrixProperties.java`, `application.yml`, `OrchestratorApplication.java` (javadoc); tests `LeaseAndRetryIT`, `WorkerLeaseIT` (new), `WorkerProtocolIT`, `support/DatabaseTest.java` (reaper disabled), `support/TestHandlers.java` (`slow`). worker `WorkerRuntime.java`, `OrchestratorClient.java`, `WorkerMain.java`, `WorkerFaults.java` (new), `DemoEffectHandlers.java` (new). integration-tests `Cluster.java`, `WorkerFailureIT.java` (new). Docs: ADR-0008, ADR-0007 status, this document, `docs/API.md`, `README.md`, `CHANGELOG.md`, `CLAUDE.md`.
- Previous → new behaviour: a crashed worker's tasks stayed RUNNING forever; every failure was terminal → attempts are leased and reaped; transient failures, lost and timed-out attempts are retried up to `maxAttempts` with jittered backoff; reports after the deadline are refused; demo payment and reservation effects are deduplicated by idempotency key.
- Guarantee impact: section 5 adds worker-crash recovery, stale-report rejection after reaping, effect deduplication for keyed effects, and renewal/reap mutual exclusion. Execution is at-least-once.
- API/schema impact: new internal routes `/tasks/{id}/heartbeat` and `/demo-effects`; `TaskAssignment` gains `leaseDurationMs` and `timeoutMs`; `FailTaskRequest` gains optional `retryable`; definitions accept `timeoutMs` and `retry`; new event types; schema V3 (additive, plus a backfill of RUNNING rows).
- Deployment impact: new settings `ORCHESTRIX_LEASE_DURATION` (15 s) and `ORCHESTRIX_REAPER_INTERVAL` (1 s); worker env `ORCHESTRIX_WORKER_FAULTS` (test only, off by default).
- Alternatives: ADR-0008.
- Migration/rollback: V3 migrates an M3 database in place (verified on the Compose volume). M3 binaries on a V3 database would run without a reaper; do not mix versions.
- Verification: section 8 "M4 evidence".
- Remaining limitations / risks: section 9 "Added at M4".

### 2026-12-05 — M5: console, SSE, predefined workloads, restricted demo controls
- Date / milestone / commit: 2026-12-05 / M5 / no commit (local repository, nothing committed).
- What changed / why: met the M5 gate. Visitors can start predefined workloads, inject restricted faults and watch the backend's real recovery live.
- Affected files:
  - contracts `WorkerProtocol.java`: `acceptsDemoFaults`; `WorkerHeartbeatResponse`.
  - engine-core `demo/CiPipelineDemo.java`, `demo/RecoveryDemo.java`, `demo/DemoCatalog.java` (new); `OrderFulfillmentDemo.java`.
  - orchestrator:
    - `V4__demo_controls.sql`, `application.yml`, `config/OrchestrixProperties.java`, `definition/PredefinedWorkflows.java`;
    - `error/TooManyRequestsException.java` and `UnauthorizedException.java` (new), `api/ApiExceptionHandler.java`;
    - `worker/WorkerStore.java`, `worker/WorkerProtocolController.java`;
    - `run/RunStore.java`, `RunService.java`, `RunViews.java`, `RunQueries.java`;
    - `api/RunController.java`, `api/OperationsController.java` (new);
    - `stream/RunEventStreams.java`, `stream/RunStreamController.java` (new);
    - `demo/DemoSessions.java`, `demo/DemoController.java` (new);
    - `static/openapi.yaml` (new);
    - tests `DemoControlsIT`, `RunStreamIT`, `OpenApiContractIT`, `support/Http.java` (new), `ApiIT`, `support/DatabaseTest.java`.
  - worker `WorkerRuntime.java`, `WorkerFaults.java`, `OrchestratorClient.java`, `WorkerMain.java`, `DemoEffectHandlers.java`.
  - integration-tests `GuidedDemoIT.java` (new).
  - New `ui/` (package.json and lock, tsconfig, Vite config, `src/**`, `nginx/default.conf`).
  - Deployment: `Dockerfile` (`ui-build`, `ui` targets), `docker-compose.yml` (`ui` service, demo controls, worker opt-in), `.dockerignore`, `.gitignore`, `.env.example`, `.github/workflows/ci.yml` (`ui`, `images` jobs).
  - Docs: ADR-0009, this document, `docs/API.md`, `README.md`, `CHANGELOG.md`, `CLAUDE.md`.
- Previous → new behaviour: API only, with fault injection only through env vars at worker start → a web console with a live DAG, attempts, lease timers, a durable event timeline and the effect ledger; SSE streams; three predefined workloads; session-limited crash and partition commands for opted-in workers.
- Guarantee impact: none to the engine. Section 5 adds the demo, command-delivery, quota and stream guarantees.
- API/schema impact:
  - New public routes (`docs/API.md`). `GET /runs/{id}` adds fields (additive).
  - The worker heartbeat may return 200 with a command, but only to workers that opted in; every other worker still always gets 204.
  - Registration accepts an optional `acceptsDemoFaults`.
  - Schema V4 (additive).
- Deployment impact:
  - Console on `127.0.0.1:${ORCHESTRIX_UI_PORT:-3000}`.
  - `ORCHESTRIX_DEMO_CONTROLS_ENABLED` (default false in the jar, true in Compose); `ORCHESTRIX_WORKER_ACCEPT_DEMO_FAULTS` (Compose workers opt in).
  - Worker heartbeat interval 2 s.
- Alternatives: ADR-0009.
- Migration/rollback: V4 applied in place to the M4 Compose volume (verified). Workers that do not opt in never receive commands. Running an M4 orchestrator on a V4 database was not tested; the V4 columns and table are additive and would go unused.
- Verification: section 8, "M5 evidence".
- Remaining limitations / risks: section 9, "Added at M5".

### 2026-12-05 — M6: metrics, benchmarks, regression suite, demo packaging
- Date / milestone / commit: 2026-12-05 / M6 / no commit (local repository, nothing committed).
- What changed / why: met the M6 work items (load testing, profiling, correctness regression suite, docs, packaging). The scheduler had to be observable, and claims about it had to rest on measured evidence.
- Affected files:
  - engine-core: `demo/BenchmarkHandlers.java` (new), `demo/DemoCatalog.java`; test `BenchmarkHandlersTest` (new).
  - orchestrator: `metrics/RunMetrics.java`, `metrics/QueueMetrics.java` and `metrics/MetricsConfig.java` (new); `run/RunStore.java` (metrics, `waitedMs`, `RETURNING` durations); `application.yml` (bench task types, Prometheus and metrics exposure, sample interval); `build.gradle.kts`; `gradle/libs.versions.toml` (micrometer-registry-prometheus).
  - orchestrator tests: `MetricsIT` and `RandomizedScheduleIT` (new).
  - integration-tests: `DatabaseOutageIT` (new); `Cluster.java` (external database URL); `WorkerFailureIT.java` (deterministic SIGSTOP-then-SIGKILL).
  - New module `benchmarks/` (`BenchMain`, `TrialRunner`, `TrialSpec`, `BenchCluster`, `Sampler`, `Invariants`, `JfrSummary`, `Report`, `Stats`, `Environment`) and `settings.gradle.kts`.
  - Results: `benchmarks/results/20261205-123031-full/` (with `ANOMALIES.md`), `20261205-124917-full/`, `20261205-130015-full-durable/`.
  - `scripts/demo.sh` (new); `Dockerfile` and `.dockerignore` (benchmarks build script in the image context); `.github/workflows/ci.yml` (`benchmark-smoke` job).
  - Docs: ADR-0010, this document, `docs/BENCHMARKS.md`, `docs/API.md`, `README.md`, `CHANGELOG.md`, `CLAUDE.md`.
- Previous → new behaviour:
  - Before: no metrics beyond Spring defaults; no performance data; correctness tests were hand-written scenarios only; the Compose demo was a manual multi-step procedure.
  - After: scheduler metrics, published after commit and exported for Prometheus; a process-level benchmark harness with recorded results; randomized oracle and database-outage tests; `scripts/demo.sh`.
- Guarantee impact: no engine semantics changed. Section 5 adds the randomized-oracle, outage, metrics and benchmark-invariant evidence. The M5 risk "503 mapping untested" is closed.
- API/schema impact: `/actuator/prometheus` and `/actuator/metrics` exposed on the orchestrator port. They are not proxied by nginx and not in `openapi.yaml`, which covers `/api` only. No schema migration.
- Deployment impact: new task types are accepted by default (`bench_*`); Compose workers advertise them through the shared catalogue. property `orchestrix.metrics.sample-interval` (default 5 s).
- Alternatives: ADR-0010 (k6, JMH, benchmarking Compose, harness-side timestamps, incrementing meters inside transactions, scrape-time sampling).
- Migration/rollback: no schema change. Rolling back the code removes the metrics and the `bench_*` task types. Existing rows are unaffected. Rollback was not tested.
- Verification: section 8, "M6 evidence".
- Remaining limitations / risks: section 9, "Added at M6".

### Entry template (copy for each material change; do not overwrite prior entries)

- Date / milestone / actual commit or PR (if known):
- What changed / why:
- Affected components and exact files:
- Previous behavior → new behavior:
- Architecture / guarantee / API / schema / deployment impact:
- Alternatives considered / ADR reference:
- Migration or rollback implications:
- Verification commands and observed results (or not run, with reason):
- Remaining limitations / risks:
- Related benchmark/test evidence:
