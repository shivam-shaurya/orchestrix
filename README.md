# Orchestrix

A Java DAG workflow execution engine for learning and portfolio work. It runs dependent tasks, executes independent branches in parallel, and is being built step by step towards durable PostgreSQL-backed runs and independent worker processes with leases, retries and fencing.

> **Status: M6 (all specified milestones done, verified locally).**
> - Durable runs in PostgreSQL.
> - Independent worker processes over an authenticated REST protocol.
> - Worker-crash recovery through leases, retries with backoff, timeouts and an idempotent demo effect ledger.
>
> - A web console with a live DAG and a guided failure demo, in Docker Compose.
> - Scheduler metrics (Prometheus), a randomized correctness regression suite, and reproducible benchmarks measured on one laptop ([`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)).
>
> CI is configured but has never run (no remote repository yet). This is a local demo, **not** a hardened public service. See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for what is verified and the evidence.

## What works today

- Workflow definitions validated as DAGs: unique ids, registered task types only, known references, no self, duplicate or cyclic dependencies. Kahn's algorithm gives a deterministic topological order.
- Explicit task (`PENDING → READY → RUNNING → SUCCEEDED/FAILED`, plus `RETRY_WAIT` and `SKIPPED`) and run (`RUNNING → SUCCEEDED/FAILING → FAILED`) state machines.
- Fan-out and fan-in using remaining-parent counters. Duplicate completions are rejected.
- Fail-fast: the first failure skips unstarted work and lets in-flight tasks finish.
- A bounded-concurrency local executor, plus a synthetic order-fulfillment demo.
- **Orchestrator (M2):** runs persist in PostgreSQL. Submissions are idempotent, tasks are claimed with `FOR UPDATE SKIP LOCKED`, and completions are fenced.
- **Workers (M3):** independent processes pull tasks of the types they support and report with fencing tokens. Killing the orchestrator mid-workload loses no work (tested with real processes).
- **Recovery (M4):** each attempt holds a lease that its worker renews. If a worker dies or stalls, the reaper takes its attempts back and the task is retried elsewhere, with capped exponential backoff and jitter, up to its retry limit. Late reports from the old attempt are rejected. The demo payment and stock-reservation steps go through an idempotency-keyed effect ledger, so a retry after a crash replays the first result instead of "charging" twice. Execution is at-least-once; only keyed effects are deduplicated.
- **Console (M5):** start predefined synthetic workloads, watch a run's DAG change live (SSE), and press **Crash worker** or **Partition** on the worker holding the payment. You then see the backend recover: the attempt is marked LOST, retried on another worker registration, and the payment effect is replayed rather than repeated. Every number and state on screen comes from the server. Demo controls are session-limited, and they only reach workers that opted in. The web-facing services have no Docker socket and no process control.

## Quick start (Docker Compose)

```bash
scripts/demo.sh                 # one command: creates .env with random secrets if missing, builds, starts, waits until healthy
scripts/demo.sh stop            # stop containers (keep data); `scripts/demo.sh reset` also deletes the database volume
```

Or by hand:

```bash
cp .env.example .env            # set POSTGRES_PASSWORD and ORCHESTRIX_WORKER_TOKEN
docker compose up --build -d    # postgres, orchestrator (127.0.0.1:8080), worker-1..3, console (127.0.0.1:3000)
open http://127.0.0.1:3000      # guided demo: start recovery-demo, open the run, crash the payment's worker
curl -s localhost:8080/api/v1/workers
curl -s -X POST localhost:8080/api/v1/runs -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-1001' -d '{"workflow":"order-fulfillment","input":{"orderId":"ORD-1001"}}'
docker kill --signal KILL orchestrix-worker-2-1   # its attempts are reaped after the 15 s lease and finish elsewhere
curl -N localhost:8080/api/v1/runs/<runId>/stream # live events (SSE)
docker compose down             # add -v to delete the database volume
```

## Measured performance (one laptop; see [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md))

Measured on an Apple M5 laptop (10 cores), with every process on the same machine and PostgreSQL 18:

| Workload | Result |
|---|---|
| No-op tasks | About 900 tasks/s (median 882–928). Flat from 1 to 4 workers: the control plane and database are the limit. |
| 20 ms sleep tasks | 34.8 tasks/s with one slot; 477 with 16 slots (13.7×) |
| 7-task order workflow | About 160 tasks/s (23 runs/s), bound by the handlers' simulated work |
| Scheduling delay below saturation | p50 5–14 ms; p95 under 60 ms |
| Worker SIGKILL | Attempts reaped 0.2–0.9 s after the lease (5 s or 15 s) expired. No duplicate effects, no invariant violations |
| Orchestrator SIGKILL and restart | Back in about 1.2 s. 0 lost attempts, 0 re-executions |

These are measurements of one configuration, not capacity claims.

Reproduce them with `./gradlew :benchmarks:bench` (about 10 min). Metrics are at `localhost:8080/actuator/prometheus`.

## Build and run

Requirements: JDK 21 or newer. The code compiles with `--release 21`; local development used JDK 25. Gradle is fetched by the wrapper.

```bash
./gradlew build                          # compile + run all tests (integration tests start an embedded PostgreSQL 18)
./gradlew :engine-core:runLocalDemo      # in-memory demo, prints the event log
./gradlew :benchmarks:benchSmoke         # ~1 min benchmark harness check; :benchmarks:bench for the full suite

# Without Docker, three terminals:
./gradlew :orchestrator:devPostgres      # PostgreSQL on :54329, data kept in orchestrator/build/dev-postgres
./gradlew :orchestrator:bootRun          # API on :8080 (uses the dev-only worker token unless ORCHESTRIX_WORKER_TOKEN is set)
ORCHESTRIX_WORKER_TOKEN=dev-only-insecure-worker-token ./gradlew :worker:run

curl -s -X POST localhost:8080/api/v1/runs -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-1001' -d '{"workflow":"order-fulfillment","input":{"orderId":"ORD-1001"}}'
curl -s localhost:8080/api/v1/runs/<runId>
```

Console development (Node 26 LTS): `cd ui && npm ci && npm run dev` serves on :5173 and proxies `/api` to `localhost:8080`; `npm run typecheck`, `npm test` and `npm run build` are what CI runs. Without Node installed, run the same commands in the `node:lts-alpine` image, for example `docker run --rm -v $PWD/ui:/app -w /app node:lts-alpine npm test`.

Use `ORCHESTRIX_DB_URL`, `ORCHESTRIX_DB_USER` and `ORCHESTRIX_DB_PASSWORD` to point at another PostgreSQL. API reference: [`docs/API.md`](docs/API.md).

## Layout

```
engine-core/   pure domain: dag, state, run, handler, local executor, demo
contracts/     worker protocol DTOs
orchestrator/  Spring Boot control plane: API, PostgreSQL persistence, claims and reports
worker/        worker process: claim loop, registered handlers, reporting
integration-tests/  multi-process tests (orchestrator + worker JVMs, embedded PostgreSQL)
ui/            web console (React + TypeScript + React Flow; Vite; served by nginx in Compose)
docs/          ARCHITECTURE.md (living record), adr/, API.md, BENCHMARKS.md
benchmarks/    benchmark harness (real processes) and raw results in benchmarks/results/
scripts/       demo.sh: one-command Compose demo
```

## Non-goals

Exactly-once execution of arbitrary external side effects, arbitrary code or shell execution, high-availability PostgreSQL, Saga compensation and Kubernetes. See `ORCHESTRIX_MASTER_PROMPT.md` §3.
