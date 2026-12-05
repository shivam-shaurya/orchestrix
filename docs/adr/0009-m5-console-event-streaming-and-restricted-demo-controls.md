# ADR-0009: M5 web console, SSE event streaming and restricted demo controls

- Status: Accepted
- Date: 2026-12-05
- Milestone: M5
- Amends: ADR-0007 (worker heartbeat may now return a command), ADR-0008 (fault injection is no longer env-var only)

## Context

M5 requires a guided demo whose recovery the visitor can provoke and watch, driven by the real backend: a console with the DAG, attempts, workers and event history; live updates; predefined workloads; and failure controls. The specification also forbids exposing the Docker socket or unrestricted process control to the web-facing service. It forbids faking recovery in the frontend, and requires limits on input, workloads and sessions.

## Decision

1. **Faults as opted-in heartbeat commands, not container control.**
   - `POST /api/v1/demo/workers/{id}/crash|partition` stores a single pending command (`CRASH` or `PARTITION:<ms>`, enforced by a `CHECK`) on the worker row.
   - The worker receives the command in the response to its next heartbeat, taken atomically with `FOR NO KEY UPDATE` in a CTE so it is delivered at most once.
   - Only workers started with `ORCHESTRIX_WORKER_ACCEPT_DEMO_FAULTS=true` that registered with `acceptsDemoFaults` and are HEALTHY are eligible.
   - `CRASH` makes the worker call `Runtime.halt(137)`.
   - `PARTITION` makes it stop heartbeats, lease renewals, claims and reports for the given duration, then deliver its late report, which the fencing token rejects.
   - The orchestrator never touches processes or containers; Compose's restart policy brings crashed workers back.
2. **Demo sessions are quotas, not identities.**
   - `POST /api/v1/demo/sessions` creates a server-side session with a TTL (30 min), a run quota (30), a fault quota (10) and a cap on active sessions (20, enforced under an advisory transaction lock).
   - Spending is a conditional `UPDATE`, so concurrent requests cannot overspend.
   - Workloads are capped at 10 runs per request and refused with 429 when 100 runs are active.
   - Expired sessions are deleted lazily, one day after expiry.
   - Controls are **off by default** (`ORCHESTRIX_DEMO_CONTROLS_ENABLED=false` → 404); Compose turns them on.
3. **Predefined workloads only.**
   - Three registered workflows: `order-fulfillment`, `recovery-demo` (slow checks, and a payment that performs its keyed effect then holds for `holdMs` ≤ 20 s) and `ci-pipeline`.
   - The server generates synthetic input marked `"synthetic": true`. No arbitrary definitions, code or URLs enter through demo controls.
4. **SSE from the durable event table.**
   - `GET /api/v1/runs/{id}/stream` sends `workflow-event` messages with `id = seq`, resumes after `max(afterSeq, Last-Event-ID)`, and sends `end` once the run is terminal and fully delivered.
   - One scheduler thread polls all open streams (default every 300 ms), reading the status before the events, so the final events are never cut off.
   - Connections are capped (100 → 429), with keep-alive comments.
   - The stream is a view of committed history, so a reconnect never skips or repeats events.
5. **Console: React + TypeScript + React Flow, served by nginx on the same origin.**
   - Vite builds the console; nginx-unprivileged serves it and proxies only `/api/`, `/openapi.yaml` and `/actuator/health`.
   - `/internal/` and other actuator paths return 404 at the proxy.
   - Because the origin is shared, the orchestrator sends no CORS headers. A cross-site page cannot read the API, and it cannot send the JSON `POST`s that start workloads or faults: those need a preflight that is refused.
   - nginx adds a CSP, `X-Frame-Options: DENY` and a per-IP request rate limit, with buffering disabled for the stream route.
   - Every displayed state comes from `GET /runs/{id}` snapshots, refetched after each streamed event. Countdowns use the snapshot's `serverTime` plus local elapsed time.
6. **API polish:**
   - `GET /runs/{id}` gains attempt history, owner, fencing token, lease, deadline, retry time, ledger effects and `serverTime`.
   - New endpoints:
     - `GET /runs/{id}/tasks`;
     - `POST /runs/{id}/rerun`;
     - `GET /failed-tasks`;
     - `GET /stats` (database aggregates only).
   - Database outages map to 503.
   - A hand-written `openapi.yaml` is served and checked by a test against the registered routes.

## Alternatives considered

- **Docker socket or a sidecar that kills containers.** This is a real SIGKILL and is the most faithful fault. It was rejected because it hands host-level control to a web-reachable path, which the specification forbids. The self-termination path is a weaker fault, since the worker cooperates in its own death. The external SIGKILL remains covered by `WorkerFailureIT` and the M4 Compose test.
- **Faults through the internal protocol only (no public route).** This would not meet the "guided demo" gate.
- **WebSockets.** Bidirectional, which is not needed here, and resume semantics would have to be built by hand. SSE gives `Last-Event-ID` for free.
- **LISTEN/NOTIFY instead of polling for SSE.** Lower latency and no idle queries, but it needs a dedicated connection and still needs a catch-up read. Polling one indexed range query per open stream is simple and bounded by the connection cap; revisit in M6 if measurements show a cost.
- **Per-visitor sandboxes (separate worker pools per session).** True isolation, but far more infrastructure than a local demo needs. Recorded as required before any public hosting.
- **A router or state library in the console.** Hash routing and a small polling hook are enough for five pages.

## Consequences

- **Sessions limit volume; they do not isolate.** Every session sees every run and can fault any opted-in worker.
- **The active-run cap is soft.** A count followed by inserts, not atomic, so concurrent requests can overshoot it by a request's worth.
- **SSE latency is up to one poll interval**, plus one `SELECT` per open stream per interval.
- **The 503 mapping for database outages is not exercised by any test.**
- **The demo crash is cooperative** (`halt` on command), not an external kill.
- **Public internet hosting is not attempted and is not safe as configured:**
  - the public API has no authentication;
  - sessions are not isolation;
  - the worker token is shared.
