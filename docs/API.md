# Orchestrix API

Status: the public run and definition API was implemented in M2; the internal worker protocol and `GET /api/v1/workers` in M3; leases, task heartbeats, retry and timeout settings and the demo effect service in M4. M5 added SSE streaming, run-detail extensions, rerun, failed tasks, stats, demo controls and an OpenAPI document (`GET /openapi.yaml`, checked against the implemented routes by `OpenApiContractIT`). The **public `/api/v1` routes have no authentication**: keep the service on localhost or a private network (Compose binds it to 127.0.0.1). The orchestrator sends no CORS headers; the console reaches it on the same origin through nginx.

Base URL: `http://localhost:8080` (override the port with `ORCHESTRIX_PORT`). Errors use RFC 9457 `application/problem+json`.

| Status | Meaning |
|---|---|
| 400 | Invalid definition (body has an `errors` list), malformed JSON, missing `workflow`, input over 16 KiB, bad paging |
| 404 | Unknown workflow, version or run |
| 401 | Demo route without a live session (`X-Demo-Session` missing, unknown or expired) |
| 409 | Definition version already exists with different content; Idempotency-Key reused with a different request; rerun of an unfinished run; command for a worker that is not opted in or not healthy |
| 429 | Demo quota exhausted, too many active sessions or active runs, too many open event streams |
| 503 | Database unavailable (mapping implemented, not covered by a test) |

## Workflow definitions

Definitions are immutable and versioned. Task `type` must be in the orchestrator's task-type catalogue (`orchestrix.task-types`); handlers for those types run in worker processes. The default catalogue is the synthetic order-fulfillment handlers (`validate_order`, `fraud_check`, `stock_check`, `reserve_stock_demo`, `payment_demo`, `invoice_demo`, `notification_demo`) plus, from M5, `slow_check_demo`, `payment_slow_demo` and `ci_checkout`, `ci_build`, `ci_lint`, `ci_test`, `ci_package`, `ci_report`. The predefined workflows registered at startup are `order-fulfillment` v1, `recovery-demo` v1 (the order shape with 3 s checks, and a payment that performs its keyed effect and then holds for `input.holdMs`, default 10 000, max 20 000; timeout 45 s; retry `{3, 1000, 5000}`) and `ci-pipeline` v1 (checkout → build-api, build-worker, lint → unit-tests, integration-tests → package → report).

```bash
curl -s -X POST localhost:8080/api/v1/workflows -H 'Content-Type: application/json' -d '{
  "name": "mini-order", "version": 1,
  "tasks": [
    {"id": "validate", "type": "validate_order"},
    {"id": "fraud",    "type": "fraud_check", "dependsOn": ["validate"]},
    {"id": "stock",    "type": "stock_check", "dependsOn": ["validate"]}
  ]}'
```

Each task may also set `timeoutMs` (100–3600000; default 60000), which bounds one attempt, and `retry` `{"maxAttempts": 1-20, "initialBackoffMs", "maxBackoffMs"}` (default `{3, 500, 10000}`). The backoff after the n-th failed attempt is uniform in `[b/2, b]`, where `b = min(maxBackoffMs, initialBackoffMs·2^(n-1))`. Omitted backoff fields mean 0.

```json
{"id": "payment", "type": "payment_demo", "dependsOn": ["reserve"], "timeoutMs": 30000,
 "retry": {"maxAttempts": 5, "initialBackoffMs": 1000, "maxBackoffMs": 30000}}
```

- `POST /api/v1/workflows` → **201** stored, **200** identical definition already stored, **409** same name and version with different content, **400** validation errors (all reported: `CYCLE`, `UNKNOWN_TASK_TYPE`, `UNKNOWN_DEPENDENCY`, `SELF_DEPENDENCY`, `DUPLICATE_TASK_ID`, `INVALID_TIMEOUT`, `INVALID_RETRY_POLICY`, …).
- `GET /api/v1/workflows` lists all versions. `GET /api/v1/workflows/{name}/{version}` returns one.

## Runs

```bash
curl -s -X POST localhost:8080/api/v1/runs -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-1001' \
  -d '{"workflow": "order-fulfillment", "input": {"orderId": "ORD-1001-SYNTHETIC"}}'
```

- `POST /api/v1/runs` takes the body `{"workflow": name, "version": optional (latest if omitted), "input": object}` and the optional header `Idempotency-Key` (1–200 chars).
  - **201** new run (`Location: /api/v1/runs/{runId}`).
  - **200** same key and same request (workflow, version as sent, input; JSON key order ignored): returns the **original** run, even after a newer definition version exists.
  - **409** same key with a different request.
- `GET /api/v1/runs?limit=50` returns the most recent runs (limit 1–500).
- `GET /api/v1/runs/{runId}` returns `{run, input, tasks[], effects[], serverTime}`.
  - Each task has `taskKey, type, state, attempts, dependsOn, output, error, startedAt, finishedAt, updatedAt`. From M5 it also has:
    - `ownerWorkerId`, `ownerWorkerName`, `fencingToken`, `leaseExpiresAt` and `attemptDeadline`, set while RUNNING;
    - `availableAt`, when a RETRY_WAIT task becomes claimable;
    - `attemptHistory[]`: `{attempt, workerId, workerName, fencingToken, outcome (RUNNING|SUCCEEDED|FAILED|LOST|TIMED_OUT), error, claimedAt, finishedAt}`.
  - `effects[]` lists the run's demo-ledger entries: `{effectKey, effectType, requestCount, result, createdAt, lastRequestedAt}`. A `requestCount` above 1 means replays, not repeated effects.
  - `serverTime` is the database clock at the snapshot, for computing countdowns without clock skew.
- `GET /api/v1/runs/{runId}/tasks` returns the `tasks[]` above.
- `POST /api/v1/runs/{runId}/rerun` (optional `Idempotency-Key`) creates a new run with the same definition version and input. **201**, **200** on an idempotent replay, **404**, or **409** unless the run is SUCCEEDED or FAILED.
- `GET /api/v1/runs/{runId}/events?afterSeq=0&limit=200` returns events in per-run sequence order (`seq` is contiguous from 1). Poll with `afterSeq` set to the last `seq` you saw.

### Event stream (SSE)

`GET /api/v1/runs/{runId}/stream?afterSeq=0` returns `text/event-stream` of the run's durable events.
- Each event is `event: workflow-event`, with `id: <seq>` and `data: {seq, type, taskKey, detail, at}`.
- Delivery resumes after `max(afterSeq, Last-Event-ID)`. Browsers send `Last-Event-ID` automatically on reconnect, so no event is skipped or repeated.
- When the run is terminal and every event has been sent, the server sends `event: end` (data = final status) and closes the stream. Idle streams get comment keep-alives (15 s).
- Errors: **400** non-numeric cursor; **404** unknown run; **429** over `orchestrix.streams.max-connections` (100).
- Latency is up to one poll interval (300 ms).

```bash
curl -N localhost:8080/api/v1/runs/<runId>/stream
```

Run statuses: `RUNNING`, `FAILING`, `SUCCEEDED`, `FAILED`. Task states: `PENDING`, `READY`, `RUNNING`, `RETRY_WAIT`, `SUCCEEDED`, `FAILED`, `SKIPPED`. Event types: `RUN_STARTED`, `TASK_READY`, `TASK_STARTED` (detail `attempt N`), `TASK_SUCCEEDED`, `TASK_FAILED`, `TASK_SKIPPED`, `TASK_ATTEMPT_LOST` (lease expired or timed out), `TASK_ATTEMPT_FAILED` (retryable failure reported), `TASK_RETRY_SCHEDULED` (detail `attempt N of M in D ms`), `REPORT_REJECTED`, `RUN_FAILING`, `RUN_SUCCEEDED`, `RUN_FAILED`.

## Workers (public, read-only)

- `GET /api/v1/workers` returns workers seen in the last hour: `id, name, capabilities, maxConcurrency, registeredAt, heartbeatAt, health (HEALTHY | STALE), runningTasks`. Health is advisory: a worker is STALE after `orchestrix.worker.stale-after` (default 20 s) without a heartbeat. Task ownership never depends on it.

- From M5, each worker also has `acceptsDemoFaults` and `pendingCommand`.

## Operations views

- `GET /api/v1/failed-tasks?limit=100` lists tasks in state FAILED, newest first: `{runId, workflow, version, runStatus, taskKey, type, attempts, error, finishedAt}`.
- `GET /api/v1/stats` returns database aggregates, nothing estimated: `runsByStatus`, `tasksByState`, `attemptsByOutcome`, `reportsRejected`, `effects`, `effectRequests`, `effectReplays`, `workersHealthy`, `workersStale` and `serverTime`.

## Demo controls (`/api/v1/demo`)

These are disabled unless `ORCHESTRIX_DEMO_CONTROLS_ENABLED=true` (Compose sets it); when disabled, every route except `GET /api/v1/demo` returns **404**. Sessions are quotas, not isolation (ADR-0009). Mutating routes need the header `X-Demo-Session: <sessionId>`.

| Route | Body | Responses |
|---|---|---|
| `GET /api/v1/demo` | none | 200 `{controlsEnabled, workflows[], limits{}}` |
| `POST /api/v1/demo/sessions` | none | 201 `{sessionId, expiresAt, runsStarted, faultsInjected, limits}`; 429 too many active sessions (20) |
| `GET /api/v1/demo/sessions/{id}` | none | 200 as above; 401 unknown or expired |
| `POST /api/v1/demo/workloads` | `{"workflow": predefined name, "count": 1-10 (default 1), "holdMs": 0-20000 (optional)}` | 202 `{workflow, runIds[]}` (synthetic input generated by the server); 400 invalid; 401; 429 session run quota (30) or active-run cap (100, soft) |
| `POST /api/v1/demo/workers/{id}/crash` | none | 202 `{workerId, command: "CRASH"}`; 404 unknown worker; 409 not opted in, stale or a command already pending; 401; 429 fault quota (10) |
| `POST /api/v1/demo/workers/{id}/partition` | `{"durationMs": 1000-60000}` (optional; default lease + 5 s) | 202 `{workerId, command: "PARTITION:<ms>"}`; otherwise as for crash |

Each fault is delivered on the worker's next heartbeat, at most once. A refused command (404 or 409) does not use up fault quota. `CRASH` makes the worker halt with exit code 137. `PARTITION` makes it stop heartbeats, lease renewals, claims and reports for the given duration; its late report is then rejected (`REPORT_REJECTED`).

## Internal worker protocol (`/internal/v1`)

For worker processes only. Every request needs `X-Orchestrix-Worker-Token: <ORCHESTRIX_WORKER_TOKEN>`; otherwise **401**. DTOs are defined in `contracts/…/WorkerProtocol.java`.

| Route | Body | Responses |
|---|---|---|
| `POST /internal/v1/workers/register` | `{"name","capabilities":[types],"maxConcurrency":1-256,"acceptsDemoFaults":bool (optional, M5)}` | 201 `{"workerId","heartbeatIntervalMs"}`; 400 invalid |
| `POST /internal/v1/workers/{workerId}/heartbeat` | none | 204; 200 `{"command":"CRASH"\|"PARTITION:<ms>"}` (M5, only to opted-in workers); 404 unknown worker (re-register) |
| `POST /internal/v1/workers/{workerId}/claim` | `{"claimRequestId": uuid}` | 200 `TaskAssignment`; 204 nothing claimable; 404 unknown worker |
| `POST /internal/v1/tasks/{taskRunId}/complete` | `{"workerId","fencingToken","output":{}}` | 200 `{"outcome":"APPLIED"\|"DUPLICATE"}`; 409 stale or not the owner; 404 |
| `POST /internal/v1/tasks/{taskRunId}/fail` | `{"workerId","fencingToken","error","retryable":bool (optional, default false)}` | as for complete |
| `POST /internal/v1/tasks/{taskRunId}/heartbeat` | `{"workerId","fencingToken"}` | 200 `{"leaseExpiresInMs"}`; 409 attempt no longer current (stop it, discard its result); 404 |
| `POST /internal/v1/demo-effects` | `{"effectKey" (1-200 chars),"effectType":"payment_demo"\|"reserve_stock_demo","request":{}}` | 200 `{"result":{},"replayed":bool,"requestCount"}`; 409 key reused with a different request; 400 |

`TaskAssignment` = `{taskRunId, runId, taskKey, taskType, fencingToken, attempt, input, parentOutputs, leaseDurationMs, timeoutMs}`.

Semantics:
- A worker receives only READY tasks whose type it advertised. The oldest active run is served first.
- **Idempotent claim:** retrying a claim with the same `claimRequestId` returns the same assignment while that attempt is still current (task RUNNING, same token, same owner). Use this after a network error so a committed claim is not stranded.
- A worker also receives RETRY_WAIT tasks whose backoff has elapsed.
- A report is applied only if the task is RUNNING, `fencingToken` is current, `workerId` is the owner and the attempt deadline (`timeoutMs` after the claim) has not passed. A repeat of an applied report from the same worker returns `DUPLICATE`. Any other report returns 409 and is recorded as a `REPORT_REJECTED` run event. A report after the deadline also times the attempt out.
- **Leases:** renew each running attempt via `/tasks/{id}/heartbeat` about every `leaseDurationMs / 3`. If renewals stop for `leaseDurationMs`, the reaper (every `orchestrix.reaper.interval`, default 1 s) marks the attempt `LOST` and the retry policy decides between retry and failure. An attempt past its deadline is marked `TIMED_OUT`. A lapsed lease that has not been reaped yet can still be renewed and reported.
- **Demo effects:** a simulated external service. The first request for a key performs the "effect" (a new `paymentId`/`reservationId`); later identical requests replay it. Nothing real is charged or reserved.

## Operations

- `GET /actuator/health` (plus `/actuator/health/liveness` and `/readiness`). Through the console's nginx only `/actuator/health` is proxied; `/internal/**` and other actuator paths return 404 there.
- `GET /openapi.yaml`: OpenAPI 3.1 description of every `/api/v1` route.
- `GET /actuator/metrics` and `GET /actuator/prometheus` (M6): scheduler meters (ADR-0010). Recorded after commit, so rolled-back transitions never count.

  | Meter | Meaning |
  |---|---|
  | `orchestrix_events_total{type}` | Committed workflow events: `TASK_STARTED` = claims, `TASK_SUCCEEDED`, `TASK_FAILED`, `TASK_RETRY_SCHEDULED`, `TASK_ATTEMPT_LOST`, `REPORT_REJECTED`, … |
  | `orchestrix_scheduling_delay_seconds` | Histogram: task claimable → claimed |
  | `orchestrix_attempt_duration_seconds{outcome}` | Histogram: claim → attempt closed |
  | `orchestrix_run_duration_seconds{status}` | Histogram: submission → terminal |
  | `orchestrix_queue_depth` | Gauge, sampled every `orchestrix.metrics.sample-interval` (5 s): claimable tasks |
  | `orchestrix_queue_oldest_age_seconds` | Gauge, same sampling: age of the oldest claimable task |
  | `orchestrix_retry_waiting` | Gauge, same sampling: tasks in retry backoff |
  | `orchestrix_leases_active` | Gauge, same sampling: RUNNING attempts |
  | `orchestrix_runs_active` | Gauge, same sampling: active runs |
  | `orchestrix_workers_healthy` | Gauge, same sampling: workers within the stale threshold |
  | `hikaricp_connections_*` | Connection pool (Spring Boot) |

  Tags are low-cardinality; run and task ids never appear. These endpoints are unauthenticated: keep the orchestrator port private. The console's nginx does not proxy them.

## In-process API (engine-core)

```java
HandlerRegistry registry = HandlerRegistry.of(handlerA, handlerB);
ValidatedDag dag = new DagValidator(registry.types()).validate(definition); // throws InvalidWorkflowException
try (LocalExecutor executor = new LocalExecutor(registry, 4)) {
    RunSnapshot result = executor.execute("run-1", dag, Map.of("orderId", "ORD-1"));
}
```

Handler contract: `TaskHandler.execute(TaskContext)` returns `TaskResult.success(output)`, `TaskResult.failure(message)` (permanent) or `TaskResult.retryableFailure(message)` (transient). In worker processes a thrown exception is a transient failure and a `null` result a permanent one; the local executor treats every failure as permanent. `TaskContext` carries the run input, the outputs of direct parents and `idempotencyKey()` (`runId:taskId`, stable across retries).
