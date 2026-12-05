# Benchmarks

Status: **measured on one laptop, 2026-12-05 (M6).** Every number below comes from the raw files in `benchmarks/results/`. Medians are over three trials unless a row says otherwise; ranges are min–max. Nothing here is a production capacity claim: all processes share one machine, and the primary run used a non-durable PostgreSQL configuration (see "Durable PostgreSQL" below).

| Run | Directory | Status |
|---|---|---|
| Primary (all tables below) | `benchmarks/results/20261205-124917-full/` | 53 trials, 0 failed, 0 invariant violations, 0 host-suspended |
| First attempt | `benchmarks/results/20261205-123031-full/` | 53 trials, 0 failed, 0 invariant violations. **4 scaling-noop trials invalid: the host slept** (see `ANOMALIES.md` there and "Failure reports" below). Kept, not deleted |
| Durable PostgreSQL subset | `benchmarks/results/20261205-130015-full-durable/` | 31 trials (4 scenarios), 0 failed, 0 violations, 0 host-suspended |

## How to reproduce

```bash
export JAVA_HOME=/path/to/jdk21+     # the runs below used Temurin 25.0.5.1; bytecode is --release 21
./gradlew :benchmarks:bench                                  # full suite, ~10 min
./gradlew :benchmarks:bench -Pscenarios=ramp,worker-crash    # a subset
./gradlew :benchmarks:bench -Pdurable=true                   # fsync + synchronous_commit on
./gradlew :benchmarks:benchSmoke                             # ~1 min harness check (CI job)
```

Options: `-Pseed=n` (default 20261205) and `-Pout=dir`. Each invocation writes a new `<UTC stamp>-<suite>[-durable]/` directory containing:
- `environment.json`;
- `summary.md` (generated);
- `trials/<id>.json`, plus `-runs.csv`, `-tasks.csv` and `-samples.csv`;
- per-process logs in `logs/`;
- JFR recordings in `profiles/`.

**Keep the machine awake and on power.** On macOS the harness holds `caffeinate -i` itself. It also flags any trial whose wall-clock duration exceeds its monotonic duration by more than 1 s (`hostSuspendedMs`), and flagged trials are excluded from medians.

## Method

**Processes.** For each trial the harness (`benchmarks/`, ADR-0010) creates a fresh database on one shared embedded PostgreSQL 18.7 server, then starts:
- the orchestrator boot jar (`-Xmx512m`, 15 s lease unless stated, reaper every 1 s);
- N worker JVMs (`-Xmx256m`), each with C execution slots. The configuration name `wNcC` means N workers × C slots.

Workers are the real `worker` distribution and talk to the orchestrator over HTTP on localhost.

**Workloads.** All are registered, bounded synthetic handlers. The input carries the seed and the run index, so durations are reproducible.

| Workload | DAG | Handler |
|---|---|---|
| `noop-fan8` | start → 8 parallel branches → join (10 tasks) | `bench_noop`: returns immediately |
| `sleep-fan8` | same | `bench_sleep`: sleeps uniform [mean/2, 3·mean/2]; mean 20 ms (10 ms in `ramp`) |
| `cpu-fan8` | same | `bench_cpu`: 20,000 chained SHA-256 rounds |
| `noop-fan100` | start → 100 branches → join (102 tasks) | `bench_noop` |
| `order-fulfillment` | the 7-task business demo (validate → fraud ∥ stock → reserve → payment → invoice → notify) | the demo handlers, including the two idempotent effect handlers |

**Load.**
- **Burst scenarios:** submit warmup runs (10 or 30; measured and discarded), wait for them to finish, then submit all measured runs at once from 16 client threads.
- **`ramp`:** open-loop, at 5, 10, 20 and 40 runs/s for 15 s each.

**Measurement.** Everything is computed afterwards from database timestamps, so the database clock is the single clock and there is no client skew:
- **window:** first measured `created_at` to last `finished_at`; tasks/s = tasks ÷ window;
- **scheduling delay:** a task's first `TASK_READY` event to its first `TASK_STARTED` event;
- **end-to-end:** run `created_at` → `finished_at`;
- **attempt time:** `claimed_at` → `finished_at`. This includes the worker's report round trip.

**Recorded alongside.** Every trial also records:
- queue depth, running tasks, lock waiters and active backends, every 200 ms;
- CPU seconds and peak RSS per process group, every 1 s, via `ps`;
- `pg_stat_database` deltas and `pg_stat_statements`;
- 10 SQL invariant checks after each trial (`Invariants.java`), including: no child started before its parents succeeded, one current attempt per task, monotonic fencing, and one ledger row per effect key.

**Sequential baseline.** The same 100 runs, executed in one JVM by the M1 `LocalExecutor` with one slot. No database, no HTTP.

**Burst scheduling delay is mostly queueing.** When 100–300 runs land at once, p95 and p99 measure how long the backlog takes to drain. The ramp scenario, which stays below saturation, is the one that shows the scheduler's own overhead.

## Environment (primary run)

| | |
|---|---|
| Machine | Apple M5 (Mac17,3), 10 cores, 16 GiB, on AC power |
| OS | macOS 27.2.1 (Darwin 27.2.0), arm64 |
| JVM | Temurin 25.0.5.1+2-LTS (all processes); code compiled with `--release 21` |
| PostgreSQL | 18.7 embedded (zonky). `shared_buffers` 128MB, `max_connections` 200. **`fsync` off and `synchronous_commit` off** (embedded defaults) |
| Seed | 20261205 |
| Code | uncommitted working tree (no commit exists yet; `gitCommit: unavailable` in `environment.json`) |

## Results

### Throughput scaling: no-op handlers (300 runs × 10 tasks, burst)

| Config | Slots | tasks/s | runs/s | sched delay p50 ms | p95 sched delay ms | p95 e2e ms |
|---|---|---|---|---|---|---|
| w1c4 | 4 | 882.4 (815.4–885.5) | 88.2 | 8.9 | 1948.5 | 3072.5 |
| w2c4 | 8 | 928.2 (884.4–958.2) | 92.8 | 13.1 | 1927.3 | 2878.7 |
| w4c4 | 16 | 925.4 (828.7–1001.0) | 92.5 | 18.8 | 2004.6 | 2928.6 |

**Finding: no-op throughput is flat at about 900 tasks/s from 1 to 4 workers.** The bottleneck is the control plane and the database, not the workers.
- Each task costs two HTTP calls (claim, report) and about 3.4 committed transactions: about 10,300 commits per 3,000 tasks in `pg_stat_database`.
- During the w4c4 trials, the orchestrator used about 9.3 CPU-s, the workers about 7.7 and PostgreSQL about 5.6, over a window of about 3.2 s. That is roughly 7 of the 10 cores, with the harness also running.
- On one machine, adding workers only takes cores away from the orchestrator and the database. Whether the control plane scales further on separate hardware **was not measured**.

### Throughput scaling: delayed handlers (100 runs × 10 tasks, sleep mean 20 ms, burst)

| Config | Slots | tasks/s | Speed-up vs w1c1 | p95 sched delay ms | p95 e2e ms |
|---|---|---|---|---|---|
| sequential in-process (`LocalExecutor`, 1 slot) | 1 | 41.9 | 1.20× | – | – |
| w1c1 | 1 | 34.8 (34.7–34.8) | 1.00× | 14294.6 | 27247.3 |
| w1c4 | 4 | 147.0 (146.9–148.5) | 4.22× | 3306.1 | 6395.8 |
| w2c4 | 8 | 282.4 (275.5–282.7) | 8.11× | 1787.1 | 3311.0 |
| w4c4 | 16 | 476.9 (466.2–502.5) | 13.7× | 963.2 | 1901.5 |

**When handler time dominates, throughput scales with slots: 16 slots reach 86% of 16 × w1c1.**
- **Per-task overhead.** The planned sleep totals 20,411 ms over 1,000 tasks (20.4 ms per task). The sequential in-process run takes 23.9 ms per task. The distributed w1c1 run takes 28.7 ms per task: a mean attempt of 26.2 ms, which includes the report round trip, plus about 2.5 ms between attempts for the claim.
- So the distributed path adds roughly 5 ms per task over in-process execution, and **one remote slot is about 17% slower than the sequential in-process baseline**.

### Throughput scaling: CPU handlers (100 runs × 10 tasks, 20,000 SHA-256 rounds, burst)

| Config | tasks/s | p95 sched delay ms | p95 e2e ms |
|---|---|---|---|
| sequential in-process | 1546.4 | – | – |
| w1c4 | 629.3 (593.5–705.2) | 974.8 | 1454.7 |
| w2c4 | 823.0 (778.8–932.0) | 654.8 | 1101.0 |
| w4c4 | 896.1 (860.6–920.8) | 560.8 | 967.5 |

**For about 0.65 ms of CPU work per task, the sequential in-process executor beats every distributed configuration**: 1546 vs at most 896 tasks/s. At this task size, the coordination cost of two HTTP calls plus durable transitions exceeds the work itself, and the result converges to the same roughly 900 tasks/s control-plane ceiling as no-op. Distribution pays off only when tasks are long enough, or need isolation or recovery.

### Business workflow (order-fulfillment, w4c4, 100 runs, burst)

| tasks/s | runs/s | sched delay p50 / p95 ms | e2e p50 / p95 ms | mean attempt ms |
|---|---|---|---|---|
| 159.5 (156.7–159.8) | 22.8 | 5.2 / 2660.8 | 2415 / 4188 | 89.1 |

- The demo handlers simulate work (attempt mean 89 ms, p95 157 ms), so 16 slots bound the workload at about 16 ÷ 0.089 s ≈ 180 tasks/s. The measured 159.5 is about 89% of that bound.
- **This is the number to quote for "business" throughput, and it is not comparable with the no-op figure.**
- Effects: each trial wrote 200 ledger rows for 200 effect requests, with 0 replays and 0 outputs mismatching their ledger row.

### Fan-out shape and per-run lock contention (w4c8, 1,000–1,020 tasks)

| Workload | runs | tasks/s | sched delay p50 ms (range) | p95 sched delay ms | max queue depth |
|---|---|---|---|---|---|
| narrow `noop-fan8` | 100 | 994.0 (983.3–1003.0) | 26.6 (24.9–26.6) | 557.5 | 103–110 |
| wide `noop-fan100` | 10 | 942.7 (928.1–1033.4) | 363.5 (341.3–440.3) | 655.0 | 494–741 |

The two shapes reach the same throughput, but **median scheduling delay is about 14 times higher for the wide DAG**. `claimNext` locks one run row per claim (`FOR UPDATE … SKIP LOCKED`), so with only 10 runs the 32 slots can claim from at most 10 runs at a time, and a run's 100 ready branches are claimed one after another.

This shows up as scheduling delay, not as lock waits: SKIP LOCKED never waits, and lock waiters were seen in at most 3 of about 7 samples per trial. This is the cost of the per-run serialization chosen in ADR-0006. Batched claims, or a claim path that does not take the run lock, would be the remedy. Neither is implemented.

### Open-loop ramp (w4c4, sleep mean 10 ms, 2 trials)

| Offered runs/s | Offered tasks/s | runs | sched delay p50 / p95 / p99 ms (t1; t2) | e2e p50 / p95 ms (t1; t2) |
|---|---|---|---|---|
| 5 | 50 | 75 | 11.1 / 40.5 / 189.7; 13.8 / 53.5 / 196.6 | 106 / 267; 109 / 280 |
| 10 | 100 | 150 | 11.5 / 48.4 / 95.7; 12.4 / 51.7 / 98.9 | 105 / 173; 103 / 177 |
| 20 | 200 | 300 | 5.4 / 24.4 / 58.4; 6.1 / 25.5 / 50.8 | 70 / 104; 71 / 126 |
| 40 | 400 | 600 | 12.9 / 55.7 / 80.5; 11.5 / 46.7 / 72.1 | 91 / 165; 83 / 147 |

- **Below saturation, the scheduler adds about 5–14 ms median and under 60 ms p95 between a task becoming READY and starting.** All 1,125 runs completed in each trial, and the queue never exceeded 37.
- The p99 is worst at the lowest rate (190–197 ms). This fits idle workers backing off their claim polling (50 ms doubling to 1 s), but it was not separately measured.
- **The ramp did not reach saturation.** At 400 offered tasks/s, latency had not risen, so the knee of the curve is **not measured**. A higher ramp is a next step.

### Worker crash (order-fulfillment, w4c4, 200 runs; SIGKILL to worker w1 1.5 s into the window)

| Lease | tasks/s | lost attempts | fault → reap ms | fault → re-claim ms | fault → task success ms | rejected reports | duplicate effects |
|---|---|---|---|---|---|---|---|
| 15 s | 78.2 (77.6–78.3) | 4, 4, 4 | 15254–15296 | 15983–16254 | 16105–16411 | 0 | 0 |
| 5 s | 131.0 (127.4–132.7) | 3, 4, 3 | 5200–5932 | 5527–6358 | 5682–6483 | 0 | 0 |

(Ranges cover all lost attempts in all three trials. Throughput is lower than in the business row because the window includes the wait for the lease.)

- **Design expectation vs measurement.** The design expects recovery within lease + reaper interval (1 s) + retry backoff + one claim. Measured: reaping happened 0.20–0.93 s after the lease length, and the retried attempt succeeded 0.4–1.2 s after reaping.
- **The lease length is the recovery delay.** Shortening it from 15 s to 5 s raised the crash trial's throughput by 68%. The cost is a renewal every lease/3: more renewal traffic, and more risk of reaping a slow but live worker.
- All 200 runs succeeded in every trial. Every invariant held, and the re-attempt rate was 0.2–0.3% (only the lost attempts).
- Ledger rows equalled effect requests (400 = 400) and no output mismatched its row.
- The killed attempts were not effect replays (`replays = 0`). **Effect deduplication after a crash is therefore exercised by `WorkerFailureIT`, not by this benchmark.**

### Orchestrator crash (order-fulfillment, w4c4, 200 runs; SIGKILL the orchestrator 1.5 s in, restart immediately)

| tasks/s | restart → healthy ms | lost attempts | re-attempts | rejected reports | duplicate effects |
|---|---|---|---|---|---|
| 138.3 (137.0–138.9) | 1192, 1190, 1226 | 0 | 0 | 0 | 0 |

Workers keep their attempts and retry reports and renewals until the orchestrator is back. Nothing was lost or re-executed, and the 15 s lease never lapsed.

### Profile (noop w4c4, 300 runs, JFR on the orchestrator, measured window only)

**JFR.**
- The sample is small: 60 execution samples over a 2.9 s window, so it is indicative only.
- No Orchestrix method dominates as a leaf. Leaf time is spread across the JDK (23%), Spring (23%), Tomcat/Catalina/Coyote (18%), Micrometer (8%), Jackson (8%), Orchestrix (8%) and the PostgreSQL driver (3%).
- Inclusive, 55% of samples are under `WorkerAuthFilter.doFilterInternal`. That filter wraps the whole worker request, so the figure measures worker-protocol request handling as a whole, not the filter's own cost. `RunStore.complete` accounts for 15%.
- GC: 28 collections, 32 ms total pause. Contended monitor enters: 0.

**Database** (`pg_stat_statements`, measured window): the claim's candidate-run query, `SELECT … FROM workflow_runs r WHERE r.status = 'RUNNING' AND EXISTS (…ready task…)`, is the largest cost:

| Statement | Total ms | Calls | Mean ms |
|---|---|---|---|
| Claim candidate-run selection | 1849 | 3147 | 0.6 |
| Harness measurement query (not Orchestrix) | 576 | 1 | 576 |
| `UPDATE task_runs …` (transition) | 368 | 5700 | 0.1 |
| `SELECT … FROM workflow_runs … FOR UPDATE` (run lock) | 353 | 3000 | 0.1 |

The candidate-run query costs about 5× the next engine statement. It is the first thing to optimize, for example with a partial index on READY tasks or a ready-queue table. Neither is implemented.

### Resource use (peak RSS, primary run)

| | Orchestrator | Workers (sum) | PostgreSQL (postmaster + backends) |
|---|---|---|---|
| noop w4c4 | 277–313 MiB | 565–620 MiB (4 JVMs) | 327–353 MiB |
| ramp w4c4 (60 s) | 274–277 MiB | 920–925 MiB | 728–768 MiB |

Across all 53 trials there were 0 deadlocks and 1 rolled-back transaction, in `orchestrator-crash-lease15s-t3`. That is probably the transaction the SIGKILL cut, but this was not confirmed.

## Durable PostgreSQL

The embedded server's defaults are `fsync=off` and `synchronous_commit=off`, so commits in the primary run never wait for the disk. To measure what that hides, `-Pdurable=true` was run for four scenarios: `benchmarks/results/20261205-130015-full-durable/`. It used `fsync`, `synchronous_commit` and `full_page_writes` on, and `wal_sync_method` = `open_datasync`. Result: 31 trials, 0 failed, 0 violations, 0 host-suspended.

| Scenario (median, min–max) | Non-durable (primary) | Durable |
|---|---|---|
| noop w1c4 tasks/s | 882.4 (815.4–885.5) | 786.4 (763.9–787.6) |
| noop w2c4 tasks/s | 928.2 (884.4–958.2) | 893.1 (666.1–903.9) |
| noop w4c4 tasks/s | 925.4 (828.7–1001.0) | 938.4 (899.8–975.9) |
| sleep w1c1 / w4c4 tasks/s | 34.8 / 476.9 | 35.0 / 482.9 |
| business w4c4 tasks/s | 159.5 (156.7–159.8) | 156.5 (137.6–161.8) |
| worker crash, lease 15 s: tasks/s; fault → reap ms | 78.2; 15254–15296 | 79.6; 15195–15227 |
| worker crash, lease 5 s: tasks/s; fault → reap ms | 131.0; 5200–5932 | 130.9; 5181–5240 |

- **Durable commits cost about 11% at no-op w1c4.** Elsewhere the difference is inside the trial-to-trial range.
- Recovery timing and correctness are unchanged: 0 violations, and ledger rows equal effect requests.
- The small difference is probably because the laptop's NVMe makes each flush cheap and concurrent commits share flushes. That explanation was not measured.
- **Caveat: this is still not power-loss durable.** On macOS, PostgreSQL's `open_datasync` and `fsync` do not issue `F_FULLFSYNC`, so the drive's write cache may hold acknowledged commits.
- A Linux server with a real flush, or a networked database, would show higher commit latency. That was not measured.


## Targets vs measurements

The specification (§10) sets **no numeric targets**. The only expectations stated in advance were qualitative design properties:

| Expectation (source) | Measured | Verdict |
|---|---|---|
| No invariant violation under load or faults (§5) | 0 violations in 106 benchmark trials across both full runs, including 18 crash trials | met in tested runs |
| No duplicate demo effect (§5, ADR-0008) | 0 duplicate effects; ledger rows = effect requests in every trial | met in tested runs |
| Worker-crash recovery ≈ lease + reaper interval (ADR-0008) | reap at lease + 0.20–0.93 s; task success at lease + 0.7–1.5 s | met |
| Orchestrator crash loses no work with workers alive (ADR-0007) | 0 lost, 0 re-attempts, restart 1.2 s | met |
| Parallel speed-up with more slots for non-trivial tasks | 13.7× at 16 slots (sleep) | met for sleep; **not** for no-op or CPU tasks (control-plane ceiling of about 900 tasks/s) |

## Failure reports and anomalies

1. **Host sleep in the first full run.** In `20261205-123031-full`:
   - scaling-noop w1c4 t1–t3 and w2c4 t1 ran while macOS idle-slept. The longest sleep was 238 s, during which t3 fell to 12.5 tasks/s with a p99 scheduling delay of 240 s.
   - `pmset -g log` shows the sleep and wake times.
   - The sampler's monotonic clock saw only 4.2 s of a 240.8 s window.
   - One `join` attempt passed its 60 s deadline in wall-clock time while frozen. On wake it was reaped as TIMED_OUT and re-run, and the worker's late report got 409. All runs still succeeded with no invariant violations.
   - **The cause was the environment, not the engine.** The fix is in the harness: `caffeinate -i` plus the `hostSuspendedMs` flag. Everything was re-run in `20261205-124917-full`. The old directory is kept with an `ANOMALIES.md`.
2. **Trial-to-trial variance.** On a busy single machine, no-op and CPU trials vary by up to about 20% (for example noop w4c4 828.7–1001.0, cpu w1c4 593.5–705.2). Sleep-bound and business trials vary by about 1–7%. Quote medians with ranges.

## Caveats

- **One machine.** PostgreSQL, the orchestrator, 1–4 worker JVMs and the harness share 10 cores, so "more workers" also means less CPU for the control plane.
- **Non-durable commits in the primary run** (see the section above).
- **Localhost networking.** No real network latency or loss.
- **Short windows.** No-op bursts finish in about 3 s, so JIT state and GC timing matter. Warmup runs help but do not remove this. CPU and RSS come from `ps` at 1 s resolution, which is coarse for 1–3 s windows.
- **Synthetic handlers only.** The business workflow's durations are the demo handlers' own simulated delays.
- **Not measured:** multiple orchestrator instances (not supported), SSE polling load, the Compose/Docker deployment, and very large DAGs (above 102 tasks per run).
