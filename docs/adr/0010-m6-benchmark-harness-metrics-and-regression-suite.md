# ADR-0010: M6 benchmark harness, scheduler metrics and correctness regression suite

- Status: Accepted
- Date: 2026-12-05
- Milestone: M6

## Context

M6 requires reproducible measurements, failure reports, profiling and a correctness regression suite (specification §10, §11). The spec asks for:
- throughput and latency percentiles, queue depth, re-attempt and duplicate rates, recovery delay, CPU/RAM and database contention;
- comparisons against sequential execution and one worker;
- separating no-op from business handlers;
- recorded raw results, with no discarded failed trials.

§10 also requires the orchestrator to expose scheduler metrics, which did not exist before M6.

## Decision

1. **A custom harness (`benchmarks/` Gradle module), not k6 or JMH.**
   - Each trial starts real processes: a fresh database on an embedded PostgreSQL 18 server, the orchestrator boot jar and N worker JVMs. This is the same process model as `integration-tests`.
   - Workloads are submitted through the public API, and everything is measured from the database afterwards:
     - **throughput window:** first `created_at` to last `finished_at`;
     - **scheduling delay:** first `TASK_READY` event to first `TASK_STARTED` event;
     - **attempt time:** `claimed_at` to `finished_at`;
     - **end-to-end latency:** `created_at` to `finished_at`.
   - All of these use the database clock, which avoids clock-skew errors between processes.
   - k6 only measures the HTTP edge, and the interesting behaviour here is task-level. JMH is for isolated in-process hot spots, and no such hot spot has been identified (the JFR profile in the results shows request handling spread across frameworks).
2. **Benchmark handlers are registered, bounded and synthetic** (`BenchmarkHandlers`):
   - `bench_noop`;
   - `bench_sleep`, with uniform [mean/2, 3·mean/2] durations, deterministic in (seed, run index, task id);
   - `bench_cpu`, with at most 200,000 SHA-256 rounds.
   They are added to the default task-type catalogue like every other demo type.
3. **What every trial records:**
   - Process groups:
     - CPU seconds and peak RSS (`ps`, sampled every second);
     - the PostgreSQL postmaster plus its backends.
   - Queue and lock state, every 200 ms:
     - claimable queue depth;
     - backends waiting on locks (`pg_stat_activity`).
   - Database totals:
     - `pg_stat_database` deltas;
     - the top statements by total time (`pg_stat_statements`, preloaded on the benchmark server only).
   - The SQL invariant checks shared with `RandomizedScheduleIT`.
   - Optionally, a JFR recording of the orchestrator, summarized only over the measured window.
   - Every trial writes JSON and CSV. A failed, timed-out or invariant-violating trial is kept and flagged in `summary.md`.
4. **Scheduler metrics via Micrometer, recorded after commit:**
   - `orchestrix.events{type}`;
   - `orchestrix.scheduling.delay`;
   - `orchestrix.attempt.duration{outcome}`;
   - `orchestrix.run.duration{status}`.
   These are registered as `afterCommit` transaction synchronizations, so rolled-back transitions are never counted. A scheduled sampler (default every 5 s) provides gauges for queue depth, oldest claimable age, retry backoff, active leases, active runs and healthy workers.
   Tags stay low-cardinality; run and task ids never become tags. Prometheus export is at `/actuator/prometheus`. Hikari pool metrics come from Spring Boot. Neither endpoint is proxied by the console's nginx.
5. **Regression suite:**
   - `RandomizedScheduleIT`:
     - 60 seeded random DAG schedules, with an oracle that predicts every report outcome;
     - a concurrent variant;
     - both check the SQL invariants.
   - `DatabaseOutageIT`: PostgreSQL stopped and restarted under load.
   - `MetricsIT`: rollback exclusion, gauges and the Prometheus output.

## Alternatives considered

- **Benchmark against the Compose stack.** It is closer to deployment, but it adds Docker Desktop's VM, the CPU limits from `docker-compose.yml` and image builds to every run. It also cannot be reproduced without Docker. The embedded-server harness runs anywhere the tests run. A Compose benchmark can be added later, recorded separately.
- **Timestamps taken by the harness.** These would include HTTP and client scheduling noise and mix clocks. Event and attempt rows already carry transaction timestamps.
- **Incrementing metrics directly in transaction code.** Simpler, but it counts work that is later rolled back.
- **Sampling queue depth at scrape time.** This would put a query on every Prometheus scrape; a fixed-interval sampler bounds the load.

## Consequences

- All processes share one machine, including the harness, so CPU contention between the database, orchestrator and workers is part of every number. Results describe that machine only.
- `pg_stat_statements` and JFR add a small overhead. JFR is enabled only in the `profile` scenario.
- **Scheduling delay in burst trials is mostly queueing,** because all runs are submitted at once. The open-loop `ramp` scenario is the one that shows scheduling overhead below saturation.
- **The concurrent property test has no oracle.** It checks invariants only; a mutation that broke fencing was caught by the sequential oracle test, not by the concurrent one (section 8).

## Addendum (2026-12-05, after the first full run)

- **Host suspension.** In the first full run, macOS idle-slept during 4 trials and froze every process while wall-clock and database time ran on. The harness now:
  - holds `caffeinate -i` on macOS;
  - records `hostSuspendedMs`, the wall-clock window minus the monotonic window, for each trial;
  - flags any trial above 1 s and excludes it from medians.
  The affected run is kept unchanged with an `ANOMALIES.md`. Detection uses the monotonic/wall-clock gap because `System.nanoTime()` stops during sleep on macOS. That behaviour was observed in this run (4.2 s of samples in a 240.8 s window).
- **Durability setting.** The embedded server defaults to `fsync=off` and `synchronous_commit=off`, which understates commit cost. `-Pdurable=true` turns both on, plus `full_page_writes`. The output directory gains a `-durable` suffix and `environment.json` records the setting. The primary results keep the defaults so that runs stay comparable, and the measured difference is reported in `docs/BENCHMARKS.md`.
