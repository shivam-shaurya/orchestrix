package dev.orchestrix.bench;

import dev.orchestrix.bench.TrialSpec.Fault;
import dev.orchestrix.bench.TrialSpec.RampStep;
import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.demo.BenchmarkHandlers;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import tools.jackson.databind.json.JsonMapper;

/**
 * Executes one {@link TrialSpec} against real processes and measures it from the database.
 *
 * <p>Definitions used in the results:
 * <ul>
 *   <li><b>throughput window</b>: first measured run's {@code created_at} to last measured run's
 *       {@code finished_at} (database clock);</li>
 *   <li><b>scheduling delay</b> of a task: its first {@code TASK_READY} event to its first
 *       {@code TASK_STARTED} event. Includes queueing behind other ready tasks, worker polling and the
 *       claim transaction; excludes execution;</li>
 *   <li><b>attempt time</b>: attempt {@code claimed_at} to {@code finished_at}: handler execution plus
 *       the report round trip;</li>
 *   <li><b>end-to-end latency</b> of a run: {@code created_at} to {@code finished_at}.</li>
 * </ul>
 */
final class TrialRunner {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final int MAX_WAIT_MINUTES = 15;

    private final Path out;
    private final long seed;

    TrialRunner(Path out, long seed) {
        this.out = out;
        this.seed = seed;
    }

    Map<String, Object> run(TrialSpec spec) throws Exception {
        log("trial " + spec.id() + " (" + spec.workers() + " workers x " + spec.concurrency() + ", " + spec.workload()
                + (spec.ramp().isEmpty() ? ", " + spec.runs() + " runs" : ", ramp " + spec.ramp()) + ", fault " + spec.fault() + ")");
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", spec.id());
        result.put("spec", spec);
        Path jfr = out.resolve("profiles").resolve(spec.id() + ".jfr");
        try (BenchCluster cluster = new BenchCluster(spec.id(), out); Connection db = cluster.connect()) {
            List<String> jvmArgs = new ArrayList<>();
            if (spec.profile()) {
                Files.createDirectories(jfr.getParent());
                jvmArgs.add("-XX:StartFlightRecording=filename=" + jfr + ",settings=profile,dumponexit=true");
            }
            cluster.startOrchestrator(jvmArgs, List.of("--orchestrix.lease.duration=" + spec.lease()));
            for (int i = 1; i <= spec.workers(); i++) {
                cluster.startWorker("w" + i, spec.concurrency());
            }
            awaitWorkers(db, spec.workers());
            String workflow = register(cluster, spec.workload());

            if (spec.warmupRuns() > 0) {
                List<UUID> warm = submitBurst(cluster, workflow, spec, spec.warmupRuns(), 1_000_000, "warm");
                awaitTerminal(db, warm);
            }

            Map<String, Long> dbBefore = databaseCounters(db);
            try (Statement s = db.createStatement()) {
                s.execute("SELECT pg_stat_statements_reset()");
            }
            Map<String, Long> fault = new LinkedHashMap<>();
            List<UUID> measured;
            Map<UUID, Integer> stepOfRun = new ConcurrentHashMap<>();
            long windowStart = System.nanoTime();
            Instant windowFrom = Instant.now();
            Instant windowTo;
            Sampler sampler;
            try (Connection sampleDb = cluster.connect()) {
                sampler = new Sampler(sampleDb, () -> processGroups(cluster), BenchCluster.postmasterPid());
                Thread faultThread = startFault(cluster, spec, windowStart, fault);
                long submitStart = System.nanoTime();
                measured = spec.ramp().isEmpty()
                        ? submitBurst(cluster, workflow, spec, spec.runs(), 0, "m")
                        : submitRamp(cluster, workflow, spec, stepOfRun);
                result.put("submissionMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - submitStart));
                boolean finished = awaitTerminal(db, measured);
                result.put("timedOut", !finished);
                if (faultThread != null) {
                    faultThread.join(TimeUnit.MINUTES.toMillis(2));
                }
                sampler.stop();
                windowTo = Instant.now();
            }
            // On macOS System.nanoTime() stops while the host sleeps but the wall clock (and the
            // database clock every measurement uses) keeps going; the difference is suspended time.
            long monotonicMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - windowStart);
            long wallMs = Duration.between(windowFrom, windowTo).toMillis();
            result.put("hostSuspendedMs", Math.max(0, wallMs - monotonicMs));
            result.put("fault", fault);
            result.putAll(measure(db, spec, measured, stepOfRun, fault));
            result.put("database", databaseDelta(dbBefore, databaseCounters(db)));
            result.put("topStatements", topStatements(db));
            result.put("invariantViolations", Invariants.check(db));
            if (spec.workload().equals("order-fulfillment")) {
                result.put("effects", effects(db, measured));
            }
            result.put("processes", sampler.usage());
            result.put("contention", contention(sampler.samples()));
            writeSamples(spec, sampler.samples());
            if (spec.profile()) {
                cluster.stopOrchestrator();
                result.put("profile", JfrSummary.summarize(jfr, windowFrom, windowTo));
            }
        } catch (Exception e) {
            // A failed trial is recorded, never dropped.
            result.put("error", e.toString());
            log("  trial FAILED: " + e);
        }
        Files.createDirectories(out.resolve("trials"));
        JSON.writerWithDefaultPrettyPrinter().writeValue(out.resolve("trials").resolve(spec.id() + ".json").toFile(), result);
        log("  " + headline(result));
        return result;
    }

    // ------------------------------------------------------------------ setup

    private static void awaitWorkers(Connection db, int expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            try (Statement s = db.createStatement();
                    ResultSet rs = s.executeQuery("SELECT count(*) FROM workers WHERE heartbeat_at > now() - interval '10 seconds'")) {
                rs.next();
                if (rs.getInt(1) >= expected) {
                    return;
                }
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("workers did not register");
    }

    private static String register(BenchCluster cluster, String workload) throws Exception {
        WorkflowDefinition definition = switch (workload) {
            case "noop-fan8" -> BenchmarkHandlers.fanOut("bench-noop-fan8", BenchmarkHandlers.NOOP, 8);
            case "sleep-fan8" -> BenchmarkHandlers.fanOut("bench-sleep-fan8", BenchmarkHandlers.SLEEP, 8);
            case "cpu-fan8" -> BenchmarkHandlers.fanOut("bench-cpu-fan8", BenchmarkHandlers.CPU, 8);
            case "noop-fan100" -> BenchmarkHandlers.fanOut("bench-noop-fan100", BenchmarkHandlers.NOOP, 100);
            case "order-fulfillment" -> null; // predefined at orchestrator startup
            default -> throw new IllegalArgumentException(workload);
        };
        if (definition == null) {
            return workload;
        }
        List<Map<String, Object>> tasks = new ArrayList<>();
        for (TaskDefinition t : definition.tasks()) {
            tasks.add(Map.of("id", t.id(), "type", t.type(), "dependsOn", t.dependsOn()));
        }
        HttpResponse<String> r = cluster.post("/api/v1/workflows",
                JSON.writeValueAsString(Map.of("name", definition.name(), "version", 1, "tasks", tasks)), null);
        if (r.statusCode() != 201 && r.statusCode() != 200) {
            throw new IllegalStateException("register " + definition.name() + ": " + r.statusCode() + " " + r.body());
        }
        return definition.name();
    }

    private Map<String, Object> input(TrialSpec spec, int index) {
        Map<String, Object> input = new LinkedHashMap<>(spec.input());
        if (spec.workload().equals("order-fulfillment")) {
            input.put("orderId", "ORD-BENCH-" + index + "-SYNTHETIC");
        } else {
            input.put("seed", seed);
            input.put("index", index);
        }
        input.put("synthetic", true);
        return input;
    }

    private UUID submit(BenchCluster cluster, String workflow, TrialSpec spec, int index, String keyPrefix) throws Exception {
        String body = JSON.writeValueAsString(Map.of("workflow", workflow, "input", input(spec, index)));
        HttpResponse<String> r = cluster.post("/api/v1/runs", body, spec.id() + "-" + keyPrefix + "-" + index);
        if (r.statusCode() != 201) {
            throw new IllegalStateException("submit: " + r.statusCode() + " " + r.body());
        }
        return UUID.fromString(JSON.readTree(r.body()).get("runId").asString());
    }

    /** Submits {@code count} runs as fast as 16 concurrent clients can. */
    private List<UUID> submitBurst(BenchCluster cluster, String workflow, TrialSpec spec, int count, int indexBase, String prefix)
            throws Exception {
        List<UUID> ids = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger next = new AtomicInteger();
        try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 16; t++) {
                futures.add(pool.submit(() -> {
                    int i;
                    while ((i = next.getAndIncrement()) < count) {
                        ids.add(submit(cluster, workflow, spec, indexBase + i, prefix));
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        }
        return ids;
    }

    /** Open loop: submits at each step's rate regardless of completions. */
    private List<UUID> submitRamp(BenchCluster cluster, String workflow, TrialSpec spec, Map<UUID, Integer> stepOfRun)
            throws Exception {
        List<UUID> ids = Collections.synchronizedList(new ArrayList<>());
        List<Future<?>> futures = new ArrayList<>();
        int index = 0;
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            long t0 = System.nanoTime();
            long offsetNs = 0;
            for (int step = 0; step < spec.ramp().size(); step++) {
                RampStep s = spec.ramp().get(step);
                long count = Math.round(s.runsPerSecond() * s.seconds());
                long intervalNs = (long) (1e9 / s.runsPerSecond());
                for (long k = 0; k < count; k++) {
                    long due = t0 + offsetNs + k * intervalNs;
                    long wait = due - System.nanoTime();
                    if (wait > 0) {
                        TimeUnit.NANOSECONDS.sleep(wait);
                    }
                    int i = index++;
                    int stepNo = step;
                    futures.add(pool.submit(() -> {
                        UUID id = submit(cluster, workflow, spec, i, "m");
                        ids.add(id);
                        stepOfRun.put(id, stepNo);
                        return null;
                    }));
                }
                offsetNs += TimeUnit.SECONDS.toNanos(s.seconds());
            }
            for (Future<?> f : futures) {
                f.get();
            }
        }
        return ids;
    }

    private static Thread startFault(BenchCluster cluster, TrialSpec spec, long windowStart, Map<String, Long> fault) {
        if (spec.fault() == Fault.NONE) {
            return null;
        }
        return Thread.ofPlatform().name("bench-fault").start(() -> {
            try {
                long wait = spec.faultAfterMs() - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - windowStart);
                if (wait > 0) {
                    Thread.sleep(wait);
                }
                fault.put("atEpochMs", System.currentTimeMillis());
                if (spec.fault() == Fault.KILL_WORKER) {
                    Process victim = cluster.workers().get("w1");
                    fault.put("pid", victim.pid());
                    victim.destroyForcibly(); // SIGKILL
                    victim.waitFor(10, TimeUnit.SECONDS);
                    log("  SIGKILL worker w1 (pid " + victim.pid() + ")");
                } else {
                    cluster.killOrchestrator();
                    log("  SIGKILL orchestrator; restarting");
                    fault.put("restartToHealthyMs", cluster.restartOrchestrator());
                }
            } catch (Exception e) {
                fault.put("failed", 1L);
                log("  fault injection failed: " + e);
            }
        });
    }

    private static boolean awaitTerminal(Connection db, List<UUID> runIds) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(MAX_WAIT_MINUTES);
        while (System.nanoTime() < deadline) {
            try (PreparedStatement q = db.prepareStatement(
                    "SELECT count(*) FROM workflow_runs WHERE id = ANY (?) AND status NOT IN ('SUCCEEDED', 'FAILED')")) {
                q.setArray(1, uuids(db, runIds));
                try (ResultSet rs = q.executeQuery()) {
                    rs.next();
                    if (rs.getLong(1) == 0) {
                        return true;
                    }
                }
            } catch (SQLException e) {
                // tolerate a transient error and poll again
            }
            Thread.sleep(250);
        }
        return false;
    }

    private static Map<String, Set<Long>> processGroups(BenchCluster cluster) {
        Map<String, Set<Long>> groups = new LinkedHashMap<>();
        Process o = cluster.orchestratorProcess();
        groups.put("orchestrator", o == null ? Set.of() : Set.of(o.pid()));
        groups.put("workers", cluster.workers().values().stream().map(Process::pid).collect(Collectors.toSet()));
        return groups;
    }

    // ------------------------------------------------------------------ measurement

    private Map<String, Object> measure(Connection db, TrialSpec spec, List<UUID> runIds, Map<UUID, Integer> stepOfRun,
            Map<String, Long> fault) throws Exception {
        Map<String, Object> m = new LinkedHashMap<>();
        Array ids = uuids(db, runIds);

        Map<UUID, double[]> runTimes = new HashMap<>(); // created epoch ms, e2e ms
        Map<String, Long> statuses = new LinkedHashMap<>();
        Instant first = null;
        Instant last = null;
        try (PreparedStatement q = db.prepareStatement("""
                SELECT id, status, created_at, finished_at, EXTRACT(EPOCH FROM finished_at - created_at) * 1000
                FROM workflow_runs WHERE id = ANY (?) ORDER BY created_at""")) {
            q.setArray(1, ids);
            try (ResultSet rs = q.executeQuery(); PrintWriter csv = csv(spec, "runs", "run_id,status,created_at,finished_at,e2e_ms,step")) {
                while (rs.next()) {
                    UUID id = rs.getObject(1, UUID.class);
                    statuses.merge(rs.getString(2), 1L, Long::sum);
                    Instant created = rs.getTimestamp(3).toInstant();
                    Timestamp finished = rs.getTimestamp(4);
                    first = first == null || created.isBefore(first) ? created : first;
                    if (finished != null) {
                        last = last == null || finished.toInstant().isAfter(last) ? finished.toInstant() : last;
                    }
                    double e2e = rs.getDouble(5);
                    runTimes.put(id, new double[] {created.toEpochMilli(), e2e});
                    csv.printf("%s,%s,%s,%s,%.3f,%s%n", id, rs.getString(2), created, finished == null ? "" : finished.toInstant(), e2e,
                            stepOfRun.getOrDefault(id, -1));
                }
            }
        }
        double windowMs = first == null || last == null ? Double.NaN : last.toEpochMilli() - first.toEpochMilli();
        long tasks = (long) runIds.size() * spec.tasksPerRun();
        m.put("runs", runIds.size());
        m.put("tasks", tasks);
        m.put("runStatuses", statuses);
        m.put("windowMs", Stats.round(windowMs));
        m.put("tasksPerSecond", Stats.round(tasks / (windowMs / 1000.0)));
        m.put("runsPerSecond", Stats.round(runIds.size() / (windowMs / 1000.0)));
        m.put("endToEndMs", Stats.of(runTimes.values().stream().map(v -> v[1]).toList()).toMap());

        Map<String, List<Double>> delayByRun = new HashMap<>();
        List<Double> delays = new ArrayList<>();
        try (PreparedStatement q = db.prepareStatement("""
                WITH ev AS (SELECT run_id, task_key, type, min(created_at) AS at FROM workflow_events
                            WHERE run_id = ANY (?) AND type IN ('TASK_READY', 'TASK_STARTED') GROUP BY run_id, task_key, type)
                SELECT r.run_id, r.task_key, EXTRACT(EPOCH FROM s.at - r.at) * 1000
                FROM ev r JOIN ev s ON s.run_id = r.run_id AND s.task_key = r.task_key AND s.type = 'TASK_STARTED'
                WHERE r.type = 'TASK_READY'""")) {
            q.setArray(1, ids);
            try (ResultSet rs = q.executeQuery(); PrintWriter csv = csv(spec, "tasks", "run_id,task_key,scheduling_delay_ms")) {
                while (rs.next()) {
                    double d = rs.getDouble(3);
                    delays.add(d);
                    delayByRun.computeIfAbsent(rs.getString(1), k -> new ArrayList<>()).add(d);
                    csv.printf("%s,%s,%.3f%n", rs.getString(1), rs.getString(2), d);
                }
            }
        }
        m.put("schedulingDelayMs", Stats.of(delays).toMap());

        List<Double> attemptMs = new ArrayList<>();
        Map<String, Long> outcomes = new LinkedHashMap<>();
        Map<String, Long> byWorker = new LinkedHashMap<>();
        List<double[]> lost = new ArrayList<>(); // finished_at epoch ms of LOST attempts, next claim epoch ms, success epoch ms
        try (PreparedStatement q = db.prepareStatement("""
                SELECT a.outcome, w.name, EXTRACT(EPOCH FROM a.finished_at - a.claimed_at) * 1000, a.attempt_no,
                       EXTRACT(EPOCH FROM a.finished_at) * 1000,
                       (SELECT EXTRACT(EPOCH FROM n.claimed_at) * 1000 FROM task_attempts n
                        WHERE n.task_run_id = a.task_run_id AND n.attempt_no = a.attempt_no + 1),
                       (SELECT EXTRACT(EPOCH FROM s.finished_at) * 1000 FROM task_attempts s
                        WHERE s.task_run_id = a.task_run_id AND s.outcome = 'SUCCEEDED')
                FROM task_attempts a JOIN task_runs t ON t.id = a.task_run_id JOIN workers w ON w.id = a.worker_id
                WHERE t.run_id = ANY (?)""")) {
            q.setArray(1, ids);
            try (ResultSet rs = q.executeQuery()) {
                while (rs.next()) {
                    String outcome = rs.getString(1);
                    outcomes.merge(outcome, 1L, Long::sum);
                    byWorker.merge(rs.getString(2), 1L, Long::sum);
                    if (outcome.equals("SUCCEEDED")) {
                        attemptMs.add(rs.getDouble(3));
                    }
                    if (outcome.equals("LOST") || outcome.equals("TIMED_OUT")) {
                        lost.add(new double[] {rs.getDouble(5), rs.getObject(6) == null ? Double.NaN : rs.getDouble(6),
                                rs.getObject(7) == null ? Double.NaN : rs.getDouble(7)});
                    }
                }
            }
        }
        long attempts = outcomes.values().stream().mapToLong(Long::longValue).sum();
        m.put("attempts", attempts);
        m.put("attemptsByOutcome", outcomes);
        m.put("attemptsByWorker", byWorker);
        m.put("reattemptRate", Stats.round(tasks == 0 ? Double.NaN : 100.0 * (attempts - tasks) / tasks));
        m.put("successfulAttemptMs", Stats.of(attemptMs).toMap());
        m.put("reportsRejected", count(db, "SELECT count(*) FROM workflow_events WHERE run_id = ANY (?) AND type = 'REPORT_REJECTED'", ids));
        m.put("retriesScheduled", count(db, "SELECT count(*) FROM workflow_events WHERE run_id = ANY (?) AND type = 'TASK_RETRY_SCHEDULED'", ids));

        if (fault.containsKey("atEpochMs")) {
            double at = fault.get("atEpochMs");
            Map<String, Object> recovery = new LinkedHashMap<>();
            recovery.put("lostAttempts", lost.size());
            recovery.put("faultToReapMs", Stats.of(lost.stream().map(v -> v[0] - at).toList()).toMap());
            recovery.put("faultToReclaimMs", Stats.of(lost.stream().filter(v -> !Double.isNaN(v[1])).map(v -> v[1] - at).toList()).toMap());
            recovery.put("faultToTaskSuccessMs", Stats.of(lost.stream().filter(v -> !Double.isNaN(v[2])).map(v -> v[2] - at).toList()).toMap());
            m.put("recovery", recovery);
        }

        if (!spec.ramp().isEmpty()) {
            List<Map<String, Object>> steps = new ArrayList<>();
            for (int s = 0; s < spec.ramp().size(); s++) {
                int step = s;
                List<UUID> inStep = runIds.stream().filter(id -> stepOfRun.getOrDefault(id, -1) == step).toList();
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("offeredRunsPerSecond", spec.ramp().get(s).runsPerSecond());
                row.put("offeredTasksPerSecond", spec.ramp().get(s).runsPerSecond() * spec.tasksPerRun());
                row.put("runs", inStep.size());
                row.put("schedulingDelayMs", Stats.of(inStep.stream()
                        .flatMap(id -> delayByRun.getOrDefault(id.toString(), List.of()).stream()).toList()).toMap());
                row.put("endToEndMs", Stats.of(inStep.stream().map(id -> runTimes.get(id)[1]).toList()).toMap());
                steps.add(row);
            }
            m.put("rampSteps", steps);
        }
        return m;
    }

    private static Map<String, Object> effects(Connection db, List<UUID> runIds) throws SQLException {
        Map<String, Object> e = new LinkedHashMap<>();
        List<String> keys = runIds.stream().map(id -> id + ":%").toList();
        Array patterns = db.createArrayOf("text", keys.toArray());
        try (PreparedStatement q = db.prepareStatement("""
                SELECT count(*), COALESCE(sum(request_count), 0), COALESCE(sum(request_count - 1), 0)
                FROM demo_effects WHERE effect_key LIKE ANY (?)""")) {
            q.setArray(1, patterns);
            try (ResultSet rs = q.executeQuery()) {
                rs.next();
                e.put("ledgerRows", rs.getLong(1));
                e.put("requests", rs.getLong(2));
                e.put("replays", rs.getLong(3));
            }
        }
        Array ids = uuids(db, runIds);
        e.put("effectfulTasksSucceeded", count(db,
                "SELECT count(*) FROM task_runs WHERE run_id = ANY (?) AND task_type IN ('payment_demo', 'reserve_stock_demo') AND state = 'SUCCEEDED'", ids));
        // A duplicate effect would show up as a task whose output differs from the one ledger row for its key.
        e.put("outputsMismatchingLedger", count(db, """
                SELECT count(*) FROM task_runs t JOIN demo_effects d ON d.effect_key = t.run_id || ':' || t.task_key
                WHERE t.run_id = ANY (?) AND t.state = 'SUCCEEDED'
                  AND COALESCE(t.output ->> 'paymentId', t.output ->> 'reservationId')
                      IS DISTINCT FROM COALESCE(d.result ->> 'paymentId', d.result ->> 'reservationId')""", ids));
        return e;
    }

    private static Map<String, Long> databaseCounters(Connection db) throws SQLException {
        Map<String, Long> c = new LinkedHashMap<>();
        try (Statement s = db.createStatement(); ResultSet rs = s.executeQuery("""
                SELECT xact_commit, xact_rollback, deadlocks, tup_inserted, tup_updated, tup_deleted, blks_read, blks_hit
                FROM pg_stat_database WHERE datname = current_database()""")) {
            rs.next();
            for (String name : List.of("xact_commit", "xact_rollback", "deadlocks", "tup_inserted", "tup_updated", "tup_deleted",
                    "blks_read", "blks_hit")) {
                c.put(name, rs.getLong(name));
            }
        }
        return c;
    }

    private static Map<String, Long> databaseDelta(Map<String, Long> before, Map<String, Long> after) {
        Map<String, Long> d = new LinkedHashMap<>();
        after.forEach((k, v) -> d.put(k, v - before.getOrDefault(k, 0L)));
        return d;
    }

    private static List<Map<String, Object>> topStatements(Connection db) throws SQLException {
        List<Map<String, Object>> top = new ArrayList<>();
        try (Statement s = db.createStatement(); ResultSet rs = s.executeQuery("""
                SELECT regexp_replace(query, '\\s+', ' ', 'g') AS q, calls, total_exec_time, mean_exec_time, rows
                FROM pg_stat_statements
                WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                ORDER BY total_exec_time DESC LIMIT 12""")) {
            while (rs.next()) {
                Map<String, Object> row = new LinkedHashMap<>();
                String q = rs.getString(1);
                row.put("query", q.length() > 180 ? q.substring(0, 180) + "…" : q);
                row.put("calls", rs.getLong(2));
                row.put("totalMs", Stats.round(rs.getDouble(3)));
                row.put("meanMs", Stats.round(rs.getDouble(4)));
                row.put("rows", rs.getLong(5));
                top.add(row);
            }
        }
        return top;
    }

    private static Map<String, Object> contention(List<Sampler.Sample> samples) {
        Map<String, Object> c = new LinkedHashMap<>();
        c.put("samples", samples.size());
        c.put("samplesWithLockWaiters", samples.stream().filter(s -> s.lockWaiters() > 0).count());
        c.put("lockWaiters", Stats.of(samples.stream().map(Sampler.Sample::lockWaiters).toList()).toMap());
        c.put("activeBackends", Stats.of(samples.stream().map(Sampler.Sample::activeBackends).toList()).toMap());
        c.put("queueDepth", Stats.of(samples.stream().map(Sampler.Sample::queueDepth).toList()).toMap());
        c.put("runningTasks", Stats.of(samples.stream().map(Sampler.Sample::running).toList()).toMap());
        return c;
    }

    private void writeSamples(TrialSpec spec, List<Sampler.Sample> samples) throws IOException {
        try (PrintWriter csv = csv(spec, "samples", "t_ms,queue_depth,running,lock_waiters,active_backends")) {
            for (Sampler.Sample s : samples) {
                csv.printf("%d,%d,%d,%d,%d%n", s.tMs(), s.queueDepth(), s.running(), s.lockWaiters(), s.activeBackends());
            }
        }
    }

    private PrintWriter csv(TrialSpec spec, String name, String header) throws IOException {
        Path dir = out.resolve("trials");
        Files.createDirectories(dir);
        PrintWriter w = new PrintWriter(Files.newBufferedWriter(dir.resolve(spec.id() + "-" + name + ".csv")));
        w.println(header);
        return w;
    }

    private static long count(Connection db, String sql, Array ids) throws SQLException {
        try (PreparedStatement q = db.prepareStatement(sql)) {
            q.setArray(1, ids);
            try (ResultSet rs = q.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static Array uuids(Connection db, List<UUID> ids) throws SQLException {
        return db.createArrayOf("uuid", ids.toArray());
    }

    static String headline(Map<String, Object> r) {
        if (r.containsKey("error")) {
            return "ERROR " + r.get("error");
        }
        Object delay = r.get("schedulingDelayMs") instanceof Map<?, ?> d ? d.get("p50") + "/" + d.get("p95") + "/" + d.get("p99") : "?";
        return "tasks/s " + r.get("tasksPerSecond") + ", runs/s " + r.get("runsPerSecond") + ", sched delay p50/p95/p99 ms " + delay
                + ", statuses " + r.get("runStatuses") + ", invariant violations " + r.get("invariantViolations")
                + (r.containsKey("recovery") ? ", recovery " + r.get("recovery") : "");
    }

    static void log(String message) {
        System.out.printf("%tT %s%n", System.currentTimeMillis(), message);
    }
}
