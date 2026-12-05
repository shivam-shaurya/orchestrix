package dev.orchestrix.orchestrator.run;

import static org.assertj.core.api.Assertions.assertThat;

import dev.orchestrix.engine.dag.RetryPolicy;
import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.TaskResult;
import dev.orchestrix.orchestrator.OrchestratorApplication;
import dev.orchestrix.orchestrator.definition.WorkflowService;
import dev.orchestrix.orchestrator.run.RunService.SubmitRunRequest;
import dev.orchestrix.orchestrator.run.RunStore.Claim;
import dev.orchestrix.orchestrator.run.RunStore.CompletionOutcome;
import dev.orchestrix.orchestrator.support.DatabaseTest;
import dev.orchestrix.orchestrator.support.TestHandlers;
import dev.orchestrix.orchestrator.worker.WorkerStore;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Property-based regression suite for the durable scheduler (M6). Random DAGs, random retry limits
 * and random interleavings of claims, successes, retryable and permanent failures, duplicate
 * reports, reports from non-owners and lease expiry plus reaping, driven against real PostgreSQL.
 *
 * <p>The sequential test is deterministic per seed: an oracle predicts every report's outcome
 * (APPLIED, DUPLICATE or STALE) and the test fails with the seed and step if the store disagrees.
 * The concurrent test races several threads without an oracle. Both finish by checking the
 * persisted state against {@link #violations() SQL invariants}.
 */
@SpringBootTest(classes = OrchestratorApplication.class, webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Timeout(value = 240, unit = TimeUnit.SECONDS)
class RandomizedScheduleIT extends DatabaseTest {

    private static final int SEEDS = 60;
    private static final Set<String> TYPES = Set.copyOf(TestHandlers.TYPES);
    private static final AtomicInteger NAMES = new AtomicInteger();

    @Autowired WorkflowService workflows;
    @Autowired RunService runs;
    @Autowired RunStore store;
    @Autowired WorkerStore workers;
    @Autowired JdbcTemplate jdbc;

    private final List<UUID> workerIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        jdbc.execute("TRUNCATE workflow_runs CASCADE");
        workerIds.clear();
        for (int i = 0; i < 3; i++) {
            workerIds.add(workers.register("rand-w" + i, TestHandlers.TYPES, 8));
        }
    }

    /** A random DAG: each task depends on a random subset of earlier tasks, so it is acyclic by construction. */
    private String randomWorkflow(SplittableRandom random, Map<String, Integer> maxAttemptsByKey) {
        int size = random.nextInt(3, 21);
        List<TaskDefinition> tasks = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            List<String> parents = new ArrayList<>();
            for (int j = 0; j < i; j++) {
                if (random.nextInt(100) < 25) {
                    parents.add("t" + j);
                }
            }
            int maxAttempts = random.nextInt(10) == 0 ? 1 : random.nextInt(2, 4);
            maxAttemptsByKey.put("t" + i, maxAttempts);
            tasks.add(new TaskDefinition("t" + i, "noop", parents).withRetry(new RetryPolicy(maxAttempts, 0, 0)));
        }
        String name = "rand-" + NAMES.incrementAndGet();
        workflows.register(new WorkflowDefinition(name, 1, tasks));
        return name;
    }

    /** What the test knows about one claim it was given. */
    private static final class Held {
        final Claim claim;
        final UUID worker;
        boolean reaped;
        TaskResult reported;

        Held(Claim claim, UUID worker) {
            this.claim = claim;
            this.worker = worker;
        }
    }

    @Test
    void randomSchedulesMatchTheOracleAndPreserveInvariants() {
        for (int seed = 1; seed <= SEEDS; seed++) {
            jdbc.execute("TRUNCATE workflow_runs CASCADE");
            runSeed(seed);
        }
    }

    private void runSeed(int seed) {
        SplittableRandom random = new SplittableRandom(seed);
        boolean permanentFailures = seed % 3 == 0;
        Map<String, Integer> maxAttempts = new HashMap<>();
        String workflow = randomWorkflow(random, maxAttempts);
        int runCount = random.nextInt(1, 5);
        List<UUID> runIds = new ArrayList<>();
        for (int i = 0; i < runCount; i++) {
            runIds.add(runs.submit(new SubmitRunRequest(workflow, null, Map.of("i", i)), null).runId());
        }
        Map<Long, Long> currentToken = new HashMap<>();
        List<Held> outstanding = new ArrayList<>();
        List<Held> history = new ArrayList<>();

        int step = 0;
        while (step++ < 5_000 && !(allTerminal(runIds) && outstanding.isEmpty())) {
            String where = "seed " + seed + " step " + step;
            int action = random.nextInt(100);
            if (action < 40 || outstanding.isEmpty() && history.isEmpty()) {
                UUID worker = workerIds.get(random.nextInt(workerIds.size()));
                Optional<Claim> claimed = store.claimNext(worker, TYPES, null);
                if (claimed.isPresent()) {
                    Claim c = claimed.get();
                    assertThat(c.fencingToken()).as(where + ": token increases").isGreaterThan(currentToken.getOrDefault(c.taskRunId(), 0L));
                    currentToken.put(c.taskRunId(), c.fencingToken());
                    Held held = new Held(c, worker);
                    outstanding.add(held);
                    history.add(held);
                }
            } else if (action < 80 && !outstanding.isEmpty()) {
                Held held = outstanding.remove(random.nextInt(outstanding.size()));
                int kind = random.nextInt(100);
                TaskResult result = kind < 80 || !permanentFailures && kind < 90 ? TaskResult.success(Map.of("s", seed))
                        : kind < 90 ? TaskResult.failure("permanent at " + where) : TaskResult.retryableFailure("transient at " + where);
                report(held, held.worker, result, currentToken, where);
            } else if (action < 88 && !history.isEmpty()) {
                // Re-send an earlier report (or report a claim that was reaped): DUPLICATE or STALE.
                Held held = history.get(random.nextInt(history.size()));
                if (held.reported != null || held.reaped) {
                    report(held, held.worker, held.reported != null ? held.reported : TaskResult.success(Map.of()), currentToken, where);
                }
            } else if (action < 95 && !outstanding.isEmpty()) {
                // The worker holding this attempt goes silent: its lease lapses and the reaper runs.
                Held held = outstanding.remove(random.nextInt(outstanding.size()));
                jdbc.update("UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE id = ? AND state = 'RUNNING'",
                        held.claim.taskRunId());
                store.reapExpired(100);
                held.reaped = true;
            } else if (!outstanding.isEmpty()) {
                // Some other worker reports an attempt it does not own: always refused.
                Held held = outstanding.get(random.nextInt(outstanding.size()));
                UUID other = workerIds.stream().filter(w -> !w.equals(held.worker)).findFirst().orElseThrow();
                CompletionOutcome outcome = store.complete(held.claim.taskRunId(), other, held.claim.fencingToken(), TaskResult.success(Map.of()));
                assertThat(outcome).as(where + ": report from a non-owner").isEqualTo(CompletionOutcome.STALE);
            }
        }
        System.out.printf("seed %d: %d runs, %d steps, %d claims, %d reaped, statuses %s, attempts by outcome %s%n", seed, runCount, step,
                history.size(), history.stream().filter(h -> h.reaped).count(),
                jdbc.queryForList("SELECT status || '=' || count(*) FROM workflow_runs GROUP BY status", String.class),
                jdbc.queryForList("SELECT outcome || '=' || count(*) FROM task_attempts GROUP BY outcome", String.class));
        assertThat(allTerminal(runIds)).as("seed " + seed + ": every run finished within 5000 steps").isTrue();
        assertThat(violations()).as("seed " + seed + ": invariant violations").isEmpty();
        Integer overLimit = jdbc.queryForObject("SELECT count(*) FROM task_runs WHERE attempt_count > 3", Integer.class);
        assertThat(overLimit).isZero();
        for (Map.Entry<String, Integer> e : maxAttempts.entrySet()) {
            Integer max = jdbc.queryForObject("SELECT COALESCE(max(attempt_count), 0) FROM task_runs WHERE task_key = ?", Integer.class, e.getKey());
            assertThat(max).as("seed " + seed + ": attempts of " + e.getKey() + " within its retry limit").isLessThanOrEqualTo(e.getValue());
        }
    }

    private void report(Held held, UUID worker, TaskResult result, Map<Long, Long> currentToken, String where) {
        boolean tokenCurrent = currentToken.get(held.claim.taskRunId()) == held.claim.fencingToken();
        CompletionOutcome expected;
        if (!tokenCurrent || held.reaped && held.reported == null) {
            expected = CompletionOutcome.STALE;
        } else if (held.reported == null) {
            expected = CompletionOutcome.APPLIED;
        } else {
            boolean sameOutcome = held.reported instanceof TaskResult.Success == result instanceof TaskResult.Success;
            expected = sameOutcome ? CompletionOutcome.DUPLICATE : CompletionOutcome.STALE;
        }
        CompletionOutcome actual = store.complete(held.claim.taskRunId(), worker, held.claim.fencingToken(), result);
        assertThat(actual).as(where + ": report of " + held.claim.taskKey() + " token " + held.claim.fencingToken()
                + (held.reaped ? " (reaped)" : "") + (held.reported != null ? " (already reported)" : "")).isEqualTo(expected);
        if (actual == CompletionOutcome.APPLIED) {
            held.reported = result;
        }
    }

    @Test
    void concurrentRandomWorkloadsPreserveInvariants() throws Exception {
        SplittableRandom setup = new SplittableRandom(99);
        List<UUID> runIds = new ArrayList<>();
        for (int w = 0; w < 4; w++) {
            String workflow = randomWorkflow(setup, new HashMap<>());
            for (int i = 0; i < 5; i++) {
                runIds.add(runs.submit(new SubmitRunRequest(workflow, null, Map.of("i", i)), null).runId());
            }
        }
        ExecutorService threads = Executors.newFixedThreadPool(6);
        ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 6; t++) {
                int threadNo = t;
                futures.add(threads.submit(() -> {
                    SplittableRandom random = new SplittableRandom(1000 + threadNo);
                    UUID worker = workerIds.get(threadNo % workerIds.size());
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
                    try {
                        while (System.nanoTime() < deadline && !allTerminal(runIds)) {
                            Optional<Claim> claimed = store.claimNext(worker, TYPES, UUID.randomUUID());
                            if (claimed.isEmpty()) {
                                if (random.nextInt(10) == 0) {
                                    store.reapExpired(100);
                                }
                                continue;
                            }
                            Claim c = claimed.get();
                            int roll = random.nextInt(100);
                            if (roll < 5) {
                                // Abandon: lease lapses, someone reaps it, and the late report is refused.
                                jdbc.update("UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE id = ? AND fencing_version = ?",
                                        c.taskRunId(), c.fencingToken());
                                store.reapExpired(100);
                                store.complete(c.taskRunId(), worker, c.fencingToken(), TaskResult.success(Map.of()));
                                continue;
                            }
                            TaskResult result = roll < 15 ? TaskResult.retryableFailure("transient") : TaskResult.success(Map.of("t", threadNo));
                            store.complete(c.taskRunId(), worker, c.fencingToken(), result);
                            if (roll % 7 == 0) {
                                store.complete(c.taskRunId(), worker, c.fencingToken(), result); // duplicate delivery
                            }
                        }
                    } catch (Throwable e) {
                        errors.add(e);
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get(120, TimeUnit.SECONDS);
            }
        } finally {
            threads.shutdownNow();
        }
        assertThat(errors).isEmpty();
        System.out.printf("concurrent: %d runs, statuses %s, attempts by outcome %s%n", runIds.size(),
                jdbc.queryForList("SELECT status || '=' || count(*) FROM workflow_runs GROUP BY status", String.class),
                jdbc.queryForList("SELECT outcome || '=' || count(*) FROM task_attempts GROUP BY outcome", String.class));
        assertThat(allTerminal(runIds)).isTrue();
        assertThat(violations()).isEmpty();
        Integer rejected = jdbc.queryForObject("SELECT count(*) FROM workflow_events WHERE type = 'REPORT_REJECTED'", Integer.class);
        assertThat(rejected).as("abandoned attempts' late reports were refused and recorded").isPositive();
    }

    private boolean allTerminal(List<UUID> runIds) {
        Integer open = jdbc.queryForObject(
                "SELECT count(*) FROM workflow_runs WHERE id = ANY (?) AND status NOT IN ('SUCCEEDED', 'FAILED')",
                Integer.class, (Object) runIds.toArray(UUID[]::new));
        return open != null && open == 0;
    }

    /** Persisted-state invariants. Each query counts violations; the map holds the non-zero ones. */
    private Map<String, Integer> violations() {
        Map<String, String> checks = new LinkedHashMap<>();
        checks.put("attempt rows = attempt_count", """
                SELECT count(*) FROM task_runs t
                WHERE t.attempt_count <> (SELECT count(*) FROM task_attempts a WHERE a.task_run_id = t.id)""");
        checks.put("fencing token = attempt number", "SELECT count(*) FROM task_attempts WHERE fencing_token <> attempt_no");
        checks.put("SUCCEEDED task has exactly one SUCCEEDED attempt; others none", """
                SELECT count(*) FROM task_runs t
                WHERE (SELECT count(*) FROM task_attempts a WHERE a.task_run_id = t.id AND a.outcome = 'SUCCEEDED')
                      <> CASE WHEN t.state = 'SUCCEEDED' THEN 1 ELSE 0 END""");
        checks.put("RUNNING attempt only as the current attempt of a RUNNING task", """
                SELECT count(*) FROM task_attempts a JOIN task_runs t ON t.id = a.task_run_id
                WHERE a.outcome = 'RUNNING' AND NOT (t.state = 'RUNNING' AND t.attempt_count = a.attempt_no)""");
        checks.put("child started only after its parent succeeded (event order)", """
                SELECT count(*) FROM task_dependencies d
                JOIN task_runs p ON p.id = d.parent_task_id
                JOIN task_runs c ON c.id = d.child_task_id
                JOIN workflow_events cs ON cs.run_id = c.run_id AND cs.task_key = c.task_key AND cs.type = 'TASK_STARTED'
                LEFT JOIN workflow_events ps ON ps.run_id = p.run_id AND ps.task_key = p.task_key AND ps.type = 'TASK_SUCCEEDED'
                WHERE ps.seq IS NULL OR cs.seq < ps.seq""");
        checks.put("at most one TASK_SUCCEEDED event per task", """
                SELECT count(*) FROM (SELECT run_id, task_key FROM workflow_events WHERE type = 'TASK_SUCCEEDED'
                                      GROUP BY run_id, task_key HAVING count(*) > 1) x""");
        checks.put("event seq contiguous from 1", """
                SELECT count(*) FROM workflow_runs r
                WHERE r.event_seq <> (SELECT count(*) FROM workflow_events e WHERE e.run_id = r.id)
                   OR r.event_seq <> (SELECT COALESCE(max(seq), 0) FROM workflow_events e WHERE e.run_id = r.id)""");
        checks.put("terminal run has only terminal tasks", """
                SELECT count(*) FROM task_runs t JOIN workflow_runs r ON r.id = t.run_id
                WHERE r.status IN ('SUCCEEDED', 'FAILED') AND t.state NOT IN ('SUCCEEDED', 'FAILED', 'SKIPPED')""");
        checks.put("SUCCEEDED run has only SUCCEEDED tasks", """
                SELECT count(*) FROM task_runs t JOIN workflow_runs r ON r.id = t.run_id
                WHERE r.status = 'SUCCEEDED' AND t.state <> 'SUCCEEDED'""");
        checks.put("FAILED run has a FAILED task", """
                SELECT count(*) FROM workflow_runs r
                WHERE r.status = 'FAILED' AND NOT EXISTS (SELECT 1 FROM task_runs t WHERE t.run_id = r.id AND t.state = 'FAILED')""");
        Map<String, Integer> found = new LinkedHashMap<>();
        checks.forEach((name, sql) -> {
            Integer n = jdbc.queryForObject(sql, Integer.class);
            if (n != null && n != 0) {
                found.put(name, n);
            }
        });
        return found;
    }
}
