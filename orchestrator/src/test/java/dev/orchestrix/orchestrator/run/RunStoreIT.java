package dev.orchestrix.orchestrator.run;

import static dev.orchestrix.engine.dag.TaskDefinition.of;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.orchestrix.engine.dag.InvalidWorkflowException;
import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.TaskResult;
import dev.orchestrix.orchestrator.OrchestratorApplication;
import dev.orchestrix.orchestrator.definition.DefinitionStore;
import dev.orchestrix.orchestrator.definition.WorkflowService;
import dev.orchestrix.orchestrator.error.ConflictException;
import dev.orchestrix.orchestrator.run.RunService.SubmitRunRequest;
import dev.orchestrix.orchestrator.run.RunStore.Claim;
import dev.orchestrix.orchestrator.run.RunStore.CompletionOutcome;
import dev.orchestrix.orchestrator.support.DatabaseTest;
import dev.orchestrix.orchestrator.support.TestDatabases;
import dev.orchestrix.orchestrator.support.TestHandlers;
import dev.orchestrix.orchestrator.worker.WorkerStore;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Transaction-level tests against real PostgreSQL. The test acts as the workers, driving claims and
 * completions explicitly (including from many threads at once).
 */
@SpringBootTest(classes = OrchestratorApplication.class, webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class RunStoreIT extends DatabaseTest {

    private static final AtomicInteger NAMES = new AtomicInteger();

    @Autowired WorkflowService workflows;
    @Autowired DefinitionStore definitions;
    @Autowired RunService runs;
    @Autowired RunStore store;
    @Autowired RunQueries queries;
    @Autowired JdbcTemplate jdbc;
    @Autowired WorkerStore workers;

    private static final Set<String> ALL_TYPES = Set.copyOf(TestHandlers.TYPES);

    private ExecutorService threads;
    private UUID worker;
    private UUID otherWorker;

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE workflow_runs CASCADE");
        threads = Executors.newFixedThreadPool(8);
        worker = workers.register("w1", TestHandlers.TYPES, 8);
        otherWorker = workers.register("w2", TestHandlers.TYPES, 8);
    }

    @AfterEach
    void tearDown() {
        store.setFaultInjector(p -> {});
        threads.shutdownNow();
    }

    private String register(TaskDefinition... tasks) {
        String name = "wf-" + NAMES.incrementAndGet();
        workflows.register(new WorkflowDefinition(name, 1, List.of(tasks)));
        return name;
    }

    private UUID submit(String workflow) {
        return runs.submit(new SubmitRunRequest(workflow, null, Map.of()), null).runId();
    }

    private Claim claim() {
        return store.claimNext(worker, ALL_TYPES, null).orElseThrow(() -> new AssertionError("expected a claimable task"));
    }

    private Optional<Claim> tryClaim() {
        return store.claimNext(worker, ALL_TYPES, null);
    }

    private CompletionOutcome complete(Claim c, TaskResult result) {
        return store.complete(c.taskRunId(), worker, c.fencingToken(), result);
    }

    private String state(UUID runId, String taskKey) {
        return jdbc.queryForObject("SELECT state FROM task_runs WHERE run_id = ? AND task_key = ?", String.class, runId, taskKey);
    }

    private String runStatus(UUID runId) {
        return jdbc.queryForObject("SELECT status FROM workflow_runs WHERE id = ?", String.class, runId);
    }

    private List<String> eventTypes(UUID runId, String taskKey) {
        return jdbc.queryForList("SELECT type FROM workflow_events WHERE run_id = ? AND task_key = ? ORDER BY seq",
                String.class, runId, taskKey);
    }

    private void assertEventSequenceContiguous(UUID runId) {
        List<Long> seqs = jdbc.queryForList("SELECT seq FROM workflow_events WHERE run_id = ? ORDER BY seq", Long.class, runId);
        for (int i = 0; i < seqs.size(); i++) {
            assertThat(seqs.get(i)).isEqualTo(i + 1L);
        }
        assertThat(jdbc.queryForObject("SELECT event_seq FROM workflow_runs WHERE id = ?", Long.class, runId))
                .isEqualTo((long) seqs.size());
    }

    @Test
    void runsAgainstRealPostgres() throws Exception {
        assertThat(TestDatabases.serverVersion()).startsWith("18.");
    }

    @Test
    void submissionPersistsTasksEdgesAndInitialEventsAtomically() {
        String wf = register(of("a", "noop"), of("b", "noop", "a"), of("c", "noop", "a"), of("d", "noop", "b", "c"));
        UUID runId = submit(wf);

        assertThat(state(runId, "a")).isEqualTo("READY");
        assertThat(state(runId, "d")).isEqualTo("PENDING");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM task_dependencies WHERE run_id = ?", Integer.class, runId)).isEqualTo(4);
        assertThat(jdbc.queryForList("SELECT type FROM workflow_events WHERE run_id = ? ORDER BY seq", String.class, runId))
                .containsExactly("RUN_STARTED", "TASK_READY");
        assertEventSequenceContiguous(runId);
        assertThat(queries.detail(runId).orElseThrow().tasks()).extracting(RunViews.TaskView::dependsOn)
                .containsExactly(List.of(), List.of("a"), List.of("a"), List.of("b", "c"));
    }

    @Test
    void idempotentReplayReturnsSameRunAndDifferentPayloadConflicts() {
        String wf = register(of("a", "noop"));
        var first = runs.submit(new SubmitRunRequest(wf, null, Map.of("order", 1)), "key-1");
        var replay = runs.submit(new SubmitRunRequest(wf, null, Map.of("order", 1)), "key-1");

        assertThat(first.created()).isTrue();
        assertThat(replay.created()).isFalse();
        assertThat(replay.runId()).isEqualTo(first.runId());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM workflow_runs", Integer.class)).isEqualTo(1);
        assertThatThrownBy(() -> runs.submit(new SubmitRunRequest(wf, null, Map.of("order", 2)), "key-1"))
                .isInstanceOf(ConflictException.class);
    }

    @Test
    void requestHashIgnoresJsonKeyOrder() {
        String wf = register(of("a", "noop"));
        LinkedHashMap<String, Object> xy = new LinkedHashMap<>();
        xy.put("x", 1);
        xy.put("y", Map.of("p", 1, "q", 2));
        LinkedHashMap<String, Object> yx = new LinkedHashMap<>();
        yx.put("y", Map.of("q", 2, "p", 1));
        yx.put("x", 1);

        UUID first = runs.submit(new SubmitRunRequest(wf, null, xy), "k").runId();
        assertThat(runs.submit(new SubmitRunRequest(wf, null, yx), "k").runId()).isEqualTo(first);
    }

    @Test
    void concurrentSubmissionsWithSameKeyCreateExactlyOneRun() throws Exception {
        String wf = register(of("a", "noop"), of("b", "noop", "a"));
        CyclicBarrier start = new CyclicBarrier(8);
        List<Future<UUID>> results = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            results.add(threads.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return runs.submit(new SubmitRunRequest(wf, null, Map.of("n", 1)), "same-key").runId();
            }));
        }
        Set<UUID> ids = new HashSet<>();
        for (Future<UUID> f : results) {
            ids.add(f.get(20, TimeUnit.SECONDS));
        }
        assertThat(ids).hasSize(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM workflow_runs", Integer.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM task_runs", Integer.class)).isEqualTo(2);
    }

    @Test
    void concurrentClaimersNeverClaimTheSameTask() throws Exception {
        String wf = register(of("x", "noop"), of("y", "noop"), of("z", "noop"));
        for (int i = 0; i < 30; i++) {
            submit(wf);
        }
        int expected = 90;
        ConcurrentLinkedQueue<Long> claimed = new ConcurrentLinkedQueue<>();
        AtomicInteger total = new AtomicInteger();
        CyclicBarrier start = new CyclicBarrier(8);
        List<Future<?>> workers = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            workers.add(threads.submit((Callable<Void>) () -> {
                start.await(5, TimeUnit.SECONDS);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (total.get() < expected && System.nanoTime() < deadline) {
                    Optional<Claim> c = tryClaim();
                    if (c.isPresent()) {
                        claimed.add(c.get().taskRunId());
                        total.incrementAndGet();
                    } else {
                        Thread.onSpinWait();
                    }
                }
                return null;
            }));
        }
        for (Future<?> w : workers) {
            w.get(40, TimeUnit.SECONDS);
        }

        assertThat(claimed).hasSize(expected).doesNotHaveDuplicates();
        assertThat(tryClaim()).isEmpty();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM task_runs WHERE state = 'RUNNING' AND attempt_count = 1 AND fencing_version = 1",
                Integer.class)).isEqualTo(expected);
    }

    @Test
    void fanInChildIsReleasedExactlyOnceUnderConcurrentParentCompletions() throws Exception {
        List<TaskDefinition> tasks = new ArrayList<>();
        tasks.add(of("root", "noop"));
        List<String> middle = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            tasks.add(of("m" + i, "noop", "root"));
            middle.add("m" + i);
        }
        tasks.add(new TaskDefinition("join", "noop", middle));
        UUID runId = submit(register(tasks.toArray(TaskDefinition[]::new)));

        Claim root = claim();
        assertThat(complete(root, TaskResult.success(Map.of()))).isEqualTo(CompletionOutcome.APPLIED);
        List<Claim> claims = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            claims.add(claim());
        }
        assertThat(tryClaim()).isEmpty(); // join is still PENDING

        Collections.shuffle(claims);
        CyclicBarrier start = new CyclicBarrier(8);
        List<Future<CompletionOutcome>> outcomes = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            List<Claim> share = claims.subList(t * 5, t * 5 + 5);
            outcomes.add(threads.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                CompletionOutcome last = null;
                for (Claim c : share) {
                    last = complete(c, TaskResult.success(Map.of("v", c.taskKey())));
                    assertThat(last).isEqualTo(CompletionOutcome.APPLIED);
                }
                return last;
            }));
        }
        for (Future<CompletionOutcome> f : outcomes) {
            f.get(30, TimeUnit.SECONDS);
        }

        assertThat(state(runId, "join")).isEqualTo("READY");
        assertThat(eventTypes(runId, "join")).containsExactly("TASK_READY");
        assertEventSequenceContiguous(runId);

        Claim join = claim();
        assertThat(join.context().parentOutputs()).hasSize(40);
        complete(join, TaskResult.success(Map.of()));
        assertThat(runStatus(runId)).isEqualTo("SUCCEEDED");
    }

    @Test
    void staleAndDuplicateReportsChangeNoTaskState() {
        UUID runId = submit(register(of("a", "noop"), of("b", "noop", "a")));
        Claim a = claim();

        assertThat(store.complete(a.taskRunId(), worker, a.fencingToken() + 1, TaskResult.success(Map.of())))
                .isEqualTo(CompletionOutcome.STALE);
        assertThat(state(runId, "a")).isEqualTo("RUNNING");

        assertThat(complete(a, TaskResult.success(Map.of()))).isEqualTo(CompletionOutcome.APPLIED);
        assertThat(complete(a, TaskResult.success(Map.of()))).isEqualTo(CompletionOutcome.DUPLICATE);
        assertThat(complete(a, TaskResult.failure("late"))).isEqualTo(CompletionOutcome.STALE);
        assertThat(store.complete(-1, worker, 1, TaskResult.success(Map.of()))).isEqualTo(CompletionOutcome.NOT_FOUND);

        // Only audit events were added; b was released exactly once and nothing else changed.
        assertThat(eventTypes(runId, "a")).containsExactly(
                "TASK_READY", "TASK_STARTED", "REPORT_REJECTED", "TASK_SUCCEEDED", "REPORT_REJECTED");
        assertThat(eventTypes(runId, "b")).containsExactly("TASK_READY");
        assertThat(state(runId, "a")).isEqualTo("SUCCEEDED");
        assertEventSequenceContiguous(runId);
    }

    @Test
    void transitionRollsBackCompletelyWhenTransactionFailsMidway() {
        UUID runId = submit(register(of("a", "noop"), of("b", "noop", "a")));
        Claim a = claim();
        int events = jdbc.queryForObject("SELECT count(*) FROM workflow_events WHERE run_id = ?", Integer.class, runId);

        store.setFaultInjector(point -> {
            throw new org.springframework.dao.TransientDataAccessResourceException("injected fault at " + point);
        });
        assertThatThrownBy(() -> complete(a, TaskResult.success(Map.of())))
                .isInstanceOf(DataAccessException.class);

        // Task rows were updated before the fault, but nothing survived the rollback.
        assertThat(state(runId, "a")).isEqualTo("RUNNING");
        assertThat(state(runId, "b")).isEqualTo("PENDING");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM workflow_events WHERE run_id = ?", Integer.class, runId)).isEqualTo(events);
        assertEventSequenceContiguous(runId);

        store.setFaultInjector(p -> {});
        assertThat(complete(a, TaskResult.success(Map.of()))).isEqualTo(CompletionOutcome.APPLIED);
        assertThat(state(runId, "b")).isEqualTo("READY");
    }

    @Test
    void failFastIsPersistedAndRunFailsAfterInFlightTaskFinishes() {
        UUID runId = submit(register(of("a", "noop"), of("b", "fail", "a"), of("c", "noop", "a"), of("d", "noop", "b", "c")));
        Claim a = claim();
        complete(a, TaskResult.success(Map.of()));
        Claim first = claim();
        Claim second = claim();
        Claim b = first.taskKey().equals("b") ? first : second;
        Claim c = first.taskKey().equals("b") ? second : first;

        complete(b, TaskResult.failure("simulated failure"));
        assertThat(runStatus(runId)).isEqualTo("FAILING");
        assertThat(state(runId, "d")).isEqualTo("SKIPPED");
        assertThat(tryClaim()).isEmpty();

        complete(c, TaskResult.success(Map.of()));
        assertThat(state(runId, "c")).isEqualTo("SUCCEEDED");
        assertThat(runStatus(runId)).isEqualTo("FAILED");
        assertThat(jdbc.queryForObject("SELECT finished_at IS NOT NULL FROM workflow_runs WHERE id = ?", Boolean.class, runId)).isTrue();
        assertThat(jdbc.queryForObject("SELECT error FROM task_runs WHERE run_id = ? AND task_key = 'b'", String.class, runId))
                .isEqualTo("simulated failure");
        assertEventSequenceContiguous(runId);
    }

    @Test
    void claimRecordsOwnerAndAttemptAndCompletionClosesIt() {
        UUID runId = submit(register(of("a", "noop")));
        Claim a = claim();
        assertThat(jdbc.queryForObject("SELECT owner_worker_id FROM task_runs WHERE id = ?", UUID.class, a.taskRunId())).isEqualTo(worker);
        assertThat(jdbc.queryForMap("SELECT attempt_no, worker_id, fencing_token, outcome FROM task_attempts WHERE task_run_id = ?", a.taskRunId()))
                .containsEntry("attempt_no", 1).containsEntry("worker_id", worker).containsEntry("fencing_token", 1L)
                .containsEntry("outcome", "RUNNING");

        complete(a, TaskResult.success(Map.of()));
        assertThat(jdbc.queryForObject("SELECT owner_worker_id FROM task_runs WHERE id = ?", UUID.class, a.taskRunId())).isNull();
        assertThat(jdbc.queryForObject("SELECT outcome FROM task_attempts WHERE task_run_id = ?", String.class, a.taskRunId()))
                .isEqualTo("SUCCEEDED");
        assertThat(runStatus(runId)).isEqualTo("SUCCEEDED");
    }

    @Test
    void reportFromNonOwningWorkerIsRejectedAndRecorded() {
        UUID runId = submit(register(of("a", "noop")));
        Claim a = claim();

        assertThat(store.complete(a.taskRunId(), otherWorker, a.fencingToken(), TaskResult.success(Map.of())))
                .isEqualTo(CompletionOutcome.STALE);
        assertThat(state(runId, "a")).isEqualTo("RUNNING");
        assertThat(eventTypes(runId, "a")).containsExactly("TASK_READY", "TASK_STARTED", "REPORT_REJECTED");
        assertEventSequenceContiguous(runId);

        assertThat(complete(a, TaskResult.success(Map.of()))).isEqualTo(CompletionOutcome.APPLIED);
        // Same outcome re-sent by a different worker is not a duplicate of its own report.
        assertThat(store.complete(a.taskRunId(), otherWorker, a.fencingToken(), TaskResult.success(Map.of())))
                .isEqualTo(CompletionOutcome.STALE);
    }

    @Test
    void claimRetryWithSameRequestIdRedeliversTheSameAttempt() {
        submit(register(of("a", "noop"), of("b", "noop")));
        UUID requestId = UUID.randomUUID();
        Claim first = store.claimNext(worker, ALL_TYPES, requestId).orElseThrow();
        Claim retry = store.claimNext(worker, ALL_TYPES, requestId).orElseThrow();

        assertThat(retry.taskRunId()).isEqualTo(first.taskRunId());
        assertThat(retry.fencingToken()).isEqualTo(first.fencingToken());
        assertThat(retry.attempt()).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM task_attempts", Integer.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM task_runs WHERE state = 'RUNNING'", Integer.class)).isEqualTo(1);

        // Once that attempt is finished, replaying the request returns nothing rather than a new task.
        complete(first, TaskResult.success(Map.of()));
        assertThat(store.claimNext(worker, ALL_TYPES, requestId)).isEmpty();
        // The remaining task is still claimable normally.
        assertThat(store.claimNext(otherWorker, ALL_TYPES, UUID.randomUUID())).isPresent();
    }

    @Test
    void claimsAreFilteredByWorkerCapabilities() {
        UUID runId = submit(register(of("a", "echo"), of("b", "noop")));
        Claim onlyNoop = store.claimNext(worker, Set.of("noop"), null).orElseThrow();
        assertThat(onlyNoop.taskKey()).isEqualTo("b");
        assertThat(store.claimNext(worker, Set.of("noop"), null)).isEmpty();
        assertThat(store.claimNext(worker, Set.of("fail"), null)).isEmpty();
        assertThat(state(runId, "a")).isEqualTo("READY");
        assertThat(store.claimNext(worker, Set.of("echo"), null).orElseThrow().taskKey()).isEqualTo("a");
    }

    @Test
    void definitionsAreValidatedVersionedAndImmutable() {
        WorkflowDefinition v1 = new WorkflowDefinition("immutable-wf", 1, List.of(of("a", "noop")));
        assertThat(workflows.register(v1).created()).isTrue();
        assertThat(workflows.register(v1).created()).isFalse();
        assertThatThrownBy(() -> workflows.register(new WorkflowDefinition("immutable-wf", 1, List.of(of("a", "echo")))))
                .isInstanceOf(ConflictException.class);
        assertThatThrownBy(() -> workflows.register(new WorkflowDefinition("bad", 1, List.of(of("a", "noop", "a")))))
                .isInstanceOf(InvalidWorkflowException.class);
        assertThatThrownBy(() -> workflows.register(new WorkflowDefinition("bad", 1, List.of(of("a", "rm_rf")))))
                .isInstanceOf(InvalidWorkflowException.class);
        assertThatThrownBy(() -> jdbc.update("UPDATE workflow_definitions SET version = 9 WHERE name = 'immutable-wf'"))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("immutable");
        assertThat(definitions.find("immutable-wf", null)).isPresent();
    }
}
