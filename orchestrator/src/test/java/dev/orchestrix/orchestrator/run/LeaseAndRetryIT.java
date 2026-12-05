package dev.orchestrix.orchestrator.run;

import static dev.orchestrix.engine.dag.TaskDefinition.of;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.orchestrix.engine.dag.RetryPolicy;
import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.TaskResult;
import dev.orchestrix.orchestrator.OrchestratorApplication;
import dev.orchestrix.orchestrator.definition.WorkflowService;
import dev.orchestrix.orchestrator.effect.EffectLedger;
import dev.orchestrix.orchestrator.error.ConflictException;
import dev.orchestrix.orchestrator.run.RunService.SubmitRunRequest;
import dev.orchestrix.orchestrator.run.RunStore.Claim;
import dev.orchestrix.orchestrator.run.RunStore.CompletionOutcome;
import dev.orchestrix.orchestrator.run.RunStore.RenewOutcome;
import dev.orchestrix.orchestrator.support.DatabaseTest;
import dev.orchestrix.orchestrator.support.TestHandlers;
import dev.orchestrix.orchestrator.worker.WorkerStore;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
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
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * M4: leases, renewal, reaping, timeouts, retry scheduling and the demo effect ledger, against real
 * PostgreSQL. Lease expiry is simulated by moving timestamps in SQL and calling the reaper
 * directly, so no test depends on sleeping.
 */
@SpringBootTest(classes = OrchestratorApplication.class, webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class LeaseAndRetryIT extends DatabaseTest {

    private static final AtomicInteger NAMES = new AtomicInteger();
    private static final Set<String> TYPES = Set.copyOf(TestHandlers.TYPES);

    @Autowired WorkflowService workflows;
    @Autowired RunService runs;
    @Autowired RunStore store;
    @Autowired EffectLedger effects;
    @Autowired JdbcTemplate jdbc;
    @Autowired WorkerStore workers;

    private UUID w1;
    private UUID w2;
    private ExecutorService threads;

    @BeforeEach
    void setUp() {
        jdbc.execute("TRUNCATE workflow_runs CASCADE");
        jdbc.execute("TRUNCATE demo_effects");
        w1 = workers.register("w1", TestHandlers.TYPES, 8);
        w2 = workers.register("w2", TestHandlers.TYPES, 8);
        threads = Executors.newFixedThreadPool(8);
    }

    @AfterEach
    void tearDown() {
        threads.shutdownNow();
    }

    private UUID submit(TaskDefinition... tasks) {
        String name = "lease-wf-" + NAMES.incrementAndGet();
        workflows.register(new WorkflowDefinition(name, 1, List.of(tasks)));
        return runs.submit(new SubmitRunRequest(name, null, Map.of()), null).runId();
    }

    private Claim claim(UUID worker) {
        return store.claimNext(worker, TYPES, null).orElseThrow(() -> new AssertionError("expected a claimable task"));
    }

    private void expireLease(Claim c) {
        jdbc.update("UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE id = ?", c.taskRunId());
    }

    private void passDeadline(Claim c) {
        jdbc.update("UPDATE task_runs SET lease_expires_at = now() - interval '1 second', attempt_deadline = now() - interval '1 second' WHERE id = ?",
                c.taskRunId());
    }

    /** Skips the retry backoff so the next claim can take the task. */
    private void makeDue(UUID runId) {
        jdbc.update("UPDATE task_runs SET available_at = now() WHERE run_id = ? AND state = 'RETRY_WAIT'", runId);
    }

    private String state(UUID runId, String key) {
        return jdbc.queryForObject("SELECT state FROM task_runs WHERE run_id = ? AND task_key = ?", String.class, runId, key);
    }

    private String runStatus(UUID runId) {
        return jdbc.queryForObject("SELECT status FROM workflow_runs WHERE id = ?", String.class, runId);
    }

    private List<String> attemptOutcomes(long taskRunId) {
        return jdbc.queryForList("SELECT outcome FROM task_attempts WHERE task_run_id = ? ORDER BY attempt_no", String.class, taskRunId);
    }

    private List<String> events(UUID runId, String key) {
        return jdbc.queryForList("SELECT type FROM workflow_events WHERE run_id = ? AND task_key = ? ORDER BY seq", String.class, runId, key);
    }

    @Test
    void claimSetsLeaseAndDeadlineFromTheTaskTimeout() {
        submit(of("a", "noop").withTimeoutMs(5_000L));
        Claim c = claim(w1);
        assertThat(c.timeoutMs()).isEqualTo(5_000);
        assertThat(c.leaseDurationMs()).isEqualTo(5_000); // lease (15 s default) capped at the timeout
        Map<String, Object> row = jdbc.queryForMap("""
                SELECT EXTRACT(EPOCH FROM (attempt_deadline - now())) AS deadline_s,
                       EXTRACT(EPOCH FROM (lease_expires_at - now())) AS lease_s
                FROM task_runs WHERE id = ?""", c.taskRunId());
        assertThat(((Number) row.get("deadline_s")).doubleValue()).isBetween(3.0, 5.0);
        assertThat(((Number) row.get("lease_s")).doubleValue()).isBetween(3.0, 5.0);
    }

    @Test
    void onlyTheCurrentOwnerCanRenewAndFinishedAttemptsCannot() {
        submit(of("a", "noop"));
        Claim c = claim(w1);
        expireLease(c); // a lapsed but unreaped lease may still be renewed
        RunStore.Renewal renewal = store.renewLease(c.taskRunId(), w1, c.fencingToken());
        assertThat(renewal.outcome()).isEqualTo(RenewOutcome.RENEWED);
        assertThat(renewal.leaseExpiresInMs()).isBetween(10_000L, 15_000L);
        assertThat(store.reapExpired(100)).isZero();

        assertThat(store.renewLease(c.taskRunId(), w2, c.fencingToken()).outcome()).isEqualTo(RenewOutcome.REJECTED);
        assertThat(store.renewLease(c.taskRunId(), w1, c.fencingToken() + 1).outcome()).isEqualTo(RenewOutcome.REJECTED);
        assertThat(store.renewLease(999_999, w1, 1).outcome()).isEqualTo(RenewOutcome.NOT_FOUND);

        assertThat(store.complete(c.taskRunId(), w1, c.fencingToken(), TaskResult.success(Map.of()))).isEqualTo(CompletionOutcome.APPLIED);
        assertThat(store.renewLease(c.taskRunId(), w1, c.fencingToken()).outcome()).isEqualTo(RenewOutcome.REJECTED);
        assertThat(jdbc.queryForMap("SELECT lease_expires_at, attempt_deadline FROM task_runs WHERE id = ?", c.taskRunId()))
                .containsEntry("lease_expires_at", null).containsEntry("attempt_deadline", null);
    }

    @Test
    void expiredLeaseIsReapedRetriedElsewhereAndTheOldAttemptIsFencedOut() {
        UUID run = submit(of("a", "noop"), of("b", "noop", "a"));
        Claim first = claim(w1);
        expireLease(first);

        assertThat(store.reapExpired(100)).isEqualTo(1);
        assertThat(state(run, "a")).isEqualTo("RETRY_WAIT");
        assertThat(attemptOutcomes(first.taskRunId())).containsExactly("LOST");
        assertThat(events(run, "a")).containsSubsequence("TASK_STARTED", "TASK_ATTEMPT_LOST", "TASK_RETRY_SCHEDULED");
        assertThat(store.reapExpired(100)).isZero(); // idempotent
        // Backoff: not claimable until available_at.
        assertThat(store.claimNext(w2, TYPES, null)).isEmpty();

        makeDue(run);
        Claim second = claim(w2);
        assertThat(second.taskKey()).isEqualTo("a");
        assertThat(second.attempt()).isEqualTo(2);
        assertThat(second.fencingToken()).isGreaterThan(first.fencingToken());

        // The original worker wakes up: renewal and report are both refused.
        assertThat(store.renewLease(first.taskRunId(), w1, first.fencingToken()).outcome()).isEqualTo(RenewOutcome.REJECTED);
        assertThat(store.complete(first.taskRunId(), w1, first.fencingToken(), TaskResult.success(Map.of("late", true))))
                .isEqualTo(CompletionOutcome.STALE);
        assertThat(events(run, "a")).contains("REPORT_REJECTED");

        assertThat(store.complete(second.taskRunId(), w2, second.fencingToken(), TaskResult.success(Map.of())))
                .isEqualTo(CompletionOutcome.APPLIED);
        assertThat(attemptOutcomes(first.taskRunId())).containsExactly("LOST", "SUCCEEDED");
        assertThat(state(run, "b")).isEqualTo("READY");
    }

    @Test
    void lapsedButUnreapedLeaseStillAcceptsTheOwnersReport() {
        UUID run = submit(of("a", "noop"));
        Claim c = claim(w1);
        expireLease(c);
        assertThat(store.complete(c.taskRunId(), w1, c.fencingToken(), TaskResult.success(Map.of()))).isEqualTo(CompletionOutcome.APPLIED);
        assertThat(store.reapExpired(100)).isZero();
        assertThat(runStatus(run)).isEqualTo("SUCCEEDED");
    }

    @Test
    void attemptPastItsDeadlineIsTimedOut() {
        UUID run = submit(of("a", "noop"));
        Claim c = claim(w1);
        passDeadline(c);
        assertThat(store.reapExpired(100)).isEqualTo(1);
        assertThat(attemptOutcomes(c.taskRunId())).containsExactly("TIMED_OUT");
        assertThat(state(run, "a")).isEqualTo("RETRY_WAIT");
    }

    @Test
    void reportAfterTheDeadlineIsRefusedAndTimesTheAttemptOut() {
        UUID run = submit(of("a", "noop"));
        Claim c = claim(w1);
        passDeadline(c);
        assertThat(store.complete(c.taskRunId(), w1, c.fencingToken(), TaskResult.success(Map.of())))
                .isEqualTo(CompletionOutcome.STALE);
        assertThat(attemptOutcomes(c.taskRunId())).containsExactly("TIMED_OUT");
        assertThat(state(run, "a")).isEqualTo("RETRY_WAIT");
        assertThat(events(run, "a")).contains("REPORT_REJECTED");
    }

    @Test
    void exhaustedRetriesFailTheRunAndSkipDownstream() {
        UUID run = submit(of("a", "noop").withRetry(new RetryPolicy(2, 0, 0)), of("b", "noop", "a"));
        Claim first = claim(w1);
        expireLease(first);
        store.reapExpired(100);
        Claim second = claim(w2); // zero backoff: due immediately
        expireLease(second);
        store.reapExpired(100);

        assertThat(state(run, "a")).isEqualTo("FAILED");
        assertThat(state(run, "b")).isEqualTo("SKIPPED");
        assertThat(runStatus(run)).isEqualTo("FAILED");
        assertThat(attemptOutcomes(first.taskRunId())).containsExactly("LOST", "LOST");
        assertThat(jdbc.queryForObject("SELECT error FROM task_runs WHERE id = ?", String.class, first.taskRunId()))
                .contains("lease expired");
    }

    @Test
    void retryableFailureIsRetriedButPermanentFailureIsNot() {
        UUID retried = submit(of("a", "noop"));
        Claim c = claim(w1);
        assertThat(store.complete(c.taskRunId(), w1, c.fencingToken(), TaskResult.retryableFailure("bank timeout")))
                .isEqualTo(CompletionOutcome.APPLIED);
        assertThat(state(retried, "a")).isEqualTo("RETRY_WAIT");
        assertThat(attemptOutcomes(c.taskRunId())).containsExactly("FAILED");
        // Repeating the same report is a duplicate, not a second failure.
        assertThat(store.complete(c.taskRunId(), w1, c.fencingToken(), TaskResult.retryableFailure("bank timeout")))
                .isEqualTo(CompletionOutcome.DUPLICATE);
        assertThat(jdbc.queryForObject("SELECT available_at > now() FROM task_runs WHERE id = ?", Boolean.class, c.taskRunId())).isTrue();
        makeDue(retried);
        Claim again = claim(w1);
        store.complete(again.taskRunId(), w1, again.fencingToken(), TaskResult.success(Map.of()));
        assertThat(runStatus(retried)).isEqualTo("SUCCEEDED");

        jdbc.execute("TRUNCATE workflow_runs CASCADE");
        UUID permanent = submit(of("a", "noop"));
        Claim p = claim(w1);
        store.complete(p.taskRunId(), w1, p.fencingToken(), TaskResult.failure("card declined"));
        assertThat(state(permanent, "a")).isEqualTo("FAILED");
        assertThat(runStatus(permanent)).isEqualTo("FAILED");
    }

    @Test
    void failFastSkipsTasksWaitingForRetry() {
        UUID run = submit(of("a", "noop"), of("b", "noop"));
        Claim a = claim(w1);
        Claim b = claim(w1);
        expireLease(b);
        store.reapExpired(100);
        assertThat(state(run, b.taskKey())).isEqualTo("RETRY_WAIT");

        store.complete(a.taskRunId(), w1, a.fencingToken(), TaskResult.failure("permanent"));
        assertThat(state(run, b.taskKey())).isEqualTo("SKIPPED");
        assertThat(runStatus(run)).isEqualTo("FAILED");
        makeDue(run);
        assertThat(store.claimNext(w2, TYPES, null)).isEmpty();
    }

    @Test
    void renewalAndReapingNeverBothWin() throws Exception {
        for (int i = 0; i < 25; i++) {
            jdbc.execute("TRUNCATE workflow_runs CASCADE");
            UUID run = submit(of("a", "noop"));
            Claim c = claim(w1);
            expireLease(c);
            CyclicBarrier start = new CyclicBarrier(2);
            Future<RenewOutcome> renew = threads.submit(() -> {
                start.await();
                return store.renewLease(c.taskRunId(), w1, c.fencingToken()).outcome();
            });
            Future<Integer> reap = threads.submit(() -> {
                start.await();
                return store.reapExpired(100);
            });
            RenewOutcome renewed = renew.get(10, TimeUnit.SECONDS);
            int reaped = reap.get(10, TimeUnit.SECONDS);
            String taskState = state(run, "a");
            if (renewed == RenewOutcome.RENEWED) {
                assertThat(taskState).as("renewed attempt must not be reaped (iteration %d)", i).isEqualTo("RUNNING");
                assertThat(reaped).isZero();
            } else {
                assertThat(taskState).as("rejected renewal means the attempt was reaped (iteration %d)", i).isEqualTo("RETRY_WAIT");
                assertThat(reaped).isEqualTo(1);
            }
        }
    }

    @Test
    void effectLedgerPerformsOnceAndReplaysForTheSameKey() {
        EffectLedger.Outcome first = effects.apply("run-1:payment", "payment_demo", Map.of("orderId", "o-1", "amountMinor", 1999));
        EffectLedger.Outcome second = effects.apply("run-1:payment", "payment_demo", Map.of("amountMinor", 1999, "orderId", "o-1"));
        assertThat(first.replayed()).isFalse();
        assertThat(second.replayed()).isTrue();
        assertThat(second.requestCount()).isEqualTo(2);
        assertThat(second.result()).isEqualTo(first.result());

        assertThatThrownBy(() -> effects.apply("run-1:payment", "payment_demo", Map.of("orderId", "o-1", "amountMinor", 1)))
                .isInstanceOf(ConflictException.class);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM demo_effects", Integer.class)).isEqualTo(1);
    }

    @Test
    void concurrentEffectRequestsWithOneKeyPerformOnce() throws Exception {
        CyclicBarrier start = new CyclicBarrier(8);
        List<Future<EffectLedger.Outcome>> results = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            results.add(threads.submit(() -> {
                start.await();
                return effects.apply("run-2:reserve", "reserve_stock_demo", Map.of("orderId", "o-2"));
            }));
        }
        int performed = 0;
        Object reservation = null;
        for (Future<EffectLedger.Outcome> f : results) {
            EffectLedger.Outcome o = f.get(10, TimeUnit.SECONDS);
            performed += o.replayed() ? 0 : 1;
            reservation = reservation == null ? o.result().get("reservationId") : reservation;
            assertThat(o.result().get("reservationId")).isEqualTo(reservation);
        }
        assertThat(performed).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT request_count FROM demo_effects", Integer.class)).isEqualTo(8);
    }
}
