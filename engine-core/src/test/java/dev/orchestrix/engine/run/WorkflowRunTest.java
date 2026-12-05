package dev.orchestrix.engine.run;

import static dev.orchestrix.engine.dag.TaskDefinition.of;
import static dev.orchestrix.engine.state.TaskState.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.orchestrix.engine.dag.DagValidator;
import dev.orchestrix.engine.dag.RetryPolicy;
import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.ValidatedDag;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.state.IllegalTransitionException;
import dev.orchestrix.engine.state.RunState;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class WorkflowRunTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC);

    /** validate -> (fraud, stock) -> reserve -> (invoice, notify) */
    private static final ValidatedDag DAG = new DagValidator(Set.of("t")).validate(new WorkflowDefinition("order", 1, List.of(
            of("validate", "t"),
            of("fraud", "t", "validate"),
            of("stock", "t", "validate"),
            of("reserve", "t", "fraud", "stock"),
            of("invoice", "t", "reserve"),
            of("notify", "t", "reserve"))));

    private static WorkflowRun start() {
        return WorkflowRun.start("run-1", DAG, Map.of("orderId", "o-1"), CLOCK);
    }

    private static void succeed(WorkflowRun run, String task) {
        run.markRunning(task);
        run.markSucceeded(task, Map.of("from", task));
    }

    @Test
    void startMarksOnlyRootsReady() {
        WorkflowRun run = start();
        assertThat(run.readyTasks()).containsExactly("validate");
        assertThat(run.taskState("reserve")).isEqualTo(PENDING);
        assertThat(run.state()).isEqualTo(RunState.RUNNING);
    }

    @Test
    void fanOutReleasesAllChildrenAndFanInWaitsForEveryParent() {
        WorkflowRun run = start();
        run.markRunning("validate");
        assertThat(run.markSucceeded("validate", Map.of())).containsExactly("fraud", "stock");

        run.markRunning("fraud");
        run.markRunning("stock");
        assertThat(run.markSucceeded("fraud", Map.of("risk", 1))).isEmpty();
        assertThat(run.taskState("reserve")).isEqualTo(PENDING);
        assertThat(run.markSucceeded("stock", Map.of("inStock", true))).containsExactly("reserve");

        TaskContext reserve = run.markRunning("reserve");
        assertThat(reserve.parentOutputs()).isEqualTo(Map.of(
                "fraud", Map.of("risk", 1),
                "stock", Map.of("inStock", true)));
        assertThat(reserve.runInput()).containsEntry("orderId", "o-1");
        assertThat(reserve.idempotencyKey()).isEqualTo("run-1:reserve");
    }

    @Test
    void runSucceedsOnlyWhenEveryTaskSucceeded() {
        WorkflowRun run = start();
        for (String task : List.of("validate", "fraud", "stock", "reserve", "invoice")) {
            succeed(run, task);
            assertThat(run.state()).isEqualTo(RunState.RUNNING);
        }
        succeed(run, "notify");
        assertThat(run.state()).isEqualTo(RunState.SUCCEEDED);
        assertThat(run.snapshot().eventsOfType(WorkflowEvent.Type.RUN_SUCCEEDED)).hasSize(1);
    }

    @Test
    void duplicateCompletionIsRejectedAndDoesNotReleaseChildrenTwice() {
        WorkflowRun run = start();
        succeed(run, "validate");
        run.markRunning("fraud");
        run.markSucceeded("fraud", Map.of());
        int eventsBefore = run.snapshot().events().size();

        assertThatThrownBy(() -> run.markSucceeded("fraud", Map.of()))
                .isInstanceOf(IllegalTransitionException.class);
        assertThatThrownBy(() -> run.markFailed("fraud", "late failure"))
                .isInstanceOf(IllegalTransitionException.class);

        // reserve still needs stock: a double decrement would have made it READY.
        assertThat(run.taskState("reserve")).isEqualTo(PENDING);
        assertThat(run.snapshot().events()).hasSize(eventsBefore);
    }

    @Test
    void cannotStartTaskWhoseParentsHaveNotSucceeded() {
        WorkflowRun run = start();
        assertThatThrownBy(() -> run.markRunning("reserve")).isInstanceOf(IllegalTransitionException.class);
        assertThatThrownBy(() -> run.markSucceeded("validate", Map.of())).isInstanceOf(IllegalTransitionException.class);
    }

    @Test
    void failFastSkipsUnstartedWorkAndWaitsForInFlightTasks() {
        WorkflowRun run = start();
        succeed(run, "validate");
        run.markRunning("fraud");
        run.markRunning("stock");

        run.markFailed("fraud", "fraud suspected");

        assertThat(run.state()).isEqualTo(RunState.FAILING);
        assertThat(run.taskState("reserve")).isEqualTo(SKIPPED);
        assertThat(run.taskState("invoice")).isEqualTo(SKIPPED);
        assertThat(run.taskState("stock")).isEqualTo(RUNNING);

        // In-flight task may still finish; its success is recorded but releases nothing.
        assertThat(run.markSucceeded("stock", Map.of())).isEmpty();
        assertThat(run.taskState("stock")).isEqualTo(SUCCEEDED);
        assertThat(run.state()).isEqualTo(RunState.FAILED);
        assertThat(run.snapshot().errors()).containsEntry("fraud", "fraud suspected");
    }

    @Test
    void failingRunDispatchesNothingNew() {
        WorkflowRun run = start();
        succeed(run, "validate");
        run.markRunning("fraud");
        run.markRunning("stock");
        run.markFailed("fraud", "boom");

        assertThat(run.readyTasks()).isEmpty();
        assertThatThrownBy(() -> run.markRunning("reserve")).isInstanceOf(IllegalTransitionException.class);
    }

    @Test
    void failureWithNothingInFlightFailsRunImmediately() {
        WorkflowRun run = start();
        run.markRunning("validate");
        run.markFailed("validate", "invalid order");

        assertThat(run.state()).isEqualTo(RunState.FAILED);
        assertThat(run.snapshot().eventsOfType(WorkflowEvent.Type.RUN_FAILING)).isEmpty();
        assertThat(run.snapshot().taskStates().values()).containsOnly(FAILED, SKIPPED);
    }

    @Test
    void eventSequenceIsContiguousFromOne() {
        WorkflowRun run = start();
        succeed(run, "validate");
        List<WorkflowEvent> events = run.snapshot().events();
        for (int i = 0; i < events.size(); i++) {
            assertThat(events.get(i).sequence()).isEqualTo(i + 1L);
        }
        assertThat(events.get(0).type()).isEqualTo(WorkflowEvent.Type.RUN_STARTED);
    }

    @Test
    void restoreDerivesCountersFromStatesAndContinuesEventSequence() {
        WorkflowRun original = start();
        succeed(original, "validate");
        succeed(original, "fraud");
        original.markRunning("stock");
        RunSnapshot persisted = original.snapshot();

        WorkflowRun restored = WorkflowRun.restore("run-1", DAG, Map.of("orderId", "o-1"), CLOCK,
                persisted.state(), persisted.taskStates(), persisted.outputs(), persisted.errors(),
                Map.of("validate", 1, "fraud", 1, "stock", 1), persisted.events().size());

        assertThat(restored.runningCount()).isEqualTo(1);
        assertThat(restored.attempts("stock")).isEqualTo(1);
        assertThat(restored.newEvents()).isEmpty();
        assertThat(restored.markSucceeded("stock", Map.of())).containsExactly("reserve");
        assertThat(restored.newEvents().get(0).sequence()).isEqualTo(persisted.events().size() + 1L);
        assertThat(restored.contextFor("reserve").parentOutputs()).containsKeys("fraud", "stock");
    }

    @Test
    void restoreRejectsTaskSetThatDoesNotMatchDefinition() {
        assertThatThrownBy(() -> WorkflowRun.restore("run-1", DAG, Map.of(), CLOCK, RunState.RUNNING,
                        Map.of("validate", READY), Map.of(), Map.of(), Map.of(), 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void lostAttemptGoesToRetryWaitThenReadyAndCanRunAgain() {
        WorkflowRun run = start();
        run.markRunning("validate");

        run.markAttemptLost("validate", "orchestrator restarted");
        assertThat(run.taskState("validate")).isEqualTo(RETRY_WAIT);
        assertThat(run.runningCount()).isZero();
        assertThat(run.readyTasks()).isEmpty();

        run.markRetryReady("validate");
        assertThat(run.readyTasks()).containsExactly("validate");
        succeed(run, "validate");
        assertThat(run.taskState("fraud")).isEqualTo(READY);
    }

    @Test
    void lostAttemptWhileRunFailingFailsTaskAndFinishesRun() {
        WorkflowRun run = start();
        succeed(run, "validate");
        run.markRunning("fraud");
        run.markRunning("stock");
        run.markFailed("fraud", "boom");
        assertThat(run.state()).isEqualTo(RunState.FAILING);

        run.markAttemptLost("stock", "orchestrator restarted");

        assertThat(run.taskState("stock")).isEqualTo(FAILED);
        assertThat(run.state()).isEqualTo(RunState.FAILED);
    }

    @Test
    void retryWaitTaskIsSkippedByFailFastAndCannotBecomeReady() {
        WorkflowRun run = start();
        succeed(run, "validate");
        run.markRunning("fraud");
        run.markRunning("stock");
        run.markAttemptLost("stock", "lost");
        run.markFailed("fraud", "boom");

        assertThat(run.taskState("stock")).isEqualTo(SKIPPED);
        assertThat(run.state()).isEqualTo(RunState.FAILED);
        assertThatThrownBy(() -> run.markRetryReady("stock")).isInstanceOf(IllegalTransitionException.class);
    }

    // ---- M4: retry policy ----

    /** a -> b, where 'a' allows the given attempts with 100..1000 ms backoff. */
    private static WorkflowRun twoTasks(int maxAttempts) {
        ValidatedDag dag = new DagValidator(Set.of("t")).validate(new WorkflowDefinition("retry", 1, List.of(
                of("a", "t").withRetry(new RetryPolicy(maxAttempts, 100, 1_000)),
                of("b", "t", "a"))));
        return WorkflowRun.start("r", dag, Map.of(), CLOCK).withJitter(() -> 0.5);
    }

    @Test
    void retryableFailureWaitsWithBackoffThenRunsAgain() {
        WorkflowRun run = twoTasks(3);
        run.markRunning("a");
        assertThat(run.markFailed("a", "timeout talking to bank", true)).isTrue();

        assertThat(run.taskState("a")).isEqualTo(RETRY_WAIT);
        assertThat(run.state()).isEqualTo(RunState.RUNNING);
        assertThat(run.retryDelays()).containsEntry("a", 75L); // base 100, equal jitter at u=0.5
        assertThat(run.snapshot().eventsOfType(WorkflowEvent.Type.TASK_ATTEMPT_FAILED)).hasSize(1);
        assertThat(run.snapshot().eventsOfType(WorkflowEvent.Type.TASK_RETRY_SCHEDULED)).hasSize(1);
        assertThat(run.snapshot().errors()).isEmpty();

        run.markRetryReady("a");
        run.markRunning("a");
        assertThat(run.attempts("a")).isEqualTo(2);
        assertThat(run.markSucceeded("a", Map.of())).containsExactly("b");
    }

    @Test
    void permanentFailureIsNotRetriedEvenWithAttemptsLeft() {
        WorkflowRun run = twoTasks(5);
        run.markRunning("a");
        assertThat(run.markFailed("a", "invalid card", false)).isFalse();
        assertThat(run.taskState("a")).isEqualTo(FAILED);
        assertThat(run.state()).isEqualTo(RunState.FAILED);
        assertThat(run.retryDelays()).isEmpty();
    }

    @Test
    void retriesStopWhenAttemptsAreExhaustedAndRunFails() {
        WorkflowRun run = twoTasks(2);
        run.markRunning("a");
        assertThat(run.markFailed("a", "flaky", true)).isTrue();
        run.markRetryReady("a");
        run.markRunning("a");
        assertThat(run.markFailed("a", "flaky again", true)).isFalse();

        assertThat(run.taskState("a")).isEqualTo(FAILED);
        assertThat(run.taskState("b")).isEqualTo(SKIPPED);
        assertThat(run.state()).isEqualTo(RunState.FAILED);
        assertThat(run.snapshot().errors()).containsEntry("a", "flaky again");
    }

    @Test
    void lostAttemptsCountAgainstMaxAttempts() {
        WorkflowRun run = twoTasks(2);
        run.markRunning("a");
        assertThat(run.markAttemptLost("a", "lease expired")).isTrue();
        run.markRetryReady("a");
        run.markRunning("a");
        assertThat(run.markAttemptLost("a", "lease expired")).isFalse();

        assertThat(run.taskState("a")).isEqualTo(FAILED);
        assertThat(run.state()).isEqualTo(RunState.FAILED);
        assertThat(run.snapshot().errors().get("a")).contains("lease expired");
        assertThat(run.snapshot().eventsOfType(WorkflowEvent.Type.TASK_ATTEMPT_LOST)).hasSize(1);
    }

    @Test
    void singleAttemptPolicyNeverRetries() {
        WorkflowRun run = twoTasks(1);
        run.markRunning("a");
        assertThat(run.markFailed("a", "flaky", true)).isFalse();
        assertThat(run.state()).isEqualTo(RunState.FAILED);
    }

    @Test
    void failedReportOnNonRunningTaskChangesNothing() {
        WorkflowRun run = twoTasks(3);
        int before = run.snapshot().events().size();
        assertThatThrownBy(() -> run.markFailed("a", "late", true)).isInstanceOf(IllegalTransitionException.class);
        assertThatThrownBy(() -> run.markAttemptLost("a", "late")).isInstanceOf(IllegalTransitionException.class);
        assertThat(run.snapshot().events()).hasSize(before);
        assertThat(run.attempts("a")).isZero();
    }

    @Test
    void defaultPolicyAppliesWhenTaskDeclaresNone() {
        assertThat(TaskDefinition.of("x", "t").effectiveRetry()).isEqualTo(RetryPolicy.DEFAULT);
        WorkflowRun run = start();
        for (int i = 1; i < RetryPolicy.DEFAULT.maxAttempts(); i++) {
            run.markRunning("validate");
            assertThat(run.markAttemptLost("validate", "lost")).isTrue();
            run.markRetryReady("validate");
        }
        run.markRunning("validate");
        assertThat(run.markAttemptLost("validate", "lost")).isFalse();
    }
}
