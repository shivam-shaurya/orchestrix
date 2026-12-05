package dev.orchestrix.engine.run;

import dev.orchestrix.engine.dag.RetryPolicy;
import dev.orchestrix.engine.dag.ValidatedDag;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.run.WorkflowEvent.Type;
import dev.orchestrix.engine.state.IllegalTransitionException;
import dev.orchestrix.engine.state.RunState;
import dev.orchestrix.engine.state.TaskState;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;

/**
 * In-memory aggregate holding the authoritative state of one run: task states, remaining-parent
 * counters, outputs and the ordered event history. Every mutation goes through the task and run
 * state machines, and each public method either applies all of its changes or throws before
 * changing anything.
 *
 * <p><b>Concurrency:</b> not thread-safe by design. Exactly one owner (the local executor's
 * coordinator thread in M1; a database transaction holding the run row lock from M2) may mutate a
 * run. Handlers never touch this object.
 *
 * <p><b>Readiness:</b> each task keeps a counter of parents not yet succeeded, initialised from the
 * DAG edges. A success decrements each child's counter exactly once, which is guaranteed because
 * the success transition is only legal from RUNNING: a duplicate completion is rejected before any
 * counter is touched. A task becomes READY when its counter reaches zero.
 *
 * <p><b>Persistence (M2):</b> a durable store rebuilds the aggregate with {@link #restore} inside a
 * transaction holding the run lock, applies one transition, then writes back the changed task rows
 * and {@link #newEvents()}. Event sequence numbers continue from the stored last sequence.
 *
 * <p><b>Retries (M4):</b> {@link #markRunning} counts attempts. A retryable failure
 * ({@link #markFailed(String, String, boolean)}) or a lost attempt ({@link #markAttemptLost}) moves
 * the task RUNNING -> RETRY_WAIT while the run is RUNNING and the task's {@link RetryPolicy} has
 * attempts left; the backoff delay is exposed through {@link #retryDelays()} for the store to turn
 * into a due time. Otherwise the task fails, triggering fail-fast. A failing run schedules no
 * retries. {@link #markRetryReady} then moves RETRY_WAIT -> READY.
 *
 * <p><b>Fail-fast:</b> the first terminal task failure skips every PENDING, READY and RETRY_WAIT
 * task and moves the run to FAILING (or straight to FAILED when nothing else is RUNNING). Tasks
 * already RUNNING may still finish; their results are recorded but release no children. The run
 * becomes FAILED once no task is RUNNING.
 */
public final class WorkflowRun {

    private final String runId;
    private final ValidatedDag dag;
    private final Map<String, Object> input;
    private final Clock clock;

    private RunState state = RunState.RUNNING;
    private final Map<String, TaskState> taskStates = new LinkedHashMap<>();
    private final Map<String, Integer> remainingParents = new HashMap<>();
    private final Map<String, Map<String, Object>> outputs = new LinkedHashMap<>();
    private final Map<String, String> errors = new LinkedHashMap<>();
    private final Map<String, Integer> attempts = new HashMap<>();
    private final Map<String, Long> retryDelays = new LinkedHashMap<>();
    private DoubleSupplier jitter = () -> ThreadLocalRandom.current().nextDouble();
    private final List<WorkflowEvent> events = new ArrayList<>();
    private final long baseSequence;
    private int running;
    private int succeeded;

    private WorkflowRun(String runId, ValidatedDag dag, Map<String, Object> input, Clock clock, long baseSequence) {
        this.runId = Objects.requireNonNull(runId, "runId");
        this.dag = Objects.requireNonNull(dag, "dag");
        this.input = Collections.unmodifiableMap(new LinkedHashMap<>(input));
        this.clock = Objects.requireNonNull(clock, "clock");
        this.baseSequence = baseSequence;
    }

    /** Creates the run with roots READY and all other tasks PENDING. */
    public static WorkflowRun start(String runId, ValidatedDag dag, Map<String, Object> input, Clock clock) {
        WorkflowRun run = new WorkflowRun(runId, dag, input, clock, 0);
        run.record(Type.RUN_STARTED, null, dag.definition().name() + " v" + dag.definition().version());
        for (String taskId : dag.topologicalOrder()) {
            run.taskStates.put(taskId, TaskState.PENDING);
            run.remainingParents.put(taskId, dag.parentsOf(taskId).size());
        }
        for (String root : dag.roots()) {
            run.setTaskState(root, TaskState.READY);
            run.record(Type.TASK_READY, root, null);
        }
        return run;
    }

    /**
     * Rebuilds a run from persisted state. Remaining-parent counters are derived from the edges and
     * the parents' current states, so they cannot drift from the stored task states.
     *
     * @param attempts attempts started so far per task; missing entries mean zero
     * @param lastEventSequence sequence of the last stored event; new events continue after it
     */
    public static WorkflowRun restore(
            String runId,
            ValidatedDag dag,
            Map<String, Object> input,
            Clock clock,
            RunState state,
            Map<String, TaskState> taskStates,
            Map<String, Map<String, Object>> outputs,
            Map<String, String> errors,
            Map<String, Integer> attempts,
            long lastEventSequence) {
        if (!taskStates.keySet().equals(dag.taskIds())) {
            throw new IllegalArgumentException("persisted tasks " + taskStates.keySet()
                    + " do not match definition tasks " + dag.taskIds());
        }
        WorkflowRun run = new WorkflowRun(runId, dag, input, clock, lastEventSequence);
        run.state = Objects.requireNonNull(state, "state");
        for (String taskId : dag.topologicalOrder()) {
            TaskState taskState = taskStates.get(taskId);
            run.taskStates.put(taskId, taskState);
            if (taskState == TaskState.RUNNING) {
                run.running++;
            } else if (taskState == TaskState.SUCCEEDED) {
                run.succeeded++;
            }
            int remaining = 0;
            for (String parent : dag.parentsOf(taskId)) {
                if (taskStates.get(parent) != TaskState.SUCCEEDED) {
                    remaining++;
                }
            }
            run.remainingParents.put(taskId, remaining);
        }
        run.outputs.putAll(outputs);
        run.errors.putAll(errors);
        run.attempts.putAll(attempts);
        return run;
    }

    public String runId() {
        return runId;
    }

    public RunState state() {
        return state;
    }

    public TaskState taskState(String taskId) {
        TaskState taskState = taskStates.get(taskId);
        if (taskState == null) {
            throw new IllegalArgumentException("Unknown task: " + taskId);
        }
        return taskState;
    }

    /** Replaces the jitter source (values in [0, 1)); for deterministic tests. Returns this. */
    public WorkflowRun withJitter(DoubleSupplier source) {
        this.jitter = Objects.requireNonNull(source, "source");
        return this;
    }

    /** Attempts started for a task (0 before its first {@link #markRunning}). */
    public int attempts(String taskId) {
        taskState(taskId);
        return attempts.getOrDefault(taskId, 0);
    }

    /**
     * Backoff delays (ms) for tasks this instance moved to RETRY_WAIT, keyed by task id. The store
     * persists each as the task's next due time.
     */
    public Map<String, Long> retryDelays() {
        return Collections.unmodifiableMap(retryDelays);
    }

    public int runningCount() {
        return running;
    }

    public ValidatedDag dag() {
        return dag;
    }

    /** Sequence number of the most recent event (stored or new); 0 if none. */
    public long lastSequence() {
        return baseSequence + events.size();
    }

    /** Events recorded by this instance: all events after {@link #start}, only new ones after {@link #restore}. */
    public List<WorkflowEvent> newEvents() {
        return List.copyOf(events);
    }

    /** Builds the handler input for a task: run input plus direct-parent outputs. */
    public TaskContext contextFor(String taskId) {
        Map<String, Map<String, Object>> parentOutputs = new LinkedHashMap<>();
        for (String parent : dag.parentsOf(taskId)) {
            parentOutputs.put(parent, outputs.get(parent));
        }
        return new TaskContext(runId, taskId, dag.task(taskId).type(), input, parentOutputs);
    }

    /** READY tasks in topological order. */
    public List<String> readyTasks() {
        return taskStates.entrySet().stream()
                .filter(e -> e.getValue() == TaskState.READY)
                .map(Map.Entry::getKey)
                .toList();
    }

    /** READY -> RUNNING. Rejected unless the run is RUNNING: a failing run dispatches nothing new. */
    public TaskContext markRunning(String taskId) {
        TaskState current = taskState(taskId);
        if (state != RunState.RUNNING) {
            throw new IllegalTransitionException("run " + runId + " is " + state + "; task " + taskId + " cannot start");
        }
        setTaskState(taskId, current.transitionTo(TaskState.RUNNING, taskId));
        running++;
        int attempt = attempts.merge(taskId, 1, Integer::sum);
        record(Type.TASK_STARTED, taskId, "attempt " + attempt);
        return contextFor(taskId);
    }

    /**
     * RUNNING -> SUCCEEDED. Returns the children that became READY as a result (empty while the run
     * is failing, because those children were already skipped).
     */
    public List<String> markSucceeded(String taskId, Map<String, Object> output) {
        TaskState current = taskState(taskId);
        setTaskState(taskId, current.transitionTo(TaskState.SUCCEEDED, taskId));
        running--;
        succeeded++;
        outputs.put(taskId, Collections.unmodifiableMap(new LinkedHashMap<>(output)));
        record(Type.TASK_SUCCEEDED, taskId, null);

        List<String> released = new ArrayList<>();
        if (state == RunState.RUNNING) {
            for (String child : dag.childrenOf(taskId)) {
                int remaining = remainingParents.merge(child, -1, Integer::sum);
                if (remaining == 0) {
                    setTaskState(child, taskState(child).transitionTo(TaskState.READY, child));
                    record(Type.TASK_READY, child, null);
                    released.add(child);
                }
            }
            if (succeeded == taskStates.size()) {
                transitionRun(RunState.SUCCEEDED, Type.RUN_SUCCEEDED, null);
            }
        } else if (state == RunState.FAILING && running == 0) {
            transitionRun(RunState.FAILED, Type.RUN_FAILED, null);
        }
        return List.copyOf(released);
    }

    /** A permanent failure: RUNNING -> FAILED, triggering fail-fast on the first failure. */
    public void markFailed(String taskId, String error) {
        markFailed(taskId, error, false);
    }

    /**
     * A failed attempt. If {@code retryable}, the run is RUNNING and the retry policy has attempts
     * left, the task moves to RETRY_WAIT (returns true). Otherwise it fails (returns false).
     */
    public boolean markFailed(String taskId, String error, boolean retryable) {
        TaskState current = taskState(taskId);
        current.transitionTo(TaskState.FAILED, taskId); // validates RUNNING before any change
        if (retryable && scheduleRetry(taskId, Type.TASK_ATTEMPT_FAILED, error)) {
            return true;
        }
        fail(taskId, error, error);
        return false;
    }

    private void fail(String taskId, String error, String eventDetail) {
        TaskState current = taskState(taskId);
        setTaskState(taskId, current.transitionTo(TaskState.FAILED, taskId));
        running--;
        errors.put(taskId, error);
        record(Type.TASK_FAILED, taskId, eventDetail);

        if (state == RunState.RUNNING) {
            for (Map.Entry<String, TaskState> entry : taskStates.entrySet()) {
                TaskState s = entry.getValue();
                if (s == TaskState.PENDING || s == TaskState.READY || s == TaskState.RETRY_WAIT) {
                    entry.setValue(s.transitionTo(TaskState.SKIPPED, entry.getKey()));
                    record(Type.TASK_SKIPPED, entry.getKey(), "fail-fast after " + taskId + " failed");
                }
            }
            if (running > 0) {
                transitionRun(RunState.FAILING, Type.RUN_FAILING, "task " + taskId + " failed");
            } else {
                transitionRun(RunState.FAILED, Type.RUN_FAILED, "task " + taskId + " failed");
            }
        } else if (state == RunState.FAILING && running == 0) {
            transitionRun(RunState.FAILED, Type.RUN_FAILED, null);
        }
    }

    /**
     * The attempt running {@code taskId} was lost: its executor stopped renewing the lease, or it
     * ran past its timeout. Retried like a transient failure while attempts remain and the run is
     * RUNNING; otherwise the task fails. Returns true if a retry was scheduled.
     */
    public boolean markAttemptLost(String taskId, String reason) {
        TaskState current = taskState(taskId);
        current.transitionTo(TaskState.FAILED, taskId); // validates RUNNING before any change
        if (scheduleRetry(taskId, Type.TASK_ATTEMPT_LOST, reason)) {
            return true;
        }
        String why = state == RunState.RUNNING ? "retries exhausted" : "run failing";
        fail(taskId, "attempt lost: " + reason, "attempt lost (" + why + "): " + reason);
        return false;
    }

    /** RUNNING -> RETRY_WAIT if the run is RUNNING and attempts remain; records two events. */
    private boolean scheduleRetry(String taskId, Type attemptEvent, String detail) {
        RetryPolicy policy = dag.task(taskId).effectiveRetry();
        int made = attempts.getOrDefault(taskId, 0);
        if (state != RunState.RUNNING || made >= policy.maxAttempts()) {
            return false;
        }
        setTaskState(taskId, taskState(taskId).transitionTo(TaskState.RETRY_WAIT, taskId));
        running--;
        long delay = policy.backoffMs(Math.max(1, made), nextJitter());
        retryDelays.put(taskId, delay);
        record(attemptEvent, taskId, detail);
        record(Type.TASK_RETRY_SCHEDULED, taskId,
                "attempt " + (made + 1) + " of " + policy.maxAttempts() + " in " + delay + " ms");
        return true;
    }

    private double nextJitter() {
        double u = jitter.getAsDouble();
        return u >= 0 && u < 1 ? u : 0;
    }

    /** RETRY_WAIT -> READY. Only legal while the run is RUNNING (a failing run skipped such tasks). */
    public void markRetryReady(String taskId) {
        TaskState current = taskState(taskId);
        if (state != RunState.RUNNING) {
            throw new IllegalTransitionException("run " + runId + " is " + state + "; task " + taskId + " cannot be retried");
        }
        setTaskState(taskId, current.transitionTo(TaskState.READY, taskId));
        record(Type.TASK_READY, taskId, "retry");
    }

    public RunSnapshot snapshot() {
        return new RunSnapshot(runId, state, taskStates, outputs, errors, events);
    }

    private void setTaskState(String taskId, TaskState next) {
        taskStates.put(taskId, next);
    }

    private void transitionRun(RunState next, Type eventType, String detail) {
        state = state.transitionTo(next, runId);
        record(eventType, null, detail);
    }

    private void record(Type type, String taskId, String detail) {
        events.add(new WorkflowEvent(lastSequence() + 1, clock.instant(), type, taskId, detail));
    }
}
