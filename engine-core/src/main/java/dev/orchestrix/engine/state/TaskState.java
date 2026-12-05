package dev.orchestrix.engine.state;

import java.util.EnumSet;
import java.util.Set;

/**
 * Lifecycle of one logical task within a run. Legal transitions:
 *
 * <pre>
 *   PENDING    -> READY       all parents succeeded
 *   PENDING    -> SKIPPED     run began failing before the task became eligible
 *   READY      -> RUNNING     an attempt was claimed / dispatched
 *   READY      -> SKIPPED     run began failing before dispatch
 *   RUNNING    -> SUCCEEDED   current attempt succeeded
 *   RUNNING    -> RETRY_WAIT  transient failure or expired lease with attempts remaining (used from M4)
 *   RUNNING    -> FAILED      permanent failure, exhausted retries, or transient failure while run is failing
 *   RETRY_WAIT -> READY       backoff elapsed
 *   RETRY_WAIT -> SKIPPED     run began failing during backoff
 * </pre>
 *
 * SUCCEEDED, FAILED and SKIPPED are terminal: in v1 nothing leaves them. The task state is distinct
 * from the state of an individual attempt, which is introduced with durable attempts in M2/M4.
 */
public enum TaskState {
    PENDING,
    READY,
    RUNNING,
    RETRY_WAIT,
    SUCCEEDED,
    FAILED,
    SKIPPED;

    private Set<TaskState> next;

    static {
        PENDING.next = EnumSet.of(READY, SKIPPED);
        READY.next = EnumSet.of(RUNNING, SKIPPED);
        RUNNING.next = EnumSet.of(SUCCEEDED, RETRY_WAIT, FAILED);
        RETRY_WAIT.next = EnumSet.of(READY, SKIPPED);
        SUCCEEDED.next = EnumSet.noneOf(TaskState.class);
        FAILED.next = EnumSet.noneOf(TaskState.class);
        SKIPPED.next = EnumSet.noneOf(TaskState.class);
    }

    public boolean canTransitionTo(TaskState target) {
        return next.contains(target);
    }

    public boolean isTerminal() {
        return next.isEmpty();
    }

    /** Returns {@code target} if legal, otherwise throws {@link IllegalTransitionException}. */
    public TaskState transitionTo(TaskState target, String taskId) {
        if (!canTransitionTo(target)) {
            throw new IllegalTransitionException("task " + taskId + ": " + this + " -> " + target + " is not allowed");
        }
        return target;
    }
}
