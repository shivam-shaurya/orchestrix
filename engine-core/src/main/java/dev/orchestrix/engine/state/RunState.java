package dev.orchestrix.engine.state;

import java.util.EnumSet;
import java.util.Set;

/**
 * Lifecycle of a workflow run. Legal transitions:
 *
 * <pre>
 *   RUNNING -> SUCCEEDED   every task SUCCEEDED
 *   RUNNING -> FAILING     first terminal task failure while other tasks are still in flight
 *   RUNNING -> FAILED      first terminal task failure with nothing else in flight
 *   FAILING -> FAILED      last in-flight task finished
 * </pre>
 *
 * While FAILING, no new task is dispatched and no retry is scheduled; in-flight attempts may finish.
 * Side effects of already-executed tasks are not rolled back.
 */
public enum RunState {
    RUNNING,
    FAILING,
    SUCCEEDED,
    FAILED;

    private Set<RunState> next;

    static {
        RUNNING.next = EnumSet.of(SUCCEEDED, FAILING, FAILED);
        FAILING.next = EnumSet.of(FAILED);
        SUCCEEDED.next = EnumSet.noneOf(RunState.class);
        FAILED.next = EnumSet.noneOf(RunState.class);
    }

    public boolean canTransitionTo(RunState target) {
        return next.contains(target);
    }

    public boolean isTerminal() {
        return next.isEmpty();
    }

    public RunState transitionTo(RunState target, String runId) {
        if (!canTransitionTo(target)) {
            throw new IllegalTransitionException("run " + runId + ": " + this + " -> " + target + " is not allowed");
        }
        return target;
    }
}
