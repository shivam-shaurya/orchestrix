package dev.orchestrix.engine.run;

import java.time.Instant;

/**
 * An entry in a run's history. {@code sequence} is strictly increasing within one run and starts
 * at 1; it is the ordering contract later used for durable events and SSE cursors.
 */
public record WorkflowEvent(long sequence, Instant at, Type type, String taskId, String detail) {

    public enum Type {
        RUN_STARTED,
        TASK_READY,
        TASK_STARTED,
        TASK_SUCCEEDED,
        TASK_FAILED,
        TASK_SKIPPED,
        /** The attempt's executor stopped renewing its lease, or the attempt exceeded its timeout. */
        TASK_ATTEMPT_LOST,
        /** An attempt reported a failure that the retry policy will retry. */
        TASK_ATTEMPT_FAILED,
        /** The task waits in RETRY_WAIT; detail carries the backoff delay. */
        TASK_RETRY_SCHEDULED,
        /** A report from a fenced-out or non-owning attempt was refused (orchestrator-recorded). */
        REPORT_REJECTED,
        RUN_FAILING,
        RUN_SUCCEEDED,
        RUN_FAILED
    }
}
