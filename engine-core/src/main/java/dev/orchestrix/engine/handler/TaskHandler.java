package dev.orchestrix.engine.handler;

/**
 * Code registered for one task type. Workflows can only reference registered types: there is no
 * way to execute arbitrary code or commands supplied in a workflow definition.
 *
 * <p>Handlers run outside any engine lock or transaction and may be executed concurrently for
 * different tasks, so implementations must be thread-safe. Once retries and leases exist (M4) a
 * handler may also run more than once for the same logical task; handlers with side effects must
 * then use {@link TaskContext#idempotencyKey()}.
 */
public interface TaskHandler {

    /** The task type this handler serves, e.g. {@code validate_order}. */
    String type();

    /**
     * Executes one attempt. Returning {@link TaskResult.Failure} or throwing any exception marks the
     * attempt failed.
     */
    TaskResult execute(TaskContext context) throws Exception;
}
