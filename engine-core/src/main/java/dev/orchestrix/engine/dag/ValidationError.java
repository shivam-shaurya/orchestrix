package dev.orchestrix.engine.dag;

/**
 * A single reason a workflow definition was rejected. {@code taskId} is null for definition-level
 * problems (for example an empty task list).
 */
public record ValidationError(Code code, String taskId, String message) {

    public enum Code {
        INVALID_NAME,
        INVALID_VERSION,
        EMPTY_WORKFLOW,
        TOO_MANY_TASKS,
        INVALID_TASK_ID,
        DUPLICATE_TASK_ID,
        UNKNOWN_TASK_TYPE,
        UNKNOWN_DEPENDENCY,
        SELF_DEPENDENCY,
        DUPLICATE_DEPENDENCY,
        INVALID_TIMEOUT,
        INVALID_RETRY_POLICY,
        CYCLE
    }

    @Override
    public String toString() {
        return code + (taskId == null ? "" : "[" + taskId + "]") + ": " + message;
    }
}
