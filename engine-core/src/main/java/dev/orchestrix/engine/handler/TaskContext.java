package dev.orchestrix.engine.handler;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Input given to a handler: the run input plus the outputs of the task's direct parents, keyed by
 * parent task id. This is the deterministic v1 data mapping; there is no expression language.
 */
public record TaskContext(
        String runId,
        String taskId,
        String taskType,
        Map<String, Object> runInput,
        Map<String, Map<String, Object>> parentOutputs) {

    public TaskContext {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(taskId, "taskId");
        Objects.requireNonNull(taskType, "taskType");
        // JSON input may contain null values, which Map.copyOf rejects.
        runInput = Collections.unmodifiableMap(new LinkedHashMap<>(runInput));
        parentOutputs = Collections.unmodifiableMap(new LinkedHashMap<>(parentOutputs));
    }

    /**
     * Stable key for the logical task's side effects: run id + task id, deliberately excluding the
     * attempt number so that retries of the same task share it.
     */
    public String idempotencyKey() {
        return runId + ":" + taskId;
    }
}
