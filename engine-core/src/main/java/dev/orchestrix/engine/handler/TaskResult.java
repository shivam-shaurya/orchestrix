package dev.orchestrix.engine.handler;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** Outcome of one handler attempt. */
public sealed interface TaskResult {

    static TaskResult success(Map<String, Object> output) {
        return new Success(output);
    }

    /** A permanent failure: the task is not retried. */
    static TaskResult failure(String message) {
        return new Failure(message, false);
    }

    /** A transient failure: the task is retried while its retry policy allows. */
    static TaskResult retryableFailure(String message) {
        return new Failure(message, true);
    }

    /** Output is made available to child tasks via {@link TaskContext#parentOutputs()}. */
    record Success(Map<String, Object> output) implements TaskResult {
        public Success {
            output = output == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(output));
        }
    }

    /**
     * A failed attempt. {@code retryable} distinguishes transient failures (worth another attempt,
     * for example a dependency timing out) from permanent ones (for example invalid input), which
     * fail the task immediately whatever its retry policy.
     */
    record Failure(String message, boolean retryable) implements TaskResult {
        public Failure {
            Objects.requireNonNull(message, "message");
        }

        public Failure(String message) {
            this(message, false);
        }
    }
}
