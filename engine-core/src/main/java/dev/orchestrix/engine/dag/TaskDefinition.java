package dev.orchestrix.engine.dag;

import java.util.List;
import java.util.Objects;

/**
 * One node of a workflow definition: a logical task identified by {@code id}, executed by the
 * handler registered for {@code type}, and eligible only after every task in {@code dependsOn}
 * has succeeded.
 *
 * <p>{@code timeoutMs} bounds one attempt (null means {@link #DEFAULT_TIMEOUT_MS}); {@code retry}
 * bounds how many attempts are made (null means {@link RetryPolicy#DEFAULT}).
 *
 * <p>This record performs only null-safety and defensive copying. Graph-level rules (unique ids,
 * known references, no cycles, known types, sane limits) are enforced by {@link DagValidator}, so
 * that all problems in a definition can be reported together instead of failing on the first one.
 */
public record TaskDefinition(String id, String type, List<String> dependsOn, Long timeoutMs, RetryPolicy retry) {

    public static final long DEFAULT_TIMEOUT_MS = 60_000;
    public static final long MIN_TIMEOUT_MS = 100;
    public static final long MAX_TIMEOUT_MS = 3_600_000;

    public TaskDefinition {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(type, "type");
        dependsOn = dependsOn == null ? List.of() : List.copyOf(dependsOn);
    }

    public TaskDefinition(String id, String type, List<String> dependsOn) {
        this(id, type, dependsOn, null, null);
    }

    public static TaskDefinition of(String id, String type, String... dependsOn) {
        return new TaskDefinition(id, type, List.of(dependsOn));
    }

    public long effectiveTimeoutMs() {
        return timeoutMs == null ? DEFAULT_TIMEOUT_MS : timeoutMs;
    }

    public RetryPolicy effectiveRetry() {
        return retry == null ? RetryPolicy.DEFAULT : retry;
    }

    public TaskDefinition withRetry(RetryPolicy policy) {
        return new TaskDefinition(id, type, dependsOn, timeoutMs, policy);
    }

    public TaskDefinition withTimeoutMs(Long timeout) {
        return new TaskDefinition(id, type, dependsOn, timeout, retry);
    }
}
