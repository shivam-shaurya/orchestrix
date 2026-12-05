package dev.orchestrix.orchestrator.support;

import dev.orchestrix.engine.handler.HandlerRegistry;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.handler.TaskHandler;
import dev.orchestrix.engine.handler.TaskResult;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Deterministic handlers for in-JVM test workers. */
public final class TestHandlers {

    public static final List<String> TYPES = List.of("noop", "echo", "fail", "slow");
    /** Times a "slow" handler was interrupted. */
    public static final AtomicInteger SLOW_INTERRUPTED = new AtomicInteger();
    /** Executions per {@code runId:taskId}. */
    public static final Map<String, AtomicInteger> EXECUTIONS = new ConcurrentHashMap<>();

    private TestHandlers() {}

    public static int executions(Object runId, String taskId) {
        AtomicInteger n = EXECUTIONS.get(runId + ":" + taskId);
        return n == null ? 0 : n.get();
    }

    public static HandlerRegistry registry() {
        return HandlerRegistry.of(
                handler("noop", ctx -> TaskResult.success(Map.of("task", ctx.taskId()))),
                handler("echo", ctx -> TaskResult.success(Map.of(
                        "input", ctx.runInput(),
                        "parents", List.copyOf(ctx.parentOutputs().keySet())))),
                handler("fail", ctx -> TaskResult.failure("simulated failure")),
                handler("slow", ctx -> {
                    try {
                        Thread.sleep(20_000);
                    } catch (InterruptedException e) {
                        SLOW_INTERRUPTED.incrementAndGet();
                        throw e;
                    }
                    return TaskResult.success(Map.of());
                }));
    }

    private interface Body {
        TaskResult run(TaskContext context) throws Exception;
    }

    private static TaskHandler handler(String type, Body body) {
        return new TaskHandler() {
            @Override
            public String type() {
                return type;
            }

            @Override
            public TaskResult execute(TaskContext context) throws Exception {
                EXECUTIONS.computeIfAbsent(context.idempotencyKey(), k -> new AtomicInteger()).incrementAndGet();
                return body.run(context);
            }
        };
    }
}
