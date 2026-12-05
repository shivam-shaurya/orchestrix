package dev.orchestrix.engine.demo;

import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.handler.TaskHandler;
import dev.orchestrix.engine.handler.TaskResult;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;

/**
 * Synthetic, bounded handlers for benchmarks. They separate scheduler overhead from task work:
 * <ul>
 *   <li>{@code bench_noop}: returns immediately (measures pure orchestration cost);</li>
 *   <li>{@code bench_sleep}: sleeps for a duration drawn uniformly from [mean/2, 3·mean/2], where the
 *       mean is the run input's {@code sleepMeanMs} (0–1000). The draw is deterministic in
 *       ({@code seed}, {@code index}, task id), so a workload with a given seed has the same task durations
 *       on every execution, including the sequential baseline;</li>
 *   <li>{@code bench_cpu}: computes {@code cpuIterations} (0–200000) chained SHA-256 hashes.</li>
 * </ul>
 * Nothing here performs I/O beyond sleeping; inputs are clamped.
 */
public final class BenchmarkHandlers {

    public static final String NOOP = "bench_noop";
    public static final String SLEEP = "bench_sleep";
    public static final String CPU = "bench_cpu";
    public static final int MAX_SLEEP_MEAN_MS = 1000;
    public static final int MAX_CPU_ITERATIONS = 200_000;

    private BenchmarkHandlers() {}

    public static List<TaskHandler> handlers() {
        return List.of(
                handler(NOOP, ctx -> TaskResult.success(Map.of("synthetic", true))),
                handler(SLEEP, ctx -> {
                    long ms = sleepMs(ctx.runInput(), ctx.taskId());
                    Thread.sleep(ms);
                    return TaskResult.success(Map.of("sleptMs", ms, "synthetic", true));
                }),
                handler(CPU, ctx -> {
                    int iterations = clamp(number(ctx.runInput().get("cpuIterations"), 0), 0, MAX_CPU_ITERATIONS);
                    MessageDigest sha = MessageDigest.getInstance("SHA-256");
                    byte[] value = ctx.taskId().getBytes(StandardCharsets.UTF_8);
                    for (int i = 0; i < iterations; i++) {
                        value = sha.digest(value);
                    }
                    return TaskResult.success(Map.of("digest", HexFormat.of().formatHex(value, 0, 8), "iterations", iterations,
                            "synthetic", true));
                }));
    }

    /** The {@code bench_sleep} duration for {@code taskId} in a run with this input. */
    public static long sleepMs(Map<String, Object> runInput, String taskId) {
        int mean = clamp(number(runInput.get("sleepMeanMs"), 0), 0, MAX_SLEEP_MEAN_MS);
        if (mean == 0) {
            return 0;
        }
        long seed = number(runInput.get("seed"), 0L);
        long index = number(runInput.get("index"), 0L);
        SplittableRandom random = new SplittableRandom(seed * 0x9E3779B97F4A7C15L + index * 1_000_003L + taskId.hashCode());
        return random.nextLong(mean / 2, mean + mean / 2 + 1);
    }

    /**
     * A fan-out/fan-in DAG: {@code start} → {@code width} parallel tasks → {@code join}, every task
     * of type {@code type}.
     */
    public static WorkflowDefinition fanOut(String name, String type, int width) {
        List<TaskDefinition> tasks = new ArrayList<>();
        tasks.add(TaskDefinition.of("start", type));
        String[] branches = new String[width];
        for (int i = 0; i < width; i++) {
            branches[i] = "b" + i;
            tasks.add(TaskDefinition.of(branches[i], type, "start"));
        }
        tasks.add(TaskDefinition.of("join", type, branches));
        return new WorkflowDefinition(name, 1, tasks);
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
                return body.run(context);
            }
        };
    }

    private static int number(Object value, int fallback) {
        return value instanceof Number n ? n.intValue() : fallback;
    }

    private static long number(Object value, long fallback) {
        return value instanceof Number n ? n.longValue() : fallback;
    }

    private static int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }
}
