package dev.orchestrix.engine.demo;

import static org.assertj.core.api.Assertions.assertThat;

import dev.orchestrix.engine.dag.DagValidator;
import dev.orchestrix.engine.dag.ValidatedDag;
import dev.orchestrix.engine.handler.HandlerRegistry;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.handler.TaskResult;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class BenchmarkHandlersTest {

    @Test
    void sleepDurationsAreDeterministicPerSeedAndWithinBounds() {
        Map<String, Object> input = Map.of("seed", 42, "index", 7, "sleepMeanMs", 40);
        Set<Long> distinct = new HashSet<>();
        for (int i = 0; i < 200; i++) {
            long ms = BenchmarkHandlers.sleepMs(input, "b" + i);
            assertThat(ms).isBetween(20L, 60L);
            assertThat(BenchmarkHandlers.sleepMs(input, "b" + i)).isEqualTo(ms);
            distinct.add(ms);
        }
        assertThat(distinct.size()).as("durations vary across tasks").isGreaterThan(10);
        assertThat(BenchmarkHandlers.sleepMs(Map.of("seed", 43, "index", 7, "sleepMeanMs", 40), "b0"))
                .as("another seed gives another draw (for this task)").isNotEqualTo(BenchmarkHandlers.sleepMs(input, "b0"));
        assertThat(BenchmarkHandlers.sleepMs(Map.of("sleepMeanMs", 1_000_000), "x")).isLessThanOrEqualTo(1500L);
        assertThat(BenchmarkHandlers.sleepMs(Map.of(), "x")).isZero();
    }

    @Test
    void fanOutIsAValidDagAndHandlersAreBounded() throws Exception {
        HandlerRegistry registry = HandlerRegistry.of(BenchmarkHandlers.handlers());
        ValidatedDag dag = new DagValidator(registry.types()).validate(BenchmarkHandlers.fanOut("bench-noop-fan8", "bench_noop", 8));
        assertThat(dag.taskIds()).hasSize(10);
        assertThat(dag.parentsOf("join")).hasSize(8);

        TaskContext cpu = new TaskContext("run", "b1", "bench_cpu", Map.of("cpuIterations", 10_000_000), Map.of());
        TaskResult result = registry.handlerFor("bench_cpu").execute(cpu);
        assertThat(((TaskResult.Success) result).output()).containsEntry("iterations", BenchmarkHandlers.MAX_CPU_ITERATIONS);
    }
}
