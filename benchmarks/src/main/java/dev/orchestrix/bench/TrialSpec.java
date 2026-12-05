package dev.orchestrix.bench;

import java.util.List;
import java.util.Map;

/**
 * One benchmark trial.
 *
 * @param workload {@code noop-fan8}, {@code sleep-fan8}, {@code cpu-fan8}, {@code noop-fan100} or
 *     {@code order-fulfillment}
 * @param runs measured runs; for a ramp, ignored (the ramp decides)
 * @param warmupRuns runs executed and discarded before measuring
 * @param input extra run input (for example {@code sleepMeanMs}, {@code cpuIterations})
 * @param ramp open-loop arrival steps; empty means all measured runs are submitted at once (burst)
 * @param fault fault injected during the measured window
 * @param faultAfterMs delay from the start of the measured window to the fault
 * @param lease orchestrator lease duration (Spring duration syntax)
 * @param profile record a JFR profile of the orchestrator
 */
record TrialSpec(
        String scenario,
        String config,
        int trial,
        int workers,
        int concurrency,
        String workload,
        int runs,
        int warmupRuns,
        Map<String, Object> input,
        List<RampStep> ramp,
        Fault fault,
        long faultAfterMs,
        String lease,
        boolean profile) {

    enum Fault { NONE, KILL_WORKER, KILL_ORCHESTRATOR }

    record RampStep(double runsPerSecond, int seconds) {}

    String id() {
        return scenario + "-" + config + "-t" + trial;
    }

    int tasksPerRun() {
        return switch (workload) {
            case "noop-fan8", "sleep-fan8", "cpu-fan8" -> 10;
            case "noop-fan100" -> 102;
            case "order-fulfillment" -> 7;
            default -> throw new IllegalArgumentException(workload);
        };
    }
}
