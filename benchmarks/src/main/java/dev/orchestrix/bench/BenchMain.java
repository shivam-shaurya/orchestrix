package dev.orchestrix.bench;

import dev.orchestrix.bench.TrialSpec.Fault;
import dev.orchestrix.bench.TrialSpec.RampStep;
import dev.orchestrix.engine.dag.DagValidator;
import dev.orchestrix.engine.dag.ValidatedDag;
import dev.orchestrix.engine.demo.BenchmarkHandlers;
import dev.orchestrix.engine.handler.HandlerRegistry;
import dev.orchestrix.engine.local.LocalExecutor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import tools.jackson.databind.json.JsonMapper;

/**
 * Benchmark entry point. {@code --suite full|quick}, {@code --scenarios a,b} (default all),
 * {@code --out dir}, {@code --seed n}. Writes {@code <out>/<timestamp>-<suite>/}: environment,
 * one JSON (+ CSVs) per trial, logs, profiles and {@code summary.md}.
 */
public final class BenchMain {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    static final List<String> SCENARIOS = List.of("scaling-noop", "scaling-sleep", "scaling-cpu", "business", "contention", "ramp",
            "worker-crash", "orchestrator-crash", "profile");

    private BenchMain() {}

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = new LinkedHashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            opts.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        }
        String suite = opts.getOrDefault("suite", "quick");
        long seed = Long.parseLong(opts.getOrDefault("seed", "20261205"));
        Set<String> selected = opts.containsKey("scenarios") ? Set.of(opts.get("scenarios").split(",")) : Set.copyOf(SCENARIOS);
        String stamp = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC).format(Instant.now());
        Path out = Path.of(opts.getOrDefault("out", "benchmarks/results")).resolve(stamp + "-" + suite + (BenchCluster.DURABLE ? "-durable" : ""));
        Files.createDirectories(out);

        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("suite", suite);
        meta.put("seed", seed);
        meta.put("durablePostgres", BenchCluster.DURABLE);
        meta.put("scenarios", SCENARIOS.stream().filter(selected::contains).toList());
        meta.put("startedAt", Instant.now().toString());
        meta.put("environment", Environment.capture());
        TrialRunner.log("results in " + out);
        meta.put("sleepPrevention", preventHostSleep());

        TrialRunner runner = new TrialRunner(out, seed);
        List<Map<String, Object>> results = new ArrayList<>();
        boolean quick = suite.equals("quick");
        for (String scenario : SCENARIOS) {
            if (!selected.contains(scenario)) {
                continue;
            }
            for (TrialSpec spec : specs(scenario, quick)) {
                results.add(runner.run(spec));
                if (results.size() == 1) {
                    meta.put("postgres", BenchCluster.serverSettings());
                }
            }
            if (scenario.equals("scaling-sleep") || scenario.equals("scaling-cpu")) {
                results.add(sequentialBaseline(out, scenario, quick ? 20 : 100, seed));
            }
        }
        meta.put("finishedAt", Instant.now().toString());
        meta.put("invariantsChecked", Invariants.count());
        JSON.writerWithDefaultPrettyPrinter().writeValue(out.resolve("environment.json").toFile(), meta);
        Files.writeString(out.resolve("summary.md"), Report.markdown(meta, results));
        long failed = results.stream().filter(r -> r.containsKey("error") || Boolean.TRUE.equals(r.get("timedOut"))
                || r.get("invariantViolations") instanceof Map<?, ?> v && !v.isEmpty()).count();
        long suspended = results.stream()
                .filter(r -> r.get("hostSuspendedMs") instanceof Number n && n.longValue() > Report.SUSPENDED_THRESHOLD_MS).count();
        TrialRunner.log("done: " + results.size() + " trials, " + failed + " failed or with violations, " + suspended
                + " with host suspension; summary " + out.resolve("summary.md"));
        System.exit(0);
    }

    /**
     * A sleeping host freezes every process while the wall clock runs on, which turns a trial's
     * timings into garbage (observed in the first full run). On macOS, hold an idle-sleep assertion
     * for the life of this JVM; elsewhere, report that nothing was done.
     */
    private static String preventHostSleep() {
        if (!System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).contains("mac")) {
            return "none (not macOS)";
        }
        try {
            new ProcessBuilder("caffeinate", "-i", "-w", Long.toString(ProcessHandle.current().pid()))
                    .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
            return "caffeinate -i";
        } catch (java.io.IOException e) {
            TrialRunner.log("WARNING: could not start caffeinate (" + e.getMessage() + "); host sleep may corrupt trials");
            return "none (caffeinate failed)";
        }
    }

    static List<TrialSpec> specs(String scenario, boolean quick) {
        int trials = quick ? 1 : 3;
        List<TrialSpec> specs = new ArrayList<>();
        switch (scenario) {
            case "scaling-noop" -> {
                for (int w : quick ? new int[] {1} : new int[] {1, 2, 4}) {
                    for (int t = 1; t <= trials; t++) {
                        specs.add(burst(scenario, "w" + w + "c4", t, w, 4, "noop-fan8", quick ? 20 : 300, quick ? 0 : 30, Map.of()));
                    }
                }
            }
            case "scaling-sleep" -> {
                int[][] configs = quick ? new int[][] {{1, 4}} : new int[][] {{1, 1}, {1, 4}, {2, 4}, {4, 4}};
                for (int[] c : configs) {
                    for (int t = 1; t <= trials; t++) {
                        specs.add(burst(scenario, "w" + c[0] + "c" + c[1], t, c[0], c[1], "sleep-fan8", quick ? 20 : 100, quick ? 0 : 10,
                                Map.of("sleepMeanMs", 20)));
                    }
                }
            }
            case "scaling-cpu" -> {
                for (int w : quick ? new int[] {1} : new int[] {1, 2, 4}) {
                    for (int t = 1; t <= trials; t++) {
                        specs.add(burst(scenario, "w" + w + "c4", t, w, 4, "cpu-fan8", quick ? 20 : 100, quick ? 0 : 10,
                                Map.of("cpuIterations", 20_000)));
                    }
                }
            }
            case "business" -> {
                for (int t = 1; t <= trials; t++) {
                    specs.add(burst(scenario, "w4c4", t, 4, 4, "order-fulfillment", quick ? 20 : 100, quick ? 0 : 10, Map.of()));
                }
            }
            case "contention" -> {
                for (int t = 1; t <= trials; t++) {
                    specs.add(burst(scenario, "wide-fan100", t, 4, 8, "noop-fan100", quick ? 2 : 10, quick ? 0 : 2, Map.of()));
                    specs.add(burst(scenario, "narrow-fan8", t, 4, 8, "noop-fan8", quick ? 20 : 100, quick ? 0 : 10, Map.of()));
                }
            }
            case "ramp" -> {
                List<RampStep> ramp = quick
                        ? List.of(new RampStep(5, 2), new RampStep(10, 2))
                        : List.of(new RampStep(5, 15), new RampStep(10, 15), new RampStep(20, 15), new RampStep(40, 15));
                for (int t = 1; t <= (quick ? 1 : 2); t++) {
                    specs.add(new TrialSpec(scenario, "w4c4", t, 4, 4, "sleep-fan8", 0, quick ? 0 : 10, Map.of("sleepMeanMs", 10), ramp,
                            Fault.NONE, 0, "15s", false));
                }
            }
            case "worker-crash" -> {
                for (String lease : quick ? List.of("3s") : List.of("15s", "5s")) {
                    for (int t = 1; t <= trials; t++) {
                        specs.add(new TrialSpec(scenario, "lease" + lease, t, 4, 4, "order-fulfillment", quick ? 30 : 200, quick ? 0 : 10,
                                Map.of(), List.of(), Fault.KILL_WORKER, 1500, lease, false));
                    }
                }
            }
            case "orchestrator-crash" -> {
                for (int t = 1; t <= trials; t++) {
                    specs.add(new TrialSpec(scenario, "lease15s", t, 4, 4, "order-fulfillment", quick ? 30 : 200, quick ? 0 : 10,
                            Map.of(), List.of(), Fault.KILL_ORCHESTRATOR, 1500, "15s", false));
                }
            }
            case "profile" -> specs.add(new TrialSpec(scenario, "w4c4", 1, 4, 4, "noop-fan8", quick ? 50 : 300, quick ? 0 : 30, Map.of(),
                    List.of(), Fault.NONE, 0, "15s", true));
            default -> throw new IllegalArgumentException("unknown scenario " + scenario + "; known: " + SCENARIOS);
        }
        return specs;
    }

    private static TrialSpec burst(String scenario, String config, int trial, int workers, int concurrency, String workload, int runs,
            int warmup, Map<String, Object> input) {
        return new TrialSpec(scenario, config, trial, workers, concurrency, workload, runs, warmup, input, List.of(), Fault.NONE, 0,
                "15s", false);
    }

    /**
     * The same workload executed in one JVM by the M1 {@link LocalExecutor} with one slot: no
     * database, no network, strictly sequential. The lower bound for one-at-a-time execution.
     */
    static Map<String, Object> sequentialBaseline(Path out, String scenario, int runs, long seed) throws Exception {
        boolean sleep = scenario.equals("scaling-sleep");
        String type = sleep ? BenchmarkHandlers.SLEEP : BenchmarkHandlers.CPU;
        TrialRunner.log("sequential in-process baseline for " + scenario + " (" + runs + " runs)");
        HandlerRegistry registry = HandlerRegistry.of(BenchmarkHandlers.handlers());
        ValidatedDag dag = new DagValidator(registry.types()).validate(BenchmarkHandlers.fanOut("seq", type, 8));
        long plannedSleepMs = 0;
        long start = System.nanoTime();
        try (LocalExecutor executor = new LocalExecutor(registry, 1)) {
            for (int i = 0; i < runs; i++) {
                Map<String, Object> input = sleep ? Map.of("seed", seed, "index", i, "sleepMeanMs", 20)
                        : Map.of("seed", seed, "index", i, "cpuIterations", 20_000);
                if (sleep) {
                    for (String task : dag.taskIds()) {
                        plannedSleepMs += BenchmarkHandlers.sleepMs(input, task);
                    }
                }
                executor.execute("seq-" + i, dag, input);
            }
        }
        double wallMs = TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start) / 1000.0;
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("id", scenario + "-sequential-inprocess");
        r.put("spec", Map.of("scenario", scenario, "config", "sequential-inprocess", "trial", 1, "runs", runs));
        r.put("runs", runs);
        r.put("tasks", runs * 10L);
        r.put("windowMs", Stats.round(wallMs));
        r.put("tasksPerSecond", Stats.round(runs * 10L / (wallMs / 1000.0)));
        r.put("runsPerSecond", Stats.round(runs / (wallMs / 1000.0)));
        if (sleep) {
            r.put("plannedSleepMs", plannedSleepMs);
        }
        r.put("invariantViolations", Map.of());
        Files.createDirectories(out.resolve("trials"));
        JSON.writerWithDefaultPrettyPrinter().writeValue(out.resolve("trials").resolve(r.get("id") + ".json").toFile(), r);
        TrialRunner.log("  sequential: " + r.get("tasksPerSecond") + " tasks/s over " + r.get("windowMs") + " ms"
                + (sleep ? " (planned sleep " + plannedSleepMs + " ms)" : ""));
        return r;
    }
}
