package dev.orchestrix.worker;

import java.lang.System.Logger.Level;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Deliberate faults for recovery tests and demos. Local faults are read from
 * {@code ORCHESTRIX_WORKER_FAULTS} (comma-separated). Remote demo commands (crash, partition sent by
 * the orchestrator's demo controls) are obeyed only if {@code ORCHESTRIX_WORKER_ACCEPT_DEMO_FAULTS}
 * is {@code true}. Both are off by default; a loud warning is logged when either is on.
 *
 * <ul>
 *   <li>{@code crash-after:<type>}: after a handler of that type succeeds (so its side effect has
 *       happened) and before the result is reported, halt the JVM with exit code 137, as if killed.
 *   <li>{@code stall-before-report:<type>:<ms>}: once, after a handler of that type succeeds, stop
 *       renewing its lease and wait {@code ms} before reporting, as a long GC pause or network
 *       partition would. The report then usually arrives after the attempt was reaped.
 * </ul>
 */
public final class WorkerFaults {

    private static final System.Logger log = System.getLogger(WorkerFaults.class.getName());

    public static final WorkerFaults NONE = new WorkerFaults(Set.of(), Map.of(), false);

    private final Set<String> crashAfter;
    private final Map<String, Long> stallBeforeReport;
    private final boolean acceptRemoteCommands;
    private final AtomicBoolean stallUsed = new AtomicBoolean();

    private WorkerFaults(Set<String> crashAfter, Map<String, Long> stallBeforeReport, boolean acceptRemoteCommands) {
        this.crashAfter = Set.copyOf(crashAfter);
        this.stallBeforeReport = Map.copyOf(stallBeforeReport);
        this.acceptRemoteCommands = acceptRemoteCommands;
    }

    /** Reads {@code ORCHESTRIX_WORKER_FAULTS} and {@code ORCHESTRIX_WORKER_ACCEPT_DEMO_FAULTS}. */
    public static WorkerFaults fromEnvironment(Map<String, String> env) {
        WorkerFaults local = parse(env.get("ORCHESTRIX_WORKER_FAULTS"));
        boolean remote = Boolean.parseBoolean(env.getOrDefault("ORCHESTRIX_WORKER_ACCEPT_DEMO_FAULTS", "false"));
        if (remote) {
            log.log(Level.WARNING, "DEMO FAULT COMMANDS ACCEPTED: the orchestrator may tell this worker to crash or"
                    + " simulate a network partition. Use only for sandbox demo workers.");
        }
        return new WorkerFaults(local.crashAfter, local.stallBeforeReport, remote);
    }

    public boolean acceptsRemoteCommands() {
        return acceptRemoteCommands;
    }

    public static WorkerFaults acceptingRemoteCommands() {
        return new WorkerFaults(Set.of(), Map.of(), true);
    }

    public static WorkerFaults parse(String spec) {
        if (spec == null || spec.isBlank()) {
            return NONE;
        }
        Set<String> crash = new HashSet<>();
        Map<String, Long> stall = new HashMap<>();
        for (String item : spec.split(",")) {
            String[] parts = item.trim().split(":");
            switch (parts[0]) {
                case "crash-after" -> {
                    require(parts.length == 2, item);
                    crash.add(parts[1]);
                }
                case "stall-before-report" -> {
                    require(parts.length == 3, item);
                    stall.put(parts[1], Long.parseLong(parts[2]));
                }
                default -> throw new IllegalArgumentException("unknown fault '" + item + "'");
            }
        }
        WorkerFaults faults = new WorkerFaults(crash, stall, false);
        log.log(Level.WARNING, "FAULT INJECTION ENABLED: {0}. This worker will misbehave on purpose.", spec);
        return faults;
    }

    private static void require(boolean ok, String item) {
        if (!ok) {
            throw new IllegalArgumentException("malformed fault '" + item + "'");
        }
    }

    /** Called after a successful handler, before reporting. May not return. */
    void afterSuccess(String taskType, String description) {
        if (crashAfter.contains(taskType)) {
            log.log(Level.WARNING, "FAULT: halting JVM after {0} succeeded, before reporting", description);
            System.err.flush();
            Runtime.getRuntime().halt(137);
        }
    }

    /** Remote CRASH command: terminate abruptly, as SIGKILL would (no reports, no lease release). */
    void remoteCrash() {
        log.log(Level.WARNING, "DEMO FAULT: crash command received; halting JVM with exit code 137");
        System.err.flush();
        Runtime.getRuntime().halt(137);
    }

    /** Stall duration for this attempt, or 0. Applies once per process. */
    long stallBeforeReportMs(String taskType) {
        Long ms = stallBeforeReport.get(taskType);
        return ms != null && stallUsed.compareAndSet(false, true) ? ms : 0;
    }
}
