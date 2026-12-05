package dev.orchestrix.bench;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordedStackTrace;
import jdk.jfr.consumer.RecordingFile;

/**
 * Summarizes an orchestrator flight recording: where on-CPU samples were (by leaf-frame library and
 * by Orchestrix method, inclusive), GC pauses and contended monitors. Execution samples cover
 * threads running Java code only; time blocked on database I/O does not appear here (see the
 * database-side statement profile for that). Only events inside the measured window count, so JVM
 * startup and warmup are excluded.
 */
final class JfrSummary {

    private JfrSummary() {}

    static Map<String, Object> summarize(Path file, Instant from, Instant to) throws IOException {
        Map<String, Object> out = new LinkedHashMap<>();
        if (!Files.exists(file)) {
            out.put("error", "no recording at " + file);
            return out;
        }
        Map<String, Long> byLibrary = new HashMap<>();
        Map<String, Long> leafMethods = new HashMap<>();
        Map<String, Long> orchestrixInclusive = new HashMap<>();
        Map<String, Long> monitors = new HashMap<>();
        long samples = 0;
        long gcCount = 0;
        Duration gcPause = Duration.ZERO;
        Duration monitorWait = Duration.ZERO;
        for (RecordedEvent e : RecordingFile.readAllEvents(file)) {
            if (e.getStartTime().isBefore(from) || e.getStartTime().isAfter(to)) {
                continue;
            }
            switch (e.getEventType().getName()) {
                case "jdk.ExecutionSample" -> {
                    RecordedStackTrace st = e.getStackTrace();
                    if (st == null || st.getFrames().isEmpty()) {
                        continue;
                    }
                    samples++;
                    List<RecordedFrame> frames = st.getFrames();
                    String leaf = name(frames.get(0));
                    leafMethods.merge(leaf, 1L, Long::sum);
                    byLibrary.merge(library(leaf), 1L, Long::sum);
                    Set<String> seen = new HashSet<>();
                    for (RecordedFrame f : frames) {
                        String n = name(f);
                        if (n.startsWith("dev.orchestrix.") && seen.add(n)) {
                            orchestrixInclusive.merge(n, 1L, Long::sum);
                        }
                    }
                }
                case "jdk.GarbageCollection" -> {
                    gcCount++;
                    gcPause = gcPause.plus(e.getDuration("sumOfPauses"));
                }
                case "jdk.JavaMonitorEnter" -> {
                    monitorWait = monitorWait.plus(e.getDuration());
                    var cls = e.getClass("monitorClass");
                    monitors.merge(cls == null ? "?" : cls.getName(), 1L, Long::sum);
                }
                default -> { }
            }
        }
        out.put("window", from + " .. " + to);
        out.put("executionSamples", samples);
        out.put("byLeafLibraryPercent", percent(byLibrary, samples, 12));
        out.put("topLeafMethodsPercent", percent(leafMethods, samples, 15));
        out.put("orchestrixMethodsInclusivePercent", percent(orchestrixInclusive, samples, 15));
        out.put("gcCount", gcCount);
        out.put("gcPauseTotalMs", gcPause.toMillis());
        out.put("contendedMonitorEnters", monitors.values().stream().mapToLong(Long::longValue).sum());
        out.put("contendedMonitorWaitMs", monitorWait.toMillis());
        out.put("contendedMonitorClasses", top(monitors, 8));
        return out;
    }

    private static String name(RecordedFrame f) {
        return f.getMethod().getType().getName() + "." + f.getMethod().getName();
    }

    private static String library(String method) {
        for (String prefix : List.of("dev.orchestrix", "org.postgresql", "com.zaxxer.hikari", "tools.jackson", "com.fasterxml",
                "org.springframework", "org.apache.catalina", "org.apache.coyote", "org.apache.tomcat", "org.flywaydb",
                "io.micrometer", "ch.qos.logback", "org.slf4j", "java.", "javax.", "jdk.", "sun.")) {
            if (method.startsWith(prefix)) {
                return prefix.endsWith(".") ? prefix + "*" : prefix;
            }
        }
        return "other";
    }

    private static Map<String, Object> percent(Map<String, Long> counts, long total, int limit) {
        Map<String, Object> out = new LinkedHashMap<>();
        counts.entrySet().stream().sorted(Map.Entry.<String, Long>comparingByValue().reversed()).limit(limit)
                .forEach(e -> out.put(e.getKey(), Stats.round(100.0 * e.getValue() / Math.max(1, total))));
        return out;
    }

    private static Map<String, Long> top(Map<String, Long> counts, int limit) {
        Map<String, Long> out = new LinkedHashMap<>();
        counts.entrySet().stream().sorted(Map.Entry.<String, Long>comparingByValue().reversed()).limit(limit)
                .forEach(e -> out.put(e.getKey(), e.getValue()));
        return out;
    }
}
