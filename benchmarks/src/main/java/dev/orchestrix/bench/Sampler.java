package dev.orchestrix.bench;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Samples during the measured window: every 200 ms the claimable queue depth, RUNNING tasks and
 * PostgreSQL backends waiting on locks; every second CPU time and RSS of the process groups
 * (orchestrator, workers, PostgreSQL postmaster and its backends) from {@code ps}.
 */
final class Sampler {

    record Sample(long tMs, long queueDepth, long running, long lockWaiters, long activeBackends) {}

    record ProcessUsage(double cpuSeconds, long rssKb) {}

    private final Connection db;
    private final Supplier<Map<String, Set<Long>>> groups;
    private final long postmaster;
    private final Thread thread;
    private final long start = System.nanoTime();
    private final List<Sample> samples = new ArrayList<>();
    private final Map<String, Long> peakRssKb = new LinkedHashMap<>();
    private Map<String, Double> cpuAtStart = Map.of();
    private Map<String, Double> cpuAtEnd = Map.of();
    private volatile boolean running = true;

    /** @param groups name to pids (re-evaluated each sample, so restarted processes are followed) */
    Sampler(Connection db, Supplier<Map<String, Set<Long>>> groups, long postmaster) {
        this.db = db;
        this.groups = groups;
        this.postmaster = postmaster;
        this.cpuAtStart = cpuByGroup(ps());
        this.thread = Thread.ofPlatform().name("bench-sampler").daemon(true).start(this::loop);
    }

    private void loop() {
        long nextPs = 0;
        while (running) {
            long t = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            try (PreparedStatement q = db.prepareStatement("""
                    SELECT (SELECT count(*) FROM task_runs WHERE state = 'READY' OR (state = 'RETRY_WAIT' AND available_at <= now())),
                           (SELECT count(*) FROM task_runs WHERE state = 'RUNNING'),
                           (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'),
                           (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'active'
                                AND pid <> pg_backend_pid())""");
                    ResultSet rs = q.executeQuery()) {
                rs.next();
                synchronized (samples) {
                    samples.add(new Sample(t, rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4)));
                }
            } catch (SQLException e) {
                // the database may be briefly unavailable; skip this sample
            }
            if (t >= nextPs) {
                Map<Long, long[]> ps = ps();
                Map<String, Long> rss = rssByGroup(ps);
                synchronized (peakRssKb) {
                    rss.forEach((g, kb) -> peakRssKb.merge(g, kb, Math::max));
                }
                nextPs = t + 1000;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    List<Sample> samples() {
        synchronized (samples) {
            return List.copyOf(samples);
        }
    }

    /** CPU seconds used during the window and peak RSS, per group. */
    Map<String, ProcessUsage> usage() {
        Map<String, ProcessUsage> out = new LinkedHashMap<>();
        for (String g : cpuAtEnd.keySet()) {
            double cpu = cpuAtEnd.getOrDefault(g, 0.0) - cpuAtStart.getOrDefault(g, 0.0);
            out.put(g, new ProcessUsage(Math.round(cpu * 100) / 100.0, peakRssKb.getOrDefault(g, 0L)));
        }
        return out;
    }

    /** Ends the window: takes the final CPU reading and stops sampling. */
    void stop() throws InterruptedException {
        cpuAtEnd = cpuByGroup(ps());
        running = false;
        thread.interrupt();
        thread.join(5_000);
    }

    private Map<String, Set<Long>> resolvedGroups(Map<Long, long[]> ps) {
        Map<String, Set<Long>> g = new LinkedHashMap<>(groups.get());
        if (postmaster > 0) {
            Set<Long> pg = new java.util.HashSet<>();
            pg.add(postmaster);
            ps.forEach((pid, v) -> {
                if (v[0] == postmaster) {
                    pg.add(pid);
                }
            });
            g.put("postgres", pg);
        }
        return g;
    }

    private Map<String, Double> cpuByGroup(Map<Long, long[]> ps) {
        Map<String, Double> out = new LinkedHashMap<>();
        resolvedGroups(ps).forEach((name, pids) -> out.put(name,
                pids.stream().mapToDouble(pid -> ps.containsKey(pid) ? ps.get(pid)[2] / 1000.0 : 0).sum()));
        return out;
    }

    private Map<String, Long> rssByGroup(Map<Long, long[]> ps) {
        Map<String, Long> out = new LinkedHashMap<>();
        resolvedGroups(ps).forEach((name, pids) -> out.put(name,
                pids.stream().mapToLong(pid -> ps.containsKey(pid) ? ps.get(pid)[1] : 0).sum()));
        return out;
    }

    /** pid to {ppid, rss KiB, cumulative CPU ms}. */
    static Map<Long, long[]> ps() {
        Map<Long, long[]> out = new HashMap<>();
        try {
            Process p = new ProcessBuilder("ps", "-A", "-o", "pid=,ppid=,rss=,time=").start();
            String text = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            p.waitFor(5, TimeUnit.SECONDS);
            for (String line : text.split("\n")) {
                String[] f = line.trim().split("\\s+");
                if (f.length < 4) {
                    continue;
                }
                try {
                    out.put(Long.parseLong(f[0]), new long[] {Long.parseLong(f[1]), Long.parseLong(f[2]), cpuMillis(f[3])});
                } catch (NumberFormatException ignored) {
                    // header or unexpected line
                }
            }
        } catch (IOException e) {
            // ps unavailable: usage stays empty
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return out;
    }

    /** Parses ps TIME: macOS {@code [h:]m:ss.cc}, Linux {@code [[dd-]hh:]mm:ss}. */
    static long cpuMillis(String time) {
        long days = 0;
        int dash = time.indexOf('-');
        if (dash > 0) {
            days = Long.parseLong(time.substring(0, dash));
            time = time.substring(dash + 1);
        }
        String[] parts = time.split(":");
        double seconds = Double.parseDouble(parts[parts.length - 1]);
        long minutes = parts.length >= 2 ? Long.parseLong(parts[parts.length - 2]) : 0;
        long hours = parts.length >= 3 ? Long.parseLong(parts[parts.length - 3]) : 0;
        return Math.round(((days * 24 + hours) * 3600 + minutes * 60 + seconds) * 1000);
    }
}
