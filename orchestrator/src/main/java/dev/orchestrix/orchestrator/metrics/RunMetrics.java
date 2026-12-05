package dev.orchestrix.orchestrator.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Scheduler metrics, recorded only after the transaction that caused them commits, so a rolled
 * back transition is never counted. Tags are low-cardinality (event type, outcome, status); run and
 * task ids never become tags.
 *
 * <ul>
 *   <li>{@code orchestrix.events{type}}: committed workflow events (TASK_STARTED = claims,
 *       TASK_SUCCEEDED, TASK_FAILED, TASK_RETRY_SCHEDULED, TASK_ATTEMPT_LOST, REPORT_REJECTED, …);</li>
 *   <li>{@code orchestrix.scheduling.delay}: from a task becoming claimable ({@code available_at})
 *       to its claim, i.e. scheduler and polling overhead, excluding task execution;</li>
 *   <li>{@code orchestrix.attempt.duration{outcome}}: claim to the attempt's close (execution plus
 *       report latency; for LOST, until the reaper noticed);</li>
 *   <li>{@code orchestrix.run.duration{status}}: submission to terminal status.</li>
 * </ul>
 */
@Component
public class RunMetrics {

    private final MeterRegistry registry;
    private final Timer schedulingDelay;
    private final Map<String, Counter> events = new ConcurrentHashMap<>();
    private final Map<String, Timer> attempts = new ConcurrentHashMap<>();
    private final Map<String, Timer> runs = new ConcurrentHashMap<>();

    public RunMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.schedulingDelay = Timer.builder("orchestrix.scheduling.delay")
                .description("Time from a task becoming claimable to its claim")
                .publishPercentileHistogram()
                .register(registry);
    }

    /** Collects observations for the current transaction; they are applied if and when it commits. */
    public Batch batch() {
        return new Batch();
    }

    public final class Batch {
        private final List<Runnable> pending = new ArrayList<>();

        public void event(String type) {
            pending.add(() -> events.computeIfAbsent(type, t -> Counter.builder("orchestrix.events")
                    .description("Committed workflow events by type").tag("type", t).register(registry)).increment());
        }

        public void claimed(long waitedMs) {
            pending.add(() -> schedulingDelay.record(Duration.ofMillis(Math.max(0, waitedMs))));
        }

        public void attemptClosed(String outcome, long durationMs) {
            pending.add(() -> attempts.computeIfAbsent(outcome, o -> Timer.builder("orchestrix.attempt.duration")
                    .description("Attempt claim to close").tag("outcome", o).publishPercentileHistogram().register(registry))
                    .record(Duration.ofMillis(Math.max(0, durationMs))));
        }

        public void runFinished(String status, long durationMs) {
            pending.add(() -> runs.computeIfAbsent(status, s -> Timer.builder("orchestrix.run.duration")
                    .description("Run submission to terminal status").tag("status", s).publishPercentileHistogram()
                    .register(registry)).record(Duration.ofMillis(Math.max(0, durationMs))));
        }

        /** Applies after commit inside a transaction; immediately otherwise. */
        public void commit() {
            if (pending.isEmpty()) {
                return;
            }
            List<Runnable> work = List.copyOf(pending);
            pending.clear();
            if (TransactionSynchronizationManager.isSynchronizationActive()) {
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        work.forEach(Runnable::run);
                    }
                });
            } else {
                work.forEach(Runnable::run);
            }
        }
    }
}
