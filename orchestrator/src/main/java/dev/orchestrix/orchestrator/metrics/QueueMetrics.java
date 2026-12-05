package dev.orchestrix.orchestrator.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Queue and lease gauges sampled from the database on a schedule (default every 5 s), so a scrape
 * never runs a query. Values are as of the last sample.
 * <ul>
 *   <li>{@code orchestrix.queue.depth}: claimable tasks (READY, or RETRY_WAIT past its backoff);</li>
 *   <li>{@code orchestrix.queue.oldest.age}: seconds since the oldest claimable task became claimable;</li>
 *   <li>{@code orchestrix.retry.waiting}: tasks in RETRY_WAIT still in backoff;</li>
 *   <li>{@code orchestrix.leases.active}: RUNNING attempts (each holds a lease);</li>
 *   <li>{@code orchestrix.runs.active}: runs RUNNING or FAILING;</li>
 *   <li>{@code orchestrix.workers.healthy}: workers that heartbeated within the stale threshold.</li>
 * </ul>
 */
@Component
public class QueueMetrics {

    private static final Logger log = LoggerFactory.getLogger(QueueMetrics.class);

    private final JdbcTemplate jdbc;
    private final long staleAfterMs;
    private final AtomicLong depth = new AtomicLong();
    private final AtomicLong oldestMs = new AtomicLong();
    private final AtomicLong retryWaiting = new AtomicLong();
    private final AtomicLong leases = new AtomicLong();
    private final AtomicLong activeRuns = new AtomicLong();
    private final AtomicLong healthyWorkers = new AtomicLong();

    public QueueMetrics(JdbcTemplate jdbc, MeterRegistry registry, OrchestrixProperties properties) {
        this.jdbc = jdbc;
        this.staleAfterMs = properties.worker().staleAfter().toMillis();
        Gauge.builder("orchestrix.queue.depth", depth, AtomicLong::get).description("Claimable tasks").register(registry);
        Gauge.builder("orchestrix.queue.oldest.age", oldestMs, v -> v.get() / 1000.0).baseUnit("seconds")
                .description("Age of the oldest claimable task").register(registry);
        Gauge.builder("orchestrix.retry.waiting", retryWaiting, AtomicLong::get).description("Tasks in retry backoff").register(registry);
        Gauge.builder("orchestrix.leases.active", leases, AtomicLong::get).description("RUNNING attempts").register(registry);
        Gauge.builder("orchestrix.runs.active", activeRuns, AtomicLong::get).description("Runs RUNNING or FAILING").register(registry);
        Gauge.builder("orchestrix.workers.healthy", healthyWorkers, AtomicLong::get).description("Recently heartbeating workers")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${orchestrix.metrics.sample-interval:5s}", initialDelayString = "${orchestrix.metrics.sample-interval:5s}")
    public void sample() {
        try {
            Map<String, Object> row = jdbc.queryForMap("""
                    SELECT count(*) FILTER (WHERE state = 'READY' OR (state = 'RETRY_WAIT' AND available_at <= now())) AS depth,
                           COALESCE((EXTRACT(EPOCH FROM now() - min(available_at) FILTER (
                               WHERE state = 'READY' OR (state = 'RETRY_WAIT' AND available_at <= now()))) * 1000)::bigint, 0) AS oldest_ms,
                           count(*) FILTER (WHERE state = 'RETRY_WAIT' AND available_at > now()) AS retry_waiting,
                           count(*) FILTER (WHERE state = 'RUNNING') AS leases,
                           (SELECT count(*) FROM workflow_runs WHERE status IN ('RUNNING', 'FAILING')) AS active_runs,
                           (SELECT count(*) FROM workers WHERE heartbeat_at > now() - ? * interval '1 millisecond') AS healthy
                    FROM task_runs WHERE state IN ('READY', 'RETRY_WAIT', 'RUNNING')""", staleAfterMs);
            depth.set(((Number) row.get("depth")).longValue());
            oldestMs.set(((Number) row.get("oldest_ms")).longValue());
            retryWaiting.set(((Number) row.get("retry_waiting")).longValue());
            leases.set(((Number) row.get("leases")).longValue());
            activeRuns.set(((Number) row.get("active_runs")).longValue());
            healthyWorkers.set(((Number) row.get("healthy")).longValue());
        } catch (DataAccessException e) {
            log.warn("Queue metrics sample failed: {}", e.getMessage());
        }
    }
}
