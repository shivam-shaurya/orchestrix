package dev.orchestrix.orchestrator.run;

import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Background loop that recovers attempts whose worker stopped renewing the lease or that overran
 * their timeout (see {@link RunStore#reapExpired}). Several orchestrator instances may run it at
 * once: each run is locked with SKIP LOCKED, and the transition re-checks the lease under the lock.
 *
 * <p>Recovery latency after a worker dies is at most the lease duration plus one interval.
 *
 * <p><b>Startup grace:</b> the first pass runs one lease duration after startup. While the
 * orchestrator was down, workers could not renew, so their leases may have lapsed although they
 * are alive. A lapsed but unreaped lease can still be renewed, so the grace period lets live
 * workers re-establish their leases before anything is reaped. Without it, every orchestrator
 * restart longer than the lease would re-run all in-flight work.
 */
@Component
public class LeaseReaper implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(LeaseReaper.class);

    private final RunStore runs;
    private final OrchestrixProperties.Reaper config;
    private final Duration startupGrace;
    private volatile Thread thread;
    private volatile boolean running;

    public LeaseReaper(RunStore runs, OrchestrixProperties properties) {
        this.runs = runs;
        this.config = properties.reaper();
        this.startupGrace = properties.lease().duration();
    }

    @Override
    public synchronized void start() {
        if (!config.enabled() || running) {
            return;
        }
        running = true;
        thread = Thread.ofPlatform().name("lease-reaper").daemon(true).start(this::loop);
    }

    private void loop() {
        try {
            TimeUnit.MILLISECONDS.sleep(startupGrace.toMillis());
        } catch (InterruptedException e) {
            return;
        }
        long backoffMs = config.interval().toMillis();
        while (running) {
            try {
                int reaped = runs.reapExpired(config.batchSize());
                if (reaped > 0) {
                    log.info("Reaped {} expired attempt(s)", reaped);
                }
                backoffMs = config.interval().toMillis();
            } catch (RuntimeException e) {
                // Database unavailable or similar: keep going, but do not spin.
                backoffMs = Math.min(Math.max(backoffMs * 2, config.interval().toMillis()), Duration.ofSeconds(30).toMillis());
                log.warn("Lease reaper pass failed; retrying in {} ms: {}", backoffMs, e.toString());
            }
            try {
                TimeUnit.MILLISECONDS.sleep(backoffMs);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    @Override
    public synchronized void stop() {
        running = false;
        Thread t = thread;
        if (t != null) {
            t.interrupt();
            try {
                t.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
