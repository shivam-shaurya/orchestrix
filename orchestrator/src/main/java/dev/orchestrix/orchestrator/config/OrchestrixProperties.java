package dev.orchestrix.orchestrator.config;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Bound from {@code orchestrix.*}; defaults live in {@code application.yml}. */
@ConfigurationProperties("orchestrix")
public record OrchestrixProperties(List<String> taskTypes, Worker worker, Lease lease, Reaper reaper, Limits limits, Demo demo,
        Streams streams) {

    /**
     * @param token shared secret workers send in {@code X-Orchestrix-Worker-Token}
     * @param heartbeatInterval how often workers are told to heartbeat
     * @param staleAfter a worker without a heartbeat for this long is reported as STALE (advisory only)
     */
    public record Worker(String token, Duration heartbeatInterval, Duration staleAfter) {}

    /**
     * @param duration how long a claimed attempt is owned without renewal. A worker renews every
     *     third of this; a worker that stops renewing loses the attempt after at most this long
     *     plus one reaper interval.
     */
    public record Lease(Duration duration) {}

    /**
     * @param enabled whether this instance runs the lease reaper (safe to run on several instances:
     *     runs are locked with SKIP LOCKED)
     * @param interval pause between reaper passes
     * @param batchSize maximum runs examined per pass
     */
    public record Reaper(boolean enabled, Duration interval, int batchSize) {}

    public record Limits(int maxInputBytes, int maxTasksPerWorkflow) {}

    /**
     * Restricted demo controls (M5). Sessions are quotas, not isolation.
     *
     * @param controlsEnabled whether {@code POST /api/v1/demo/**} is served at all (404 otherwise)
     * @param sessionTtl lifetime of a demo session
     * @param maxActiveSessions unexpired sessions at once (429 beyond)
     * @param maxRunsPerSession runs one session may start in total
     * @param maxRunsPerRequest runs one workload request may start
     * @param maxFaultsPerSession worker fault commands one session may issue
     * @param maxActiveRuns RUNNING/FAILING runs in the whole system above which workloads get 429
     */
    public record Demo(boolean registerPredefined, boolean controlsEnabled, Duration sessionTtl, int maxActiveSessions,
            int maxRunsPerSession, int maxRunsPerRequest, int maxFaultsPerSession, int maxActiveRuns) {}

    /**
     * @param maxConnections concurrent SSE run streams (429 beyond)
     * @param pollInterval how often each stream checks the event table
     * @param keepAlive interval between SSE comment lines on an idle stream
     */
    public record Streams(int maxConnections, Duration pollInterval, Duration keepAlive) {}
}
