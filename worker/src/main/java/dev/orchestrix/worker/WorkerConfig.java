package dev.orchestrix.worker;

import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Worker settings, normally read from environment variables (see {@link #fromEnvironment}).
 *
 * @param capabilities task types to advertise; empty means every registered handler type
 * @param reportRetryBudget how long a result report is retried while the orchestrator is unreachable
 */
public record WorkerConfig(
        URI orchestratorUrl,
        String name,
        int concurrency,
        String token,
        Set<String> capabilities,
        Duration pollMin,
        Duration pollMax,
        Duration requestTimeout,
        Duration reportRetryBudget,
        Duration shutdownGrace) {

    public WorkerConfig {
        if (concurrency < 1 || concurrency > 256) {
            throw new IllegalArgumentException("concurrency must be 1-256");
        }
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("worker token is required (ORCHESTRIX_WORKER_TOKEN)");
        }
        capabilities = Set.copyOf(capabilities);
    }

    public static WorkerConfig of(URI orchestratorUrl, String name, int concurrency, String token) {
        return new WorkerConfig(orchestratorUrl, name, concurrency, token, Set.of(), Duration.ofMillis(50),
                Duration.ofSeconds(1), Duration.ofSeconds(10), Duration.ofMinutes(10), Duration.ofSeconds(10));
    }

    /**
     * ORCHESTRIX_ORCHESTRATOR_URL (default http://localhost:8080), ORCHESTRIX_WORKER_NAME (default
     * host name), ORCHESTRIX_WORKER_CONCURRENCY (default 2), ORCHESTRIX_WORKER_TOKEN (required),
     * ORCHESTRIX_WORKER_CAPABILITIES (comma-separated, optional), ORCHESTRIX_WORKER_SHUTDOWN_GRACE_MS
     * (default 10000).
     */
    public static WorkerConfig fromEnvironment(Map<String, String> env, String defaultName) {
        String caps = env.getOrDefault("ORCHESTRIX_WORKER_CAPABILITIES", "");
        WorkerConfig base = of(
                URI.create(env.getOrDefault("ORCHESTRIX_ORCHESTRATOR_URL", "http://localhost:8080")),
                env.getOrDefault("ORCHESTRIX_WORKER_NAME", defaultName),
                Integer.parseInt(env.getOrDefault("ORCHESTRIX_WORKER_CONCURRENCY", "2")),
                env.get("ORCHESTRIX_WORKER_TOKEN"));
        return new WorkerConfig(base.orchestratorUrl(), base.name(), base.concurrency(), base.token(),
                Arrays.stream(caps.split(",")).map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toSet()),
                base.pollMin(), base.pollMax(), base.requestTimeout(), base.reportRetryBudget(),
                Duration.ofMillis(Long.parseLong(env.getOrDefault("ORCHESTRIX_WORKER_SHUTDOWN_GRACE_MS", "10000"))));
    }
}
