package dev.orchestrix.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * M5 gate: the guided demo's failure controls act on real processes and the public API (including
 * the SSE stream) reflects what actually happened. Everything is driven through the public demo
 * API, as the console does: no SQL writes, no direct process control except starting workers.
 */
@Timeout(value = 4, unit = TimeUnit.MINUTES)
class GuidedDemoIT {

    private static final String[] ORCHESTRATOR_ARGS = {
        "--orchestrix.lease.duration=2s", "--orchestrix.reaper.interval=250ms", "--orchestrix.demo.controls-enabled=true"};
    private static final String ALL_BUT_SLOW_PAYMENT =
            "validate_order,slow_check_demo,reserve_stock_demo,invoice_demo,notification_demo";
    private static final Pattern UUID_FIELD = Pattern.compile("\"(sessionId|runIds)\":\\[?\"([0-9a-f-]{36})\"");

    private static String field(String json, String name) {
        Matcher m = UUID_FIELD.matcher(json);
        while (m.find()) {
            if (m.group(1).equals(name)) {
                return m.group(2);
            }
        }
        throw new AssertionError(name + " not in " + json);
    }

    private static HttpResponse<String> post(Cluster cluster, String path, String body, String session) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(cluster.baseUrl().resolve(path)).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        if (session != null) {
            request.header("X-Demo-Session", session);
        }
        return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    /** Starts one recovery-demo run through the demo API and returns its id. */
    private static UUID startRecoveryDemo(Cluster cluster, String session, int holdMs) throws Exception {
        HttpResponse<String> r = post(cluster, "/api/v1/demo/workloads",
                "{\"workflow\":\"recovery-demo\",\"count\":1,\"holdMs\":" + holdMs + "}", session);
        assertThat(r.statusCode()).as(r.body()).isEqualTo(202);
        return UUID.fromString(field(r.body(), "runIds"));
    }

    private static String workerId(Cluster cluster, String name) throws Exception {
        return cluster.queryString("SELECT id::text FROM workers WHERE name = ? ORDER BY registered_at DESC LIMIT 1", name);
    }

    private static String paymentAttempts(Cluster cluster, UUID run) throws Exception {
        return cluster.queryString("""
                SELECT string_agg(a.attempt_no || ':' || a.outcome || '@' || w.name, ',' ORDER BY a.attempt_no)
                FROM task_attempts a JOIN task_runs t ON t.id = a.task_run_id JOIN workers w ON w.id = a.worker_id
                WHERE t.run_id = ? AND t.task_key = 'payment'""", run);
    }

    @Test
    void crashButtonKillsTheWorkerProcessAndTheRunRecoversWithoutRepeatingThePayment() throws Exception {
        try (Cluster cluster = new Cluster("guided-crash")) {
            cluster.startOrchestrator(ORCHESTRATOR_ARGS);
            Process sandbox = cluster.startWorker("sandbox", 1, Map.of(
                    "ORCHESTRIX_WORKER_CAPABILITIES", "payment_slow_demo",
                    "ORCHESTRIX_WORKER_ACCEPT_DEMO_FAULTS", "true"));
            cluster.startWorker("others", 2, Map.of("ORCHESTRIX_WORKER_CAPABILITIES", ALL_BUT_SLOW_PAYMENT));
            HttpResponse<String> created = post(cluster, "/api/v1/demo/sessions", null, null);
            assertThat(created.statusCode()).isEqualTo(201);
            String session = field(created.body(), "sessionId");
            UUID run = startRecoveryDemo(cluster, session, 15_000);

            // The sandbox worker has performed the payment effect and is holding the result.
            cluster.awaitCondition("payment effect performed by the sandbox worker", Duration.ofSeconds(60),
                    () -> cluster.queryLong("SELECT count(*) FROM demo_effects WHERE effect_key = ?", run + ":payment") == 1);
            HttpResponse<String> crash = post(cluster, "/api/v1/demo/workers/" + workerId(cluster, "sandbox") + "/crash", null, session);
            assertThat(crash.statusCode()).as(crash.body()).isEqualTo(202);
            assertThat(sandbox.waitFor(30, TimeUnit.SECONDS)).as("sandbox worker process exited").isTrue();
            assertThat(sandbox.exitValue()).isEqualTo(137);

            cluster.startWorker("rescuer", 2, Map.of());
            cluster.awaitCondition("run SUCCEEDED", Duration.ofSeconds(60),
                    () -> "SUCCEEDED".equals(cluster.queryString("SELECT status FROM workflow_runs WHERE id = ?", run)));

            assertThat(paymentAttempts(cluster, run)).isEqualTo("1:LOST@sandbox,2:SUCCEEDED@rescuer");
            String detail = cluster.get("/api/v1/runs/" + run).body();
            assertThat(detail).contains("\"effectKey\":\"" + run + ":payment\"", "\"requestCount\":2");
            assertThat(cluster.get("/api/v1/stats").body()).containsPattern("\"effectReplays\":[1-9]");

            // The SSE stream replays the durable history, including the loss, and then ends.
            String stream = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create(cluster.baseUrl() + "/api/v1/runs/" + run + "/stream"))
                            .timeout(Duration.ofSeconds(20)).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).body();
            assertThat(stream).contains("event:workflow-event", "TASK_ATTEMPT_LOST", "RUN_SUCCEEDED", "event:end");
        }
    }

    @Test
    void partitionButtonMakesTheWorkersLateReportGetRejected() throws Exception {
        try (Cluster cluster = new Cluster("guided-partition")) {
            cluster.startOrchestrator(ORCHESTRATOR_ARGS);
            Process sandbox = cluster.startWorker("sandbox", 1, Map.of(
                    "ORCHESTRIX_WORKER_CAPABILITIES", "payment_slow_demo",
                    "ORCHESTRIX_WORKER_ACCEPT_DEMO_FAULTS", "true"));
            cluster.startWorker("others", 2, Map.of("ORCHESTRIX_WORKER_CAPABILITIES", ALL_BUT_SLOW_PAYMENT));
            String session = field(post(cluster, "/api/v1/demo/sessions", null, null).body(), "sessionId");
            UUID run = startRecoveryDemo(cluster, session, 3_000);

            cluster.awaitCondition("payment running on the sandbox worker", Duration.ofSeconds(60),
                    () -> cluster.queryLong("SELECT count(*) FROM demo_effects WHERE effect_key = ?", run + ":payment") == 1);
            HttpResponse<String> partition = post(cluster, "/api/v1/demo/workers/" + workerId(cluster, "sandbox") + "/partition",
                    "{\"durationMs\":8000}", session);
            assertThat(partition.statusCode()).as(partition.body()).isEqualTo(202);

            cluster.awaitCondition("partitioned attempt reaped", Duration.ofSeconds(30),
                    () -> String.valueOf(paymentAttempts(cluster, run)).startsWith("1:LOST@sandbox"));
            cluster.startWorker("rescuer", 2, Map.of());
            cluster.awaitCondition("run SUCCEEDED and the late report rejected", Duration.ofSeconds(60),
                    () -> "SUCCEEDED".equals(cluster.queryString("SELECT status FROM workflow_runs WHERE id = ?", run))
                            && cluster.queryLong("SELECT count(*) FROM workflow_events WHERE run_id = ? AND type = 'REPORT_REJECTED'", run) >= 1);

            assertThat(sandbox.isAlive()).isTrue(); // partitioned, not dead
            assertThat(paymentAttempts(cluster, run)).isEqualTo("1:LOST@sandbox,2:SUCCEEDED@rescuer");
            assertThat(cluster.get("/api/v1/runs/" + run + "/events").body()).contains("REPORT_REJECTED");
        }
    }
}
