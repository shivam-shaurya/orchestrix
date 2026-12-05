package dev.orchestrix.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * PostgreSQL goes away while workers are busy, then comes back on the same data directory (M6).
 * During the outage the API answers 503 (not 500, not a hang) and health reports DOWN; workers keep
 * retrying claims and reports. After the restart every run completes and the scheduler invariants
 * hold. Lost attempts are allowed (execution is at-least-once) and are reported, not hidden.
 */
@Timeout(value = 240, unit = TimeUnit.SECONDS)
class DatabaseOutageIT {

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    private static EmbeddedPostgres startPostgres(Path dataDir, int port) throws Exception {
        return EmbeddedPostgres.builder().setDataDirectory(dataDir).setCleanDataDirectory(false).setPort(port).start();
    }

    private static HttpResponse<String> get(URI base, String path) throws Exception {
        // Longer than Hikari's 5 s connection timeout, so the orchestrator's answer arrives.
        return HTTP.send(HttpRequest.newBuilder(base.resolve(path)).timeout(Duration.ofSeconds(20)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void apiAnswers503DuringAnOutageAndEveryRunCompletesAfterRecovery() throws Exception {
        Path dataDir = Files.createTempDirectory("orchestrix-outage-pg");
        int pgPort;
        try (ServerSocket s = new ServerSocket(0)) {
            pgPort = s.getLocalPort();
        }
        EmbeddedPostgres pg = startPostgres(dataDir, pgPort);
        try (Cluster cluster = new Cluster("outage", pg.getJdbcUrl("postgres", "postgres"))) {
            cluster.startOrchestrator();
            cluster.startWorker("outage-w1", 4);
            cluster.startWorker("outage-w2", 4);
            StringBuilder tasks = new StringBuilder("{\"id\":\"start\",\"type\":\"bench_sleep\"}");
            StringBuilder branches = new StringBuilder();
            for (int i = 0; i < 6; i++) {
                tasks.append(",{\"id\":\"b").append(i).append("\",\"type\":\"bench_sleep\",\"dependsOn\":[\"start\"]}");
                branches.append(i == 0 ? "" : ",").append("\"b").append(i).append('"');
            }
            tasks.append(",{\"id\":\"join\",\"type\":\"bench_sleep\",\"dependsOn\":[").append(branches).append("]}");
            assertThat(cluster.post("/api/v1/workflows", "{\"name\":\"outage-fan\",\"version\":1,\"tasks\":[" + tasks + "]}", null)
                    .statusCode()).isEqualTo(201);
            List<String> runIds = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                HttpResponse<String> r = cluster.post("/api/v1/runs",
                        "{\"workflow\":\"outage-fan\",\"input\":{\"seed\":7,\"index\":" + i + ",\"sleepMeanMs\":400}}", "outage-" + i);
                assertThat(r.statusCode()).isEqualTo(201);
                runIds.add(r.body().replaceAll(".*\"runId\":\"([^\"]+)\".*", "$1"));
            }
            cluster.awaitCondition("work in progress", Duration.ofSeconds(30),
                    () -> cluster.queryLong("SELECT count(*) FROM task_attempts WHERE outcome = 'SUCCEEDED'") >= 5);

            pg.close(); // the database disappears mid-workload
            long outageStart = System.nanoTime();
            HttpResponse<String> runs = get(cluster.baseUrl(), "/api/v1/runs?limit=5");
            assertThat(runs.statusCode()).as(runs.body()).isEqualTo(503);
            assertThat(runs.body()).contains("\"status\":503");
            HttpResponse<String> health = get(cluster.baseUrl(), "/actuator/health");
            assertThat(health.statusCode()).isEqualTo(503);
            assertThat(health.body()).contains("DOWN");
            Thread.sleep(Math.max(0, 8_000 - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - outageStart)));

            pg = startPostgres(dataDir, pgPort); // same data, same port
            long restarted = System.nanoTime();
            cluster.awaitCondition("all runs SUCCEEDED after recovery", Duration.ofSeconds(120),
                    () -> cluster.queryLong("SELECT count(*) FROM workflow_runs WHERE status = 'SUCCEEDED'") == runIds.size());
            long recoveredMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - restarted);

            assertThat(get(cluster.baseUrl(), "/actuator/health").statusCode()).isEqualTo(200);
            assertThat(cluster.queryLong("""
                    SELECT count(*) FROM task_runs t
                    WHERE (SELECT count(*) FROM task_attempts a WHERE a.task_run_id = t.id AND a.outcome = 'SUCCEEDED') <> 1""")).isZero();
            assertThat(cluster.queryLong("SELECT count(*) FROM task_attempts WHERE fencing_token <> attempt_no")).isZero();
            assertThat(cluster.queryLong("""
                    SELECT count(*) FROM workflow_runs r
                    WHERE r.event_seq <> (SELECT count(*) FROM workflow_events e WHERE e.run_id = r.id)""")).isZero();
            long lost = cluster.queryLong("SELECT count(*) FROM task_attempts WHERE outcome IN ('LOST', 'TIMED_OUT')");
            long rejected = cluster.queryLong("SELECT count(*) FROM workflow_events WHERE type = 'REPORT_REJECTED'");
            long attempts = cluster.queryLong("SELECT count(*) FROM task_attempts");
            System.out.printf("outage ~8 s; all %d runs SUCCEEDED %d ms after the restart; attempts %d (lost or timed out %d), "
                    + "rejected reports %d%n", runIds.size(), recoveredMs, attempts, lost, rejected);
        } finally {
            pg.close();
        }
    }
}
