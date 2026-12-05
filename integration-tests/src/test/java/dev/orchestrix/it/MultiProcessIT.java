package dev.orchestrix.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * M3 gate evidence with real process boundaries: an orchestrator JVM and three independent worker
 * JVMs communicating over HTTP, persisting in PostgreSQL.
 */
@Timeout(value = 4, unit = TimeUnit.MINUTES)
class MultiProcessIT {

    private static final String SUBMIT = "{\"workflow\":\"order-fulfillment\",\"input\":{\"orderId\":\"ORD-%d-SYNTHETIC\"}}";

    private static void submitRuns(Cluster cluster, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            HttpResponse<String> r = cluster.post("/api/v1/runs", SUBMIT.formatted(i), "it-order-" + i);
            assertThat(r.statusCode()).as(r.body()).isEqualTo(201);
        }
    }

    /** Fan-in check across all runs: no 'reserve' started before both of its parents succeeded. */
    private static long fanInViolations(Cluster cluster) throws Exception {
        return cluster.queryLong("""
                SELECT count(*) FROM workflow_runs r
                WHERE (SELECT min(seq) FROM workflow_events WHERE run_id = r.id AND task_key = 'reserve' AND type = 'TASK_STARTED')
                    < (SELECT max(seq) FROM workflow_events WHERE run_id = r.id AND task_key IN ('fraud', 'stock') AND type = 'TASK_SUCCEEDED')""");
    }

    @Test
    void independentWorkerProcessesCompeteSafely() throws Exception {
        try (Cluster cluster = new Cluster("compete")) {
            assertThat(Cluster.sqlServerVersion()).startsWith("18.");
            cluster.startOrchestrator();
            for (int i = 1; i <= 3; i++) {
                cluster.startWorker("worker-" + i, 2);
            }
            int runs = 30;
            submitRuns(cluster, runs);

            cluster.awaitCondition("all runs SUCCEEDED", Duration.ofSeconds(120),
                    () -> cluster.queryLong("SELECT count(*) FROM workflow_runs WHERE status = 'SUCCEEDED'") == runs);

            long tasks = runs * 7L;
            assertThat(cluster.queryLong("SELECT count(*) FROM task_runs WHERE state = 'SUCCEEDED'")).isEqualTo(tasks);
            // No duplicate valid claims: every task claimed exactly once, one attempt row each.
            assertThat(cluster.queryLong("SELECT count(*) FROM task_runs WHERE attempt_count <> 1 OR fencing_version <> 1")).isZero();
            assertThat(cluster.queryLong("SELECT count(*) FROM task_attempts")).isEqualTo(tasks);
            assertThat(cluster.queryLong("SELECT count(*) FROM task_attempts WHERE outcome <> 'SUCCEEDED'")).isZero();
            assertThat(cluster.queryLong("SELECT count(*) FROM workflow_events WHERE type = 'REPORT_REJECTED'")).isZero();
            // Work was actually spread over independent processes.
            assertThat(cluster.queryLong("SELECT count(DISTINCT worker_id) FROM task_attempts")).isEqualTo(3);
            assertThat(cluster.queryLong("SELECT min(n) FROM (SELECT count(*) AS n FROM task_attempts GROUP BY worker_id) x"))
                    .isGreaterThan(0);
            assertThat(fanInViolations(cluster)).isZero();
            // Per-run event sequences contiguous.
            assertThat(cluster.queryLong("""
                    SELECT count(*) FROM (SELECT run_id FROM workflow_events GROUP BY run_id HAVING count(*) <> max(seq)) x""")).isZero();
        }
    }

    @Test
    void orchestratorKilledWhileWorkersAreBusyLosesNoWork() throws Exception {
        try (Cluster cluster = new Cluster("orchestrator-kill")) {
            cluster.startOrchestrator();
            for (int i = 1; i <= 3; i++) {
                cluster.startWorker("worker-" + i, 2);
            }
            int runs = 20;
            submitRuns(cluster, runs);
            cluster.awaitCondition("some progress", Duration.ofSeconds(60),
                    () -> cluster.queryLong("SELECT count(*) FROM task_runs WHERE state = 'SUCCEEDED'") >= 15);
            long doneBeforeKill = cluster.queryLong("SELECT count(*) FROM workflow_runs WHERE status = 'SUCCEEDED'");

            cluster.killOrchestrator(); // SIGKILL mid-flight: claims and reports in progress are cut off
            Thread.sleep(2_000);        // workers keep retrying claims (same claim id) and reports
            cluster.startOrchestrator();

            cluster.awaitCondition("all runs SUCCEEDED after restart", Duration.ofSeconds(120),
                    () -> cluster.queryLong("SELECT count(*) FROM workflow_runs WHERE status = 'SUCCEEDED'") == runs);

            assertThat(doneBeforeKill).isLessThan(runs); // the kill really happened mid-workload
            assertThat(cluster.queryLong("SELECT count(*) FROM task_runs WHERE state <> 'SUCCEEDED'")).isZero();
            // Workers alive throughout: nothing was re-claimed, nothing stranded, no stale reports.
            assertThat(cluster.queryLong("SELECT count(*) FROM task_runs WHERE attempt_count <> 1")).isZero();
            assertThat(cluster.queryLong("SELECT count(*) FROM task_attempts WHERE outcome <> 'SUCCEEDED'")).isZero();
            assertThat(cluster.queryLong("SELECT count(*) FROM workflow_events WHERE type = 'REPORT_REJECTED'")).isZero();
            assertThat(fanInViolations(cluster)).isZero();
        }
    }
}
