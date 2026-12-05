package dev.orchestrix.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * M4 gate evidence with real processes: worker crashes are recovered through lease expiry, stale
 * reports are fenced out, and the simulated payment/reservation side effects happen once per task.
 *
 * <p>The orchestrator runs with a 2 s lease and a 250 ms reaper interval so that recovery is quick.
 */
@Timeout(value = 4, unit = TimeUnit.MINUTES)
class WorkerFailureIT {

    private static final String[] FAST_LEASES = {"--orchestrix.lease.duration=2s", "--orchestrix.reaper.interval=250ms"};
    private static final String ALL_BUT_PAYMENT =
            "validate_order,fraud_check,stock_check,reserve_stock_demo,invoice_demo,notification_demo";

    private static UUID submit(Cluster cluster, String orderId) throws Exception {
        HttpResponse<String> r = cluster.post("/api/v1/runs",
                "{\"workflow\":\"order-fulfillment\",\"input\":{\"orderId\":\"" + orderId + "\"}}", null);
        assertThat(r.statusCode()).as(r.body()).isEqualTo(201);
        return UUID.fromString(r.body().replaceAll(".*\"runId\":\"([0-9a-f-]+)\".*", "$1"));
    }

    private static String paymentAttempts(Cluster cluster, UUID run) throws Exception {
        return cluster.queryString("""
                SELECT string_agg(a.attempt_no || ':' || a.outcome, ',' ORDER BY a.attempt_no)
                FROM task_attempts a JOIN task_runs t ON t.id = a.task_run_id
                WHERE t.run_id = ? AND t.task_key = 'payment'""", run);
    }

    @Test
    void workerCrashAfterThePaymentEffectIsRecoveredWithoutChargingTwice() throws Exception {
        try (Cluster cluster = new Cluster("crash-after-effect")) {
            cluster.startOrchestrator(FAST_LEASES);
            Process crasher = cluster.startWorker("crasher", 1, Map.of(
                    "ORCHESTRIX_WORKER_CAPABILITIES", "payment_demo",
                    "ORCHESTRIX_WORKER_FAULTS", "crash-after:payment_demo"));
            cluster.startWorker("others", 2, Map.of("ORCHESTRIX_WORKER_CAPABILITIES", ALL_BUT_PAYMENT));
            UUID run = submit(cluster, "ORD-CRASH-SYNTHETIC");

            // The crasher charges the (simulated) payment, then dies before reporting: exit code 137.
            assertThat(crasher.waitFor(90, TimeUnit.SECONDS)).as("crasher exited").isTrue();
            assertThat(crasher.exitValue()).isEqualTo(137);
            assertThat(cluster.queryLong("SELECT count(*) FROM demo_effects WHERE effect_key = ?", run + ":payment")).isEqualTo(1);
            assertThat(cluster.queryString("SELECT state FROM task_runs WHERE run_id = ? AND task_key = 'payment'", run))
                    .isIn("RUNNING", "RETRY_WAIT"); // nothing was reported

            cluster.startWorker("rescuer", 2, Map.of());
            cluster.awaitCondition("run SUCCEEDED after the crash", Duration.ofSeconds(60),
                    () -> "SUCCEEDED".equals(cluster.queryString("SELECT status FROM workflow_runs WHERE id = ?", run)));

            assertThat(paymentAttempts(cluster, run)).isEqualTo("1:LOST,2:SUCCEEDED");
            // The effect happened once; the retry replayed it.
            assertThat(cluster.queryLong("SELECT count(*) FROM demo_effects WHERE effect_key = ?", run + ":payment")).isEqualTo(1);
            assertThat(cluster.queryLong("SELECT request_count FROM demo_effects WHERE effect_key = ?", run + ":payment")).isEqualTo(2);
            assertThat(cluster.queryString("SELECT output->>'replayed' FROM task_runs WHERE run_id = ? AND task_key = 'payment'", run))
                    .isEqualTo("true");
            assertThat(cluster.queryLong("""
                    SELECT count(*) FROM task_runs t JOIN demo_effects e ON e.effect_key = t.run_id || ':payment'
                    WHERE t.task_key = 'payment' AND t.output->>'paymentId' = e.result->>'paymentId'""")).isEqualTo(1);
            assertThat(cluster.queryLong("SELECT request_count FROM demo_effects WHERE effect_key = ?", run + ":reserve")).isEqualTo(1);
        }
    }

    @Test
    void stalledWorkersLateReportIsRejected() throws Exception {
        try (Cluster cluster = new Cluster("stall-stale-report")) {
            cluster.startOrchestrator(FAST_LEASES);
            Process staller = cluster.startWorker("staller", 1, Map.of(
                    "ORCHESTRIX_WORKER_CAPABILITIES", "payment_demo",
                    "ORCHESTRIX_WORKER_FAULTS", "stall-before-report:payment_demo:8000"));
            cluster.startWorker("others", 2, Map.of("ORCHESTRIX_WORKER_CAPABILITIES", ALL_BUT_PAYMENT));
            UUID run = submit(cluster, "ORD-STALL-SYNTHETIC");

            cluster.awaitCondition("stalled payment attempt reaped", Duration.ofSeconds(60),
                    () -> String.valueOf(paymentAttempts(cluster, run)).startsWith("1:LOST"));
            cluster.startWorker("rescuer", 2, Map.of());
            cluster.awaitCondition("run SUCCEEDED and the late report rejected", Duration.ofSeconds(60),
                    () -> "SUCCEEDED".equals(cluster.queryString("SELECT status FROM workflow_runs WHERE id = ?", run))
                            && cluster.queryLong("SELECT count(*) FROM workflow_events WHERE run_id = ? AND task_key = 'payment' AND type = 'REPORT_REJECTED'", run) >= 1);

            assertThat(staller.isAlive()).isTrue(); // it was paused, not dead
            assertThat(paymentAttempts(cluster, run)).isEqualTo("1:LOST,2:SUCCEEDED");
            assertThat(cluster.queryLong("SELECT count(*) FROM task_runs WHERE run_id = ? AND state <> 'SUCCEEDED'", run)).isZero();
            assertThat(cluster.queryLong("SELECT request_count FROM demo_effects WHERE effect_key = ?", run + ":payment")).isEqualTo(2);
        }
    }

    @Test
    void workerKilledMidWorkloadLosesNoRunsAndDuplicatesNoEffects() throws Exception {
        try (Cluster cluster = new Cluster("worker-kill")) {
            cluster.startOrchestrator(FAST_LEASES);
            Process victim = cluster.startWorker("worker-1", 2);
            cluster.startWorker("worker-2", 2);
            cluster.startWorker("worker-3", 2);
            int runs = 20;
            for (int i = 0; i < runs; i++) {
                submit(cluster, "ORD-" + i + "-SYNTHETIC");
            }
            // Kill worker-1 while it holds attempts. Demo tasks are short, so "saw it holding two"
            // followed by SIGKILL can race with its reports (this failed once on JDK 21 with 0 lost).
            // Freeze it first (SIGSTOP), let any report already in flight land, and only then count
            // what it holds: a frozen process cannot report, so exactly those attempts must be lost.
            String holding = """
                    SELECT count(*) FROM task_runs t JOIN workers w ON w.id = t.owner_worker_id
                    WHERE t.state = 'RUNNING' AND w.name = 'worker-1'""";
            long held = 0;
            for (int tries = 0; tries < 20 && held == 0; tries++) {
                cluster.awaitCondition("worker-1 holds an attempt", Duration.ofSeconds(60), () -> cluster.queryLong(holding) >= 1);
                signal(victim, "STOP");
                Thread.sleep(500);
                held = cluster.queryLong(holding);
                if (held == 0) {
                    signal(victim, "CONT");
                }
            }
            assertThat(held).as("attempts held by the frozen worker-1").isPositive();
            victim.destroyForcibly(); // SIGKILL (delivered to a stopped process too)
            victim.waitFor(10, TimeUnit.SECONDS);

            cluster.awaitCondition("all runs SUCCEEDED", Duration.ofSeconds(120),
                    () -> cluster.queryLong("SELECT count(*) FROM workflow_runs WHERE status = 'SUCCEEDED'") == runs);

            assertThat(cluster.queryLong("SELECT count(*) FROM task_runs WHERE state <> 'SUCCEEDED'")).isZero();
            long lost = cluster.queryLong("SELECT count(*) FROM task_attempts WHERE outcome = 'LOST'");
            System.out.println("worker-kill: attempts LOST = " + lost
                    + ", total attempts = " + cluster.queryLong("SELECT count(*) FROM task_attempts"));
            assertThat(lost).isEqualTo(held);
            // Every lost attempt belonged to the killed worker and its task finished on another worker.
            assertThat(cluster.queryLong("""
                    SELECT count(*) FROM task_attempts a JOIN workers w ON w.id = a.worker_id
                    WHERE a.outcome = 'LOST' AND w.name <> 'worker-1'""")).isZero();
            // One effect row per effectful task, and each task's output is that row's result.
            assertThat(cluster.queryLong("SELECT count(*) FROM demo_effects")).isEqualTo(runs * 2L);
            assertThat(cluster.queryLong("""
                    SELECT count(*) FROM task_runs t JOIN demo_effects e ON e.effect_key = t.run_id || ':' || t.task_key
                    WHERE t.task_key = 'payment' AND t.output->>'paymentId' = e.result->>'paymentId'""")).isEqualTo(runs);
            assertThat(cluster.queryLong("""
                    SELECT count(*) FROM task_runs t JOIN demo_effects e ON e.effect_key = t.run_id || ':' || t.task_key
                    WHERE t.task_key = 'reserve' AND t.output->>'reservationId' = e.result->>'reservationId'""")).isEqualTo(runs);
        }
    }

    /** Sends a POSIX signal (STOP, CONT) to a child process; Linux and macOS only, like the rest of this suite. */
    private static void signal(Process process, String signal) throws Exception {
        int exit = new ProcessBuilder("kill", "-" + signal, Long.toString(process.pid())).inheritIO().start().waitFor();
        assertThat(exit).as("kill -" + signal).isZero();
    }
}
