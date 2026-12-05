package dev.orchestrix.orchestrator.worker;

import static dev.orchestrix.engine.dag.TaskDefinition.of;
import static org.assertj.core.api.Assertions.assertThat;

import dev.orchestrix.engine.dag.RetryPolicy;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.orchestrator.OrchestratorApplication;
import dev.orchestrix.orchestrator.definition.WorkflowService;
import dev.orchestrix.orchestrator.run.RunService;
import dev.orchestrix.orchestrator.run.RunService.SubmitRunRequest;
import dev.orchestrix.orchestrator.run.RunStore;
import dev.orchestrix.orchestrator.support.DatabaseTest;
import dev.orchestrix.orchestrator.support.TestHandlers;
import dev.orchestrix.worker.OrchestratorClient;
import dev.orchestrix.worker.WorkerConfig;
import dev.orchestrix.worker.WorkerRuntime;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * A real {@link WorkerRuntime} against the orchestrator over HTTP: the worker renews leases while
 * its handler runs, and abandons the attempt (interrupting the handler, reporting nothing) when the
 * orchestrator refuses a renewal or the attempt's timeout elapses.
 */
@SpringBootTest(classes = OrchestratorApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "orchestrix.lease.duration=900ms")
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WorkerLeaseIT extends DatabaseTest {

    @Autowired Environment environment;
    @Autowired WorkflowService workflows;
    @Autowired RunService runs;
    @Autowired RunStore store;
    @Autowired JdbcTemplate jdbc;

    private WorkerRuntime worker;

    @BeforeEach
    void start() throws Exception {
        jdbc.execute("TRUNCATE workflow_runs CASCADE");
        TestHandlers.SLOW_INTERRUPTED.set(0);
        URI url = URI.create("http://localhost:" + environment.getProperty("local.server.port"));
        WorkerConfig config = WorkerConfig.of(url, "lease-it-worker", 2, WORKER_TOKEN);
        worker = new WorkerRuntime(config, TestHandlers.registry(), new OrchestratorClient(config));
        worker.start();
    }

    @AfterEach
    void stop() {
        worker.close();
    }

    private UUID submit(String name, Long timeoutMs) {
        workflows.register(new WorkflowDefinition(name, 1, List.of(
                of("s", "slow").withTimeoutMs(timeoutMs).withRetry(new RetryPolicy(1, 0, 0)))));
        return runs.submit(new SubmitRunRequest(name, null, Map.of()), null).runId();
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(50);
        }
    }

    private String taskState(UUID run) {
        return jdbc.queryForObject("SELECT state FROM task_runs WHERE run_id = ?", String.class, run);
    }

    @Test
    void workerKeepsItsLeaseAliveWhileTheHandlerRuns() throws Exception {
        UUID run = submit("lease-keepalive", null);
        await("task running", () -> "RUNNING".equals(taskState(run)));
        Thread.sleep(2_500); // almost three lease durations
        assertThat(store.reapExpired(100)).isZero();
        assertThat(taskState(run)).isEqualTo("RUNNING");
    }

    @Test
    void refusedRenewalMakesTheWorkerAbandonTheAttempt() throws Exception {
        UUID run = submit("lease-refused", null);
        await("task running", () -> "RUNNING".equals(taskState(run)));
        // Simulate the worker being presumed dead: lapse the lease and reap it.
        jdbc.update("UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE run_id = ?", run);
        assertThat(store.reapExpired(100)).isEqualTo(1);

        await("worker abandons the attempt", () -> worker.attemptsRevoked() == 1);
        assertThat(TestHandlers.SLOW_INTERRUPTED.get()).isEqualTo(1);
        assertThat(taskState(run)).isEqualTo("FAILED"); // single-attempt policy
        Thread.sleep(300);
        // The worker discarded its result instead of reporting it.
        assertThat(worker.reportsApplied() + worker.reportsRejected()).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM workflow_events WHERE type = 'REPORT_REJECTED'", Integer.class)).isZero();
    }

    @Test
    void attemptTimeoutInterruptsTheHandlerAndTheOrchestratorTimesItOut() throws Exception {
        UUID run = submit("lease-timeout", 1_000L);
        await("worker hits the timeout", () -> worker.attemptsRevoked() == 1);
        assertThat(TestHandlers.SLOW_INTERRUPTED.get()).isEqualTo(1);
        await("deadline passes", () -> Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT attempt_deadline <= now() FROM task_runs WHERE run_id = ?", Boolean.class, run)));
        assertThat(store.reapExpired(100)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT outcome FROM task_attempts", String.class)).isEqualTo("TIMED_OUT");
        assertThat(jdbc.queryForObject("SELECT status FROM workflow_runs WHERE id = ?", String.class, run)).isEqualTo("FAILED");
    }
}
