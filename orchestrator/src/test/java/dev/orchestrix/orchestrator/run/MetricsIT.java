package dev.orchestrix.orchestrator.run;

import static dev.orchestrix.engine.dag.TaskDefinition.of;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.TaskResult;
import dev.orchestrix.orchestrator.OrchestratorApplication;
import dev.orchestrix.orchestrator.definition.WorkflowService;
import dev.orchestrix.orchestrator.metrics.QueueMetrics;
import dev.orchestrix.orchestrator.run.RunService.SubmitRunRequest;
import dev.orchestrix.orchestrator.run.RunStore.Claim;
import dev.orchestrix.orchestrator.support.DatabaseTest;
import dev.orchestrix.orchestrator.support.TestHandlers;
import dev.orchestrix.orchestrator.worker.WorkerStore;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.JdbcTemplate;

/** The orchestrix.* meters count committed transitions only, and are exposed for Prometheus. */
@SpringBootTest(classes = OrchestratorApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class MetricsIT extends DatabaseTest {

    @Autowired WorkflowService workflows;
    @Autowired RunService runs;
    @Autowired RunStore store;
    @Autowired WorkerStore workers;
    @Autowired MeterRegistry registry;
    @Autowired QueueMetrics queue;
    @Autowired JdbcTemplate jdbc;
    @LocalServerPort int port;

    private static final Set<String> TYPES = Set.copyOf(TestHandlers.TYPES);

    @BeforeEach
    void cleanRuns() {
        // The Spring context (and so the database) is shared with other test classes; claimNext
        // takes the oldest claimable run, which must be this test's.
        jdbc.execute("TRUNCATE workflow_runs CASCADE");
    }

    @AfterEach
    void reset() {
        store.setFaultInjector(p -> {});
    }

    private double events(String type) {
        var counter = registry.find("orchestrix.events").tag("type", type).counter();
        return counter == null ? 0 : counter.count();
    }

    private long timerCount(String name, String... tags) {
        var timer = registry.find(name).tags(tags).timer();
        return timer == null ? 0 : timer.count();
    }

    @Test
    void committedTransitionsAreCountedAndRolledBackOnesAreNot() throws Exception {
        workflows.register(new WorkflowDefinition("metrics-wf", 1, List.of(of("a", "noop"), of("b", "noop", "a"))));
        UUID worker = workers.register("metrics-worker", TestHandlers.TYPES, 4);
        double started = events("TASK_STARTED");
        double succeeded = events("TASK_SUCCEEDED");
        long delays = timerCount("orchestrix.scheduling.delay");
        long attempts = timerCount("orchestrix.attempt.duration", "outcome", "SUCCEEDED");
        long runsFinished = timerCount("orchestrix.run.duration", "status", "SUCCEEDED");

        UUID runId = runs.submit(new SubmitRunRequest("metrics-wf", null, Map.of()), null).runId();
        Claim a = store.claimNext(worker, TYPES, null).orElseThrow();

        // A completion that rolls back records nothing.
        store.setFaultInjector(point -> {
            throw new TransientDataAccessResourceException("injected at " + point);
        });
        assertThatThrownBy(() -> store.complete(a.taskRunId(), worker, a.fencingToken(), TaskResult.success(Map.of())))
                .isInstanceOf(DataAccessException.class);
        store.setFaultInjector(p -> {});
        assertThat(events("TASK_SUCCEEDED")).isEqualTo(succeeded);
        assertThat(timerCount("orchestrix.attempt.duration", "outcome", "SUCCEEDED")).isEqualTo(attempts);

        store.complete(a.taskRunId(), worker, a.fencingToken(), TaskResult.success(Map.of()));
        Claim b = store.claimNext(worker, TYPES, null).orElseThrow();
        store.complete(b.taskRunId(), worker, b.fencingToken(), TaskResult.success(Map.of()));

        assertThat(jdbc.queryForObject("SELECT status FROM workflow_runs WHERE id = ?", String.class, runId)).isEqualTo("SUCCEEDED");
        assertThat(events("TASK_STARTED") - started).isEqualTo(2);
        assertThat(events("TASK_SUCCEEDED") - succeeded).isEqualTo(2);
        assertThat(timerCount("orchestrix.scheduling.delay") - delays).isEqualTo(2);
        assertThat(timerCount("orchestrix.attempt.duration", "outcome", "SUCCEEDED") - attempts).isEqualTo(2);
        assertThat(timerCount("orchestrix.run.duration", "status", "SUCCEEDED") - runsFinished).isEqualTo(1);

        // Gauges come from a database sample.
        workflows.register(new WorkflowDefinition("metrics-wide", 1, List.of(of("x", "noop"), of("y", "noop"))));
        runs.submit(new SubmitRunRequest("metrics-wide", null, Map.of()), null);
        queue.sample();
        assertThat(registry.get("orchestrix.queue.depth").gauge().value()).isGreaterThanOrEqualTo(2);
        assertThat(registry.get("orchestrix.workers.healthy").gauge().value()).isGreaterThanOrEqualTo(1);

        HttpResponse<String> scrape = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/prometheus")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(scrape.statusCode()).isEqualTo(200);
        assertThat(scrape.body())
                .contains("orchestrix_events_total{type=\"TASK_STARTED\"}")
                .contains("orchestrix_scheduling_delay_seconds_bucket")
                .contains("orchestrix_queue_depth")
                .contains("hikaricp_connections_pending")
                .doesNotContain(runId.toString());
    }
}
