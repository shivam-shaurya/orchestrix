package dev.orchestrix.orchestrator.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.orchestrix.orchestrator.OrchestratorApplication;
import dev.orchestrix.orchestrator.support.DatabaseTest;
import dev.orchestrix.orchestrator.support.TestHandlers;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import dev.orchestrix.worker.OrchestratorClient;
import dev.orchestrix.worker.WorkerConfig;
import dev.orchestrix.worker.WorkerRuntime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** End-to-end over HTTP: a worker (in this JVM, but talking HTTP) executes tasks the orchestrator persists in PostgreSQL. */
@SpringBootTest(classes = OrchestratorApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class ApiIT extends DatabaseTest {

    private static final JsonMapper JSON = new JsonMapper();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @Autowired Environment environment;

    private WorkerRuntime worker;

    @BeforeEach
    void startWorker() throws Exception {
        URI url = URI.create("http://localhost:" + environment.getProperty("local.server.port"));
        WorkerConfig config = WorkerConfig.of(url, "api-it-worker", 4, WORKER_TOKEN);
        worker = new WorkerRuntime(config, TestHandlers.registry(), new OrchestratorClient(config));
        worker.start();
    }

    @AfterEach
    void stopWorker() {
        worker.close();
    }

    private record Response(int status, JsonNode body) {}

    private Response call(String method, String path, String body, String idempotencyKey) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(
                        URI.create("http://localhost:" + environment.getProperty("local.server.port") + path))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        if (idempotencyKey != null) {
            request.header("Idempotency-Key", idempotencyKey);
        }
        HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        JsonNode json = response.body().isEmpty() ? null : JSON.readTree(response.body());
        return new Response(response.statusCode(), json);
    }

    private static final String DIAMOND = """
            {"name":"api-diamond","version":1,"tasks":[
              {"id":"validate","type":"noop"},
              {"id":"fraud","type":"noop","dependsOn":["validate"]},
              {"id":"stock","type":"noop","dependsOn":["validate"]},
              {"id":"summary","type":"echo","dependsOn":["fraud","stock"]}]}""";

    @Test
    void registerSubmitExecuteAndInspectARun() throws Exception {
        assertThat(call("POST", "/api/v1/workflows", DIAMOND, null).status()).isEqualTo(201);
        assertThat(call("POST", "/api/v1/workflows", DIAMOND, null).status()).isEqualTo(200);

        String submit = """
                {"workflow":"api-diamond","input":{"orderId":"ORD-1"}}""";
        Response created = call("POST", "/api/v1/runs", submit, "order-ORD-1");
        assertThat(created.status()).isEqualTo(201);
        String runId = created.body().get("runId").asString();

        JsonNode detail = null;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            detail = call("GET", "/api/v1/runs/" + runId, null, null).body();
            if (detail.get("run").get("status").asString().equals("SUCCEEDED")) {
                break;
            }
            Thread.sleep(50);
        }
        assertThat(detail.get("run").get("status").asString()).isEqualTo("SUCCEEDED");
        List<String> states = new ArrayList<>();
        detail.get("tasks").forEach(t -> {
            states.add(t.get("state").asString());
            assertThat(t.get("attempts").asInt()).isEqualTo(1);
        });
        assertThat(states).containsOnly("SUCCEEDED").hasSize(4);
        JsonNode summary = detail.get("tasks").get(3);
        assertThat(summary.get("output").get("input").get("orderId").asString()).isEqualTo("ORD-1");
        assertThat(summary.get("output").get("parents").toString()).isEqualTo("[\"fraud\",\"stock\"]");

        JsonNode events = call("GET", "/api/v1/runs/" + runId + "/events", null, null).body();
        for (int i = 0; i < events.size(); i++) {
            assertThat(events.get(i).get("seq").asLong()).isEqualTo(i + 1L);
        }
        assertThat(events.get(0).get("type").asString()).isEqualTo("RUN_STARTED");
        assertThat(events.get(events.size() - 1).get("type").asString()).isEqualTo("RUN_SUCCEEDED");
        JsonNode tail = call("GET", "/api/v1/runs/" + runId + "/events?afterSeq=" + (events.size() - 1), null, null).body();
        assertThat(tail.size()).isEqualTo(1);

        Response replay = call("POST", "/api/v1/runs", submit, "order-ORD-1");
        assertThat(replay.status()).isEqualTo(200);
        assertThat(replay.body().get("runId").asString()).isEqualTo(runId);

        Response conflict = call("POST", "/api/v1/runs", """
                {"workflow":"api-diamond","input":{"orderId":"ORD-2"}}""", "order-ORD-1");
        assertThat(conflict.status()).isEqualTo(409);

        // M5 read models: attempt history with the executing worker, no lease once finished.
        JsonNode tasks = call("GET", "/api/v1/runs/" + runId + "/tasks", null, null).body();
        assertThat(tasks.size()).isEqualTo(4);
        JsonNode attempt = tasks.get(0).get("attemptHistory").get(0);
        assertThat(attempt.get("workerName").asString()).isEqualTo("api-it-worker");
        assertThat(attempt.get("outcome").asString()).isEqualTo("SUCCEEDED");
        assertThat(attempt.get("fencingToken").asLong()).isEqualTo(1);
        assertThat(tasks.get(0).get("leaseExpiresAt").isNull()).isTrue();
        assertThat(detail.get("serverTime").isNull()).isFalse();

        // Controlled rerun: a new run with the same definition and input; the original is untouched.
        Response rerun = call("POST", "/api/v1/runs/" + runId + "/rerun", null, null);
        assertThat(rerun.status()).isEqualTo(201);
        assertThat(rerun.body().get("runId").asString()).isNotEqualTo(runId);
        assertThat(rerun.body().get("workflow").asString()).isEqualTo("api-diamond");
        assertThat(call("POST", "/api/v1/runs/00000000-0000-0000-0000-000000000000/rerun", null, null).status()).isEqualTo(404);
    }

    @Test
    void failedTasksStatsAndDisabledDemoControls() throws Exception {
        call("POST", "/api/v1/workflows", """
                {"name":"api-fails","version":1,"tasks":[{"id":"bad","type":"fail"},{"id":"after","type":"noop","dependsOn":["bad"]}]}""", null);
        String runId = call("POST", "/api/v1/runs", "{\"workflow\":\"api-fails\"}", null).body().get("runId").asString();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!call("GET", "/api/v1/runs/" + runId, null, null).body().get("run").get("status").asString().equals("FAILED")) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            Thread.sleep(50);
        }
        JsonNode failed = call("GET", "/api/v1/failed-tasks", null, null).body();
        assertThat(failed.toString()).contains(runId, "\"taskKey\":\"bad\"", "simulated failure");
        assertThat(call("GET", "/api/v1/failed-tasks?limit=0", null, null).status()).isEqualTo(400);

        JsonNode stats = call("GET", "/api/v1/stats", null, null).body();
        assertThat(stats.get("runsByStatus").get("FAILED").asLong()).isPositive();
        assertThat(stats.get("tasksByState").get("SKIPPED").asLong()).isPositive();
        assertThat(stats.get("workersHealthy").asLong()).isPositive();

        // Demo controls are off by default: info says so and every action is 404.
        assertThat(call("GET", "/api/v1/demo", null, null).body().get("controlsEnabled").asBoolean()).isFalse();
        assertThat(call("POST", "/api/v1/demo/sessions", null, null).status()).isEqualTo(404);
        assertThat(call("POST", "/api/v1/demo/workloads", "{\"workflow\":\"ci-pipeline\"}", null).status()).isEqualTo(404);
        // Rerun of a finished failed run is allowed (a running one is a conflict: RunStreamIT).
        assertThat(call("POST", "/api/v1/runs/" + runId + "/rerun", null, null).status()).isEqualTo(201);
    }

    @Test
    void invalidDefinitionsAreRejectedWithAllErrors() throws Exception {
        Response response = call("POST", "/api/v1/workflows", """
                {"name":"cyclic","version":1,"tasks":[
                  {"id":"a","type":"noop","dependsOn":["b"]},
                  {"id":"b","type":"noop","dependsOn":["a"]},
                  {"id":"c","type":"shell"}]}""", null);
        assertThat(response.status()).isEqualTo(400);
        List<String> codes = new ArrayList<>();
        response.body().get("errors").forEach(e -> codes.add(e.get("code").asString()));
        assertThat(codes).containsExactlyInAnyOrder("UNKNOWN_TASK_TYPE", "CYCLE");
    }

    @Test
    void errorStatuses() throws Exception {
        assertThat(call("GET", "/api/v1/runs/00000000-0000-0000-0000-000000000000", null, null).status()).isEqualTo(404);
        assertThat(call("GET", "/api/v1/runs/00000000-0000-0000-0000-000000000000/events", null, null).status()).isEqualTo(404);
        assertThat(call("POST", "/api/v1/runs", "{\"workflow\":\"missing\"}", null).status()).isEqualTo(404);
        assertThat(call("POST", "/api/v1/runs", "{not json", null).status()).isEqualTo(400);
        assertThat(call("POST", "/api/v1/runs", "{}", null).status()).isEqualTo(400);
        assertThat(call("GET", "/api/v1/runs?limit=0", null, null).status()).isEqualTo(400);
        String big = "x".repeat(20_000);
        call("POST", "/api/v1/workflows", DIAMOND, null);
        assertThat(call("POST", "/api/v1/runs", "{\"workflow\":\"api-diamond\",\"input\":{\"blob\":\"" + big + "\"}}", null).status())
                .isEqualTo(400);
        assertThat(call("GET", "/actuator/health", null, null).status()).isEqualTo(200);
        JsonNode workers = call("GET", "/api/v1/workers", null, null).body();
        assertThat(workers.get(0).get("name").asString()).isEqualTo("api-it-worker");
        assertThat(workers.get(0).get("health").asString()).isEqualTo("HEALTHY");
    }
}
