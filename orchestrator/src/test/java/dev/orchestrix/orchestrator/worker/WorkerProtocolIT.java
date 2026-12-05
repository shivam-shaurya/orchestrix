package dev.orchestrix.orchestrator.worker;

import static org.assertj.core.api.Assertions.assertThat;

import dev.orchestrix.contracts.WorkerProtocol;
import dev.orchestrix.orchestrator.OrchestratorApplication;
import dev.orchestrix.orchestrator.support.DatabaseTest;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The internal worker protocol over raw HTTP: authentication, status codes, fencing and idempotent claims. */
@SpringBootTest(classes = OrchestratorApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WorkerProtocolIT extends DatabaseTest {

    private static final JsonMapper JSON = new JsonMapper();
    private final HttpClient http = HttpClient.newHttpClient();

    @Autowired Environment environment;
    @Autowired JdbcTemplate jdbc;

    private record Response(int status, JsonNode body) {}

    @BeforeEach
    void clean() {
        jdbc.execute("TRUNCATE workflow_runs CASCADE");
        jdbc.execute("TRUNCATE demo_effects");
    }

    private Response call(String method, String path, String body, String token) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(
                        URI.create("http://localhost:" + environment.getProperty("local.server.port") + path))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        if (token != null) {
            request.header(WorkerProtocol.TOKEN_HEADER, token);
        }
        HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        return new Response(response.statusCode(), response.body().isEmpty() ? null : JSON.readTree(response.body()));
    }

    private Response internal(String path, String body) throws Exception {
        return call("POST", WorkerProtocol.BASE + path, body, WORKER_TOKEN);
    }

    private String registerWorker(String name, String capabilities) throws Exception {
        Response r = internal("/workers/register",
                "{\"name\":\"" + name + "\",\"capabilities\":" + capabilities + ",\"maxConcurrency\":2}");
        assertThat(r.status()).isEqualTo(201);
        assertThat(r.body().get("heartbeatIntervalMs").asLong()).isPositive();
        return r.body().get("workerId").asString();
    }

    private void submitRun(String workflow) throws Exception {
        assertThat(call("POST", "/api/v1/workflows", """
                {"name":"%s","version":1,"tasks":[{"id":"a","type":"noop"},{"id":"b","type":"echo","dependsOn":["a"]}]}"""
                .formatted(workflow), null).status()).isIn(200, 201);
        assertThat(call("POST", "/api/v1/runs", "{\"workflow\":\"" + workflow + "\"}", null).status()).isEqualTo(201);
    }

    @Test
    void internalRoutesRequireTheWorkerToken() throws Exception {
        String body = "{\"name\":\"w\",\"capabilities\":[\"noop\"],\"maxConcurrency\":1}";
        assertThat(call("POST", WorkerProtocol.BASE + "/workers/register", body, null).status()).isEqualTo(401);
        assertThat(call("POST", WorkerProtocol.BASE + "/workers/register", body, "wrong-token-wrong-token").status()).isEqualTo(401);
        assertThat(call("POST", WorkerProtocol.BASE + "/workers/register", body, WORKER_TOKEN).status()).isEqualTo(201);
        // Public API needs no worker token.
        assertThat(call("GET", "/api/v1/workers", null, null).status()).isEqualTo(200);
    }

    @Test
    void registrationIsValidated() throws Exception {
        assertThat(internal("/workers/register", "{\"name\":\"bad name\",\"capabilities\":[\"noop\"],\"maxConcurrency\":1}").status()).isEqualTo(400);
        assertThat(internal("/workers/register", "{\"name\":\"w\",\"capabilities\":[],\"maxConcurrency\":1}").status()).isEqualTo(400);
        assertThat(internal("/workers/register", "{\"name\":\"w\",\"capabilities\":[\"noop\"],\"maxConcurrency\":0}").status()).isEqualTo(400);
    }

    @Test
    void claimReportAndFencingOverHttp() throws Exception {
        String w1 = registerWorker("w1", "[\"noop\",\"echo\"]");
        String w2 = registerWorker("w2", "[\"noop\",\"echo\"]");
        submitRun("proto-wf");

        String claimId = UUID.randomUUID().toString();
        Response claim = internal("/workers/" + w1 + "/claim", "{\"claimRequestId\":\"" + claimId + "\"}");
        assertThat(claim.status()).isEqualTo(200);
        long taskRunId = claim.body().get("taskRunId").asLong();
        long token = claim.body().get("fencingToken").asLong();
        assertThat(claim.body().get("taskKey").asString()).isEqualTo("a");
        assertThat(claim.body().get("attempt").asInt()).isEqualTo(1);

        // Lost response: retrying the same claim id returns the same assignment.
        Response again = internal("/workers/" + w1 + "/claim", "{\"claimRequestId\":\"" + claimId + "\"}");
        assertThat(again.body().get("taskRunId").asLong()).isEqualTo(taskRunId);
        // Nothing else claimable until 'a' finishes.
        assertThat(internal("/workers/" + w2 + "/claim", "{}").status()).isEqualTo(204);

        String report = "{\"workerId\":\"%s\",\"fencingToken\":%d,\"output\":{\"x\":1}}";
        assertThat(internal("/tasks/" + taskRunId + "/complete", report.formatted(w2, token)).status()).isEqualTo(409);
        assertThat(internal("/tasks/" + taskRunId + "/complete", report.formatted(w1, token + 1)).status()).isEqualTo(409);
        Response applied = internal("/tasks/" + taskRunId + "/complete", report.formatted(w1, token));
        assertThat(applied.status()).isEqualTo(200);
        assertThat(applied.body().get("outcome").asString()).isEqualTo("APPLIED");
        Response duplicate = internal("/tasks/" + taskRunId + "/complete", report.formatted(w1, token));
        assertThat(duplicate.body().get("outcome").asString()).isEqualTo("DUPLICATE");
        assertThat(internal("/tasks/999999/complete", report.formatted(w1, 1)).status()).isEqualTo(404);

        Response b = internal("/workers/" + w2 + "/claim", "{}");
        assertThat(b.body().get("taskKey").asString()).isEqualTo("b");
        assertThat(b.body().get("parentOutputs").get("a").get("x").asInt()).isEqualTo(1);
        Response failed = internal("/tasks/" + b.body().get("taskRunId").asLong() + "/fail",
                "{\"workerId\":\"%s\",\"fencingToken\":%d,\"error\":\"boom\"}".formatted(w2, b.body().get("fencingToken").asLong()));
        assertThat(failed.status()).isEqualTo(200);
        assertThat(jdbc.queryForObject("SELECT status FROM workflow_runs", String.class)).isEqualTo("FAILED");
    }

    @Test
    void workersOnlyReceiveTasksTheyAdvertise() throws Exception {
        String echoOnly = registerWorker("echo-only", "[\"echo\"]");
        submitRun("cap-wf");
        assertThat(internal("/workers/" + echoOnly + "/claim", "{}").status()).isEqualTo(204);
    }

    @Test
    void unknownWorkerGets404SoItCanReRegister() throws Exception {
        String unknown = UUID.randomUUID().toString();
        assertThat(internal("/workers/" + unknown + "/heartbeat", null).status()).isEqualTo(404);
        assertThat(internal("/workers/" + unknown + "/claim", "{}").status()).isEqualTo(404);
        String known = registerWorker("hb", "[\"noop\"]");
        assertThat(internal("/workers/" + known + "/heartbeat", null).status()).isEqualTo(204);
    }

    @Test
    void leaseRenewalRetryableFailureAndEffectsOverHttp() throws Exception {
        String w1 = registerWorker("lw1", "[\"noop\",\"echo\"]");
        String w2 = registerWorker("lw2", "[\"noop\",\"echo\"]");
        submitRun("lease-wf");
        Response claim = internal("/workers/" + w1 + "/claim", "{}");
        assertThat(claim.body().get("leaseDurationMs").asLong()).isPositive();
        assertThat(claim.body().get("timeoutMs").asLong()).isEqualTo(60_000);
        long id = claim.body().get("taskRunId").asLong();
        long token = claim.body().get("fencingToken").asLong();

        String hb = "{\"workerId\":\"%s\",\"fencingToken\":%d}";
        Response renewed = internal("/tasks/" + id + "/heartbeat", hb.formatted(w1, token));
        assertThat(renewed.status()).isEqualTo(200);
        assertThat(renewed.body().get("leaseExpiresInMs").asLong()).isPositive();
        assertThat(internal("/tasks/" + id + "/heartbeat", hb.formatted(w2, token)).status()).isEqualTo(409);
        assertThat(internal("/tasks/999999/heartbeat", hb.formatted(w1, token)).status()).isEqualTo(404);

        Response failed = internal("/tasks/" + id + "/fail",
                "{\"workerId\":\"%s\",\"fencingToken\":%d,\"error\":\"transient\",\"retryable\":true}".formatted(w1, token));
        assertThat(failed.status()).isEqualTo(200);
        assertThat(jdbc.queryForObject("SELECT state FROM task_runs WHERE id = ?", String.class, id)).isEqualTo("RETRY_WAIT");
        assertThat(jdbc.queryForObject("SELECT status FROM workflow_runs", String.class)).isEqualTo("RUNNING");
        assertThat(internal("/tasks/" + id + "/heartbeat", hb.formatted(w1, token)).status()).isEqualTo(409);

        String effect = "{\"effectKey\":\"k-1\",\"effectType\":\"payment_demo\",\"request\":{\"orderId\":\"o\",\"amountMinor\":%d}}";
        Response first = internal("/demo-effects", effect.formatted(5));
        Response replay = internal("/demo-effects", effect.formatted(5));
        assertThat(first.status()).isEqualTo(200);
        assertThat(first.body().get("replayed").asBoolean()).isFalse();
        assertThat(replay.body().get("replayed").asBoolean()).isTrue();
        assertThat(replay.body().get("result").get("paymentId").asString())
                .isEqualTo(first.body().get("result").get("paymentId").asString());
        assertThat(internal("/demo-effects", effect.formatted(6)).status()).isEqualTo(409);
        assertThat(internal("/demo-effects", "{\"effectKey\":\"k\",\"effectType\":\"rm -rf\"}").status()).isEqualTo(400);
        assertThat(call("POST", WorkerProtocol.BASE + "/demo-effects", effect.formatted(5), null).status()).isEqualTo(401);
    }
}
