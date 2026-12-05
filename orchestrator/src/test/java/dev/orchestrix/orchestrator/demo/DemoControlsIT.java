package dev.orchestrix.orchestrator.demo;

import static org.assertj.core.api.Assertions.assertThat;

import dev.orchestrix.contracts.WorkerProtocol;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.demo.DemoCatalog;
import dev.orchestrix.orchestrator.OrchestratorApplication;
import dev.orchestrix.orchestrator.definition.WorkflowService;
import dev.orchestrix.orchestrator.support.DatabaseTest;
import dev.orchestrix.orchestrator.support.Http;
import dev.orchestrix.orchestrator.support.Http.Response;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;

/** Restricted demo controls: sessions, quotas, input limits, capacity limits and worker fault commands. */
@SpringBootTest(classes = OrchestratorApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "orchestrix.demo.controls-enabled=true",
            "orchestrix.demo.max-active-sessions=3",
            "orchestrix.demo.max-runs-per-session=5",
            "orchestrix.demo.max-runs-per-request=3",
            "orchestrix.demo.max-faults-per-session=2",
            "orchestrix.demo.max-active-runs=8"
        })
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class DemoControlsIT extends DatabaseTest {

    @Autowired Environment environment;
    @Autowired JdbcTemplate jdbc;
    @Autowired WorkflowService workflows;

    private Http http;

    @BeforeEach
    void setUp() {
        http = new Http(environment.getProperty("local.server.port"));
        jdbc.execute("TRUNCATE workflow_runs CASCADE");
        jdbc.execute("DELETE FROM demo_sessions");
        jdbc.execute("UPDATE workers SET pending_command = NULL");
        for (WorkflowDefinition definition : DemoCatalog.definitions()) {
            workflows.register(definition);
        }
    }

    private String session() throws Exception {
        Response r = http.post("/api/v1/demo/sessions", null);
        assertThat(r.status()).as(r.raw()).isEqualTo(201);
        return r.body().get("sessionId").asString();
    }

    private Response workload(String session, String body) throws Exception {
        return http.post("/api/v1/demo/workloads", body, session == null ? Map.of() : Map.of(DemoController.SESSION_HEADER, session));
    }

    private String registerWorker(String name, boolean acceptsFaults) throws Exception {
        Response r = http.post(WorkerProtocol.BASE + "/workers/register",
                "{\"name\":\"" + name + "\",\"capabilities\":[\"noop\"],\"maxConcurrency\":1,\"acceptsDemoFaults\":" + acceptsFaults + "}",
                Map.of(WorkerProtocol.TOKEN_HEADER, WORKER_TOKEN));
        assertThat(r.status()).isEqualTo(201);
        return r.body().get("workerId").asString();
    }

    private Response workerHeartbeat(String workerId) throws Exception {
        return http.post(WorkerProtocol.BASE + "/workers/" + workerId + "/heartbeat", null, Map.of(WorkerProtocol.TOKEN_HEADER, WORKER_TOKEN));
    }

    @Test
    void infoListsPredefinedWorkflowsAndLimits() throws Exception {
        Response info = http.get("/api/v1/demo");
        assertThat(info.body().get("controlsEnabled").asBoolean()).isTrue();
        assertThat(info.body().get("workflows").toString()).contains("order-fulfillment", "ci-pipeline", "recovery-demo");
        assertThat(info.body().get("limits").get("maxRunsPerSession").asInt()).isEqualTo(5);
    }

    @Test
    void workloadsNeedALiveSessionAndValidInput() throws Exception {
        String body = "{\"workflow\":\"ci-pipeline\",\"count\":1}";
        assertThat(workload(null, body).status()).isEqualTo(401);
        assertThat(workload("not-a-uuid", body).status()).isEqualTo(401);
        assertThat(workload(UUID.randomUUID().toString(), body).status()).isEqualTo(401);

        String s = session();
        assertThat(workload(s, "{\"workflow\":\"rm -rf /\",\"count\":1}").status()).isEqualTo(400);
        assertThat(workload(s, "{\"workflow\":\"ci-pipeline\",\"count\":4}").status()).isEqualTo(400); // > per-request max
        assertThat(workload(s, "{\"workflow\":\"ci-pipeline\",\"count\":0}").status()).isEqualTo(400);
        assertThat(workload(s, "{\"workflow\":\"recovery-demo\",\"holdMs\":999999}").status()).isEqualTo(400);

        Response ok = workload(s, "{\"workflow\":\"recovery-demo\",\"count\":2,\"holdMs\":2000}");
        assertThat(ok.status()).as(ok.raw()).isEqualTo(202);
        assertThat(ok.body().get("runIds").size()).isEqualTo(2);
        UUID run = UUID.fromString(ok.body().get("runIds").get(0).asString());
        assertThat(jdbc.queryForObject("SELECT demo_session_id::text FROM workflow_runs WHERE id = ?", String.class, run)).isEqualTo(s);
        assertThat(jdbc.queryForObject("SELECT input->>'synthetic' FROM workflow_runs WHERE id = ?", String.class, run)).isEqualTo("true");
        assertThat(jdbc.queryForObject("SELECT input->>'holdMs' FROM workflow_runs WHERE id = ?", String.class, run)).isEqualTo("2000");

        // Session expiry.
        jdbc.update("UPDATE demo_sessions SET expires_at = now() - interval '1 second' WHERE id = ?::uuid", s);
        assertThat(workload(s, body).status()).isEqualTo(401);
    }

    @Test
    void runQuotaIsEnforcedEvenUnderConcurrency() throws Exception {
        String s = session();
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            CyclicBarrier start = new CyclicBarrier(8);
            List<Future<Integer>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                results.add(pool.submit(() -> {
                    start.await();
                    return workload(s, "{\"workflow\":\"ci-pipeline\",\"count\":1}").status();
                }));
            }
            int accepted = 0;
            int limited = 0;
            for (Future<Integer> f : results) {
                int status = f.get(20, TimeUnit.SECONDS);
                accepted += status == 202 ? 1 : 0;
                limited += status == 429 ? 1 : 0;
            }
            assertThat(accepted).isEqualTo(5);
            assertThat(limited).isEqualTo(3);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM workflow_runs", Integer.class)).isEqualTo(5);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void activeRunCapAndSessionCapReturn429() throws Exception {
        String a = session();
        String b = session();
        assertThat(workload(a, "{\"workflow\":\"ci-pipeline\",\"count\":3}").status()).isEqualTo(202);
        assertThat(workload(b, "{\"workflow\":\"ci-pipeline\",\"count\":3}").status()).isEqualTo(202);
        // 6 active (nothing executes them); cap is 8.
        Response busy = workload(b, "{\"workflow\":\"ci-pipeline\",\"count\":3}");
        assertThat(busy.status()).isEqualTo(429);
        assertThat(busy.raw()).contains("active runs");

        session(); // third
        assertThat(http.post("/api/v1/demo/sessions", null).status()).isEqualTo(429);
        // Expired sessions free a slot.
        jdbc.update("UPDATE demo_sessions SET expires_at = now() - interval '1 second' WHERE id = ?::uuid", a);
        assertThat(http.post("/api/v1/demo/sessions", null).status()).isEqualTo(201);
    }

    @Test
    void crashCommandIsDeliveredOnceToAnOptedInWorker() throws Exception {
        String s = session();
        Map<String, String> h = Map.of(DemoController.SESSION_HEADER, s);
        String sandbox = registerWorker("sandbox", true);
        String regular = registerWorker("regular", false);

        assertThat(http.post("/api/v1/demo/workers/" + regular + "/crash", null, h).status()).isEqualTo(409);
        assertThat(http.post("/api/v1/demo/workers/" + UUID.randomUUID() + "/crash", null, h).status()).isEqualTo(404);
        assertThat(http.post("/api/v1/demo/workers/" + sandbox + "/crash", null, Map.of()).status()).isEqualTo(401);

        assertThat(http.post("/api/v1/demo/workers/" + sandbox + "/crash", null, h).status()).isEqualTo(202);
        // One command at a time.
        assertThat(http.post("/api/v1/demo/workers/" + sandbox + "/partition", "{\"durationMs\":5000}", h).status()).isEqualTo(409);
        assertThat(http.get("/api/v1/workers").raw()).contains("\"pendingCommand\":\"CRASH\"");

        Response delivered = workerHeartbeat(sandbox);
        assertThat(delivered.status()).isEqualTo(200);
        assertThat(delivered.body().get("command").asString()).isEqualTo("CRASH");
        assertThat(workerHeartbeat(sandbox).status()).isEqualTo(204); // at most once

        // Refused commands were refunded: one fault spent so far, quota is 2.
        assertThat(http.get("/api/v1/demo/sessions/" + s).body().get("faultsInjected").asInt()).isEqualTo(1);
        assertThat(http.post("/api/v1/demo/workers/" + sandbox + "/partition", "{\"durationMs\":500}", h).status()).isEqualTo(400);
        assertThat(http.post("/api/v1/demo/workers/" + sandbox + "/partition", "{\"durationMs\":5000}", h).status()).isEqualTo(202);
        assertThat(workerHeartbeat(sandbox).body().get("command").asString()).isEqualTo("PARTITION:5000");
        assertThat(http.post("/api/v1/demo/workers/" + sandbox + "/crash", null, h).status()).isEqualTo(429); // quota
    }

    @Test
    void staleWorkersCannotBeCommanded() throws Exception {
        String s = session();
        String sandbox = registerWorker("old-sandbox", true);
        jdbc.update("UPDATE workers SET heartbeat_at = now() - interval '1 hour' WHERE id = ?::uuid", sandbox);
        assertThat(http.post("/api/v1/demo/workers/" + sandbox + "/crash", null, Map.of(DemoController.SESSION_HEADER, s)).status())
                .isEqualTo(409);
    }
}
