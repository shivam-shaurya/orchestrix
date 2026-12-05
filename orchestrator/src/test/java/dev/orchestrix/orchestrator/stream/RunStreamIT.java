package dev.orchestrix.orchestrator.stream;

import static dev.orchestrix.engine.dag.TaskDefinition.of;
import static org.assertj.core.api.Assertions.assertThat;

import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.TaskResult;
import dev.orchestrix.orchestrator.OrchestratorApplication;
import dev.orchestrix.orchestrator.definition.WorkflowService;
import dev.orchestrix.orchestrator.run.RunService;
import dev.orchestrix.orchestrator.run.RunService.SubmitRunRequest;
import dev.orchestrix.orchestrator.run.RunStore;
import dev.orchestrix.orchestrator.run.RunStore.Claim;
import dev.orchestrix.orchestrator.support.DatabaseTest;
import dev.orchestrix.orchestrator.support.Http;
import dev.orchestrix.orchestrator.support.TestHandlers;
import dev.orchestrix.orchestrator.worker.WorkerStore;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;

/** SSE run streams over real HTTP: live delivery, ordering, resume with Last-Event-ID, limits. */
@SpringBootTest(classes = OrchestratorApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"orchestrix.streams.max-connections=2", "orchestrix.streams.keep-alive=300ms",
            "orchestrix.streams.poll-interval=100ms"})
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class RunStreamIT extends DatabaseTest {

    private static final AtomicInteger NAMES = new AtomicInteger();

    @Autowired Environment environment;
    @Autowired JdbcTemplate jdbc;
    @Autowired WorkflowService workflows;
    @Autowired RunService runs;
    @Autowired RunStore store;
    @Autowired WorkerStore workers;
    @Autowired RunEventStreams streams;

    private Http http;
    private UUID worker;

    /** One parsed SSE event. */
    record Sse(String id, String event, String data) {}

    @BeforeEach
    void setUp() throws Exception {
        http = new Http(environment.getProperty("local.server.port"));
        jdbc.execute("TRUNCATE workflow_runs CASCADE");
        worker = workers.register("stream-it", TestHandlers.TYPES, 4);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (streams.openStreams() > 0 && System.nanoTime() < deadline) {
            Thread.sleep(50); // streams of earlier tests are dropped at their next keep-alive
        }
    }

    private UUID submitChain() {
        String name = "stream-wf-" + NAMES.incrementAndGet();
        workflows.register(new WorkflowDefinition(name, 1, List.of(of("a", "noop"), of("b", "noop", "a"))));
        return runs.submit(new SubmitRunRequest(name, null, Map.of()), null).runId();
    }

    private void completeNext() {
        Claim c = store.claimNext(worker, Set.copyOf(TestHandlers.TYPES), null).orElseThrow();
        store.complete(c.taskRunId(), worker, c.fencingToken(), TaskResult.success(Map.of()));
    }

    /** Opens a stream and collects events until the server ends it (or the timeout passes). */
    private CompletableFuture<List<Sse>> open(UUID run, String query, String lastEventId) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(http.base() + "/api/v1/runs/" + run + "/stream" + query))
                .header("Accept", "text/event-stream").timeout(Duration.ofSeconds(30)).GET();
        if (lastEventId != null) {
            request.header("Last-Event-ID", lastEventId);
        }
        return http.client().sendAsync(request.build(), HttpResponse.BodyHandlers.ofLines()).thenApply(response -> {
            assertThat(response.statusCode()).isEqualTo(200);
            return parse(response.body());
        });
    }

    private static List<Sse> parse(Stream<String> lines) {
        List<Sse> events = new ArrayList<>();
        String id = null;
        String event = null;
        StringBuilder data = new StringBuilder();
        for (String line : (Iterable<String>) lines::iterator) {
            if (line.isEmpty()) {
                if (event != null || data.length() > 0) {
                    events.add(new Sse(id, event, data.toString()));
                }
                id = null;
                event = null;
                data.setLength(0);
            } else if (line.startsWith("id:")) {
                id = line.substring(3).trim();
            } else if (line.startsWith("event:")) {
                event = line.substring(6).trim();
            } else if (line.startsWith("data:")) {
                String value = line.substring(5);
                data.append(value.startsWith(" ") ? value.substring(1) : value); // SSE spec: strip one leading space
            }
        }
        return events;
    }

    private long storedEvents(UUID run) {
        return jdbc.queryForObject("SELECT count(*) FROM workflow_events WHERE run_id = ?", Long.class, run);
    }

    @Test
    void streamDeliversEveryEventInOrderLiveAndEndsWhenTheRunFinishes() throws Exception {
        UUID run = submitChain();
        CompletableFuture<List<Sse>> live = open(run, "", null);
        Thread.sleep(300); // initial backfill delivered; the rest arrives live
        completeNext();
        Thread.sleep(200);
        completeNext();

        List<Sse> received = live.get(20, TimeUnit.SECONDS);
        List<Sse> events = received.stream().filter(e -> "workflow-event".equals(e.event())).toList();
        assertThat(events).hasSize((int) storedEvents(run));
        for (int i = 0; i < events.size(); i++) {
            assertThat(events.get(i).id()).isEqualTo(Long.toString(i + 1)); // contiguous, no duplicates
            assertThat(events.get(i).data()).contains("\"seq\":" + (i + 1));
        }
        assertThat(events.get(events.size() - 1).data()).contains("RUN_SUCCEEDED");
        assertThat(received.get(received.size() - 1)).isEqualTo(new Sse(null, "end", "SUCCEEDED"));
    }

    @Test
    void reconnectWithLastEventIdResumesWithoutGapsOrDuplicates() throws Exception {
        UUID run = submitChain();
        completeNext();
        completeNext();
        long total = storedEvents(run);

        List<Sse> resumed = open(run, "", "3").get(20, TimeUnit.SECONDS).stream()
                .filter(e -> "workflow-event".equals(e.event())).toList();
        assertThat(resumed).extracting(Sse::id).first().isEqualTo("4");
        assertThat(resumed).hasSize((int) total - 3);

        // The larger of afterSeq and Last-Event-ID wins; at the end only the end event remains.
        assertThat(open(run, "?afterSeq=1", "5").get(20, TimeUnit.SECONDS).get(0).id()).isEqualTo("6");
        assertThat(open(run, "?afterSeq=" + total, null).get(20, TimeUnit.SECONDS))
                .containsExactly(new Sse(null, "end", "SUCCEEDED"));
    }

    @Test
    void invalidRequestsAndTheConnectionLimit() throws Exception {
        assertThat(http.get("/api/v1/runs/" + UUID.randomUUID() + "/stream").status()).isEqualTo(404);
        UUID run = submitChain();
        assertThat(http.call("GET", "/api/v1/runs/" + run + "/stream", null, Map.of("Last-Event-ID", "abc")).status()).isEqualTo(400);
        assertThat(http.call("POST", "/api/v1/runs/" + run + "/rerun", null, Map.of()).status()).isEqualTo(409); // still running

        CompletableFuture<List<Sse>> first = open(run, "", null);
        CompletableFuture<List<Sse>> second = open(run, "", null);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (streams.openStreams() < 2 && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertThat(http.get("/api/v1/runs/" + run + "/stream").status()).isEqualTo(429);
        completeNext();
        completeNext(); // run finishes: both streams end and free their slots
        assertThat(first.get(20, TimeUnit.SECONDS)).last().isEqualTo(new Sse(null, "end", "SUCCEEDED"));
        assertThat(second.get(20, TimeUnit.SECONDS)).last().isEqualTo(new Sse(null, "end", "SUCCEEDED"));
        assertThat(streams.openStreams()).isZero();
    }
}
