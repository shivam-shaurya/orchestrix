package dev.orchestrix.worker;

import dev.orchestrix.contracts.WorkerProtocol;
import dev.orchestrix.contracts.WorkerProtocol.ClaimRequest;
import dev.orchestrix.contracts.WorkerProtocol.CompleteTaskRequest;
import dev.orchestrix.contracts.WorkerProtocol.EffectRequest;
import dev.orchestrix.contracts.WorkerProtocol.EffectResponse;
import dev.orchestrix.contracts.WorkerProtocol.FailTaskRequest;
import dev.orchestrix.contracts.WorkerProtocol.RegisterWorkerRequest;
import dev.orchestrix.contracts.WorkerProtocol.RegisterWorkerResponse;
import dev.orchestrix.contracts.WorkerProtocol.ReportResponse;
import dev.orchestrix.contracts.WorkerProtocol.TaskAssignment;
import dev.orchestrix.contracts.WorkerProtocol.TaskHeartbeatRequest;
import dev.orchestrix.contracts.WorkerProtocol.TaskHeartbeatResponse;
import dev.orchestrix.contracts.WorkerProtocol.WorkerHeartbeatResponse;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Blocking HTTP client for the worker protocol. Every request has a timeout. Failures are
 * classified so callers can decide what to retry: {@link Unavailable} (network error, 5xx, 429) is
 * retryable; the other exceptions are definitive answers.
 */
public class OrchestratorClient {

    /** Network failure, timeout, 5xx or 429: the request may or may not have been applied; retry. */
    public static final class Unavailable extends Exception {
        private static final long serialVersionUID = 1L;

        Unavailable(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** 404 on a worker route: the orchestrator does not know this worker id (re-register). */
    public static final class UnknownWorker extends Exception {
        private static final long serialVersionUID = 1L;

        UnknownWorker(String message) {
            super(message);
        }
    }

    /** 409/404 on a report or lease renewal: the attempt is no longer current; nothing was recorded. */
    public static final class ReportRejected extends Exception {
        private static final long serialVersionUID = 1L;

        ReportRejected(String message) {
            super(message);
        }
    }

    /** Any other 4xx: a bug or misconfiguration (bad token, invalid request); retrying will not help. */
    public static final class ProtocolError extends RuntimeException {
        private static final long serialVersionUID = 1L;

        ProtocolError(String message) {
            super(message);
        }
    }

    private final URI base;
    private final String token;
    private final Duration timeout;
    private final HttpClient http;
    private final JsonMapper json = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    public OrchestratorClient(WorkerConfig config) {
        this.base = config.orchestratorUrl();
        this.token = config.token();
        this.timeout = config.requestTimeout();
        this.http = HttpClient.newBuilder().connectTimeout(config.requestTimeout()).build();
    }

    public RegisterWorkerResponse register(RegisterWorkerRequest request) throws Unavailable {
        HttpResponse<String> r = post("/workers/register", request);
        expect(r, 201);
        return json.readValue(r.body(), RegisterWorkerResponse.class);
    }

    /** Returns a demo command for this worker, if the orchestrator sent one. */
    public Optional<String> heartbeat(UUID workerId) throws Unavailable, UnknownWorker {
        HttpResponse<String> r = post("/workers/" + workerId + "/heartbeat", null);
        if (r.statusCode() == 404) {
            throw new UnknownWorker("worker " + workerId + " unknown to orchestrator");
        }
        if (r.statusCode() == 200) {
            return Optional.ofNullable(json.readValue(r.body(), WorkerHeartbeatResponse.class).command());
        }
        expect(r, 204);
        return Optional.empty();
    }

    public Optional<TaskAssignment> claim(UUID workerId, UUID claimRequestId) throws Unavailable, UnknownWorker {
        HttpResponse<String> r = post("/workers/" + workerId + "/claim", new ClaimRequest(claimRequestId));
        if (r.statusCode() == 204) {
            return Optional.empty();
        }
        if (r.statusCode() == 404) {
            throw new UnknownWorker("worker " + workerId + " unknown to orchestrator");
        }
        expect(r, 200);
        return Optional.of(json.readValue(r.body(), TaskAssignment.class));
    }

    public ReportResponse complete(long taskRunId, CompleteTaskRequest request) throws Unavailable, ReportRejected {
        return report(post("/tasks/" + taskRunId + "/complete", request));
    }

    public ReportResponse fail(long taskRunId, FailTaskRequest request) throws Unavailable, ReportRejected {
        return report(post("/tasks/" + taskRunId + "/fail", request));
    }

    /** Renews the attempt's lease. {@link ReportRejected} means the attempt was taken away: stop it. */
    public TaskHeartbeatResponse renewLease(long taskRunId, TaskHeartbeatRequest request) throws Unavailable, ReportRejected {
        HttpResponse<String> r = post("/tasks/" + taskRunId + "/heartbeat", request);
        if (r.statusCode() == 409 || r.statusCode() == 404) {
            throw new ReportRejected("HTTP " + r.statusCode() + ": " + r.body());
        }
        expect(r, 200);
        return json.readValue(r.body(), TaskHeartbeatResponse.class);
    }

    /** Calls the simulated external effect service. Safe to retry with the same key. */
    public EffectResponse effect(EffectRequest request) throws Unavailable {
        HttpResponse<String> r = post("/demo-effects", request);
        expect(r, 200);
        return json.readValue(r.body(), EffectResponse.class);
    }

    private ReportResponse report(HttpResponse<String> r) throws ReportRejected {
        if (r.statusCode() == 409 || r.statusCode() == 404) {
            throw new ReportRejected("HTTP " + r.statusCode() + ": " + r.body());
        }
        expect(r, 200);
        return json.readValue(r.body(), ReportResponse.class);
    }

    private HttpResponse<String> post(String path, Object body) throws Unavailable {
        HttpRequest request = HttpRequest.newBuilder(base.resolve(WorkerProtocol.BASE + path))
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .header(WorkerProtocol.TOKEN_HEADER, token)
                .POST(body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)))
                .build();
        HttpResponse<String> response;
        try {
            response = http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new Unavailable(path + ": " + e, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new Unavailable(path + ": interrupted", e);
        }
        if (response.statusCode() >= 500 || response.statusCode() == 429) {
            throw new Unavailable(path + ": HTTP " + response.statusCode(), null);
        }
        return response;
    }

    private static void expect(HttpResponse<String> r, int status) {
        if (r.statusCode() != status) {
            throw new ProtocolError(r.request().uri().getPath() + ": expected HTTP " + status + " but got "
                    + r.statusCode() + ": " + r.body());
        }
    }
}
