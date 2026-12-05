package dev.orchestrix.orchestrator.demo;

import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.demo.DemoCatalog;
import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import dev.orchestrix.orchestrator.error.BadRequestException;
import dev.orchestrix.orchestrator.error.ConflictException;
import dev.orchestrix.orchestrator.error.NotFoundException;
import dev.orchestrix.orchestrator.error.TooManyRequestsException;
import dev.orchestrix.orchestrator.error.UnauthorizedException;
import dev.orchestrix.orchestrator.run.RunService;
import dev.orchestrix.orchestrator.run.RunService.SubmitRunRequest;
import dev.orchestrix.orchestrator.worker.WorkerStore;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Restricted demo controls (public API, separate from the internal worker protocol). Everything
 * here is a fixed, bounded action: start N runs of a <em>predefined</em> workflow with synthetic
 * input, or queue one of two fault commands for a worker that opted in to demo faults. There is no
 * arbitrary command, URL, file or container access, and the orchestrator holds no Docker socket:
 * a "crash" is the worker process terminating itself when told to.
 *
 * <p>Disabled unless {@code orchestrix.demo.controls-enabled=true} (then every POST here is 404).
 * Every POST needs a live session in {@code X-Demo-Session} (401 otherwise) and spends its quota
 * (429 when exhausted).
 */
@RestController
@RequestMapping("/api/v1/demo")
public class DemoController {

    public static final String SESSION_HEADER = "X-Demo-Session";
    private static final long MIN_PARTITION_MS = 1_000;
    private static final long MAX_PARTITION_MS = 60_000;

    public record DemoInfo(boolean controlsEnabled, List<String> workflows, Map<String, Integer> limits) {}

    public record SessionView(UUID sessionId, Instant expiresAt, int runsStarted, int faultsInjected, Map<String, Integer> limits) {}

    public record WorkloadRequest(String workflow, Integer count, Long holdMs) {}

    public record WorkloadResponse(String workflow, List<UUID> runIds) {}

    public record PartitionRequest(Long durationMs) {}

    public record CommandResponse(UUID workerId, String command) {}

    private final DemoSessions sessions;
    private final RunService runs;
    private final WorkerStore workers;
    private final JdbcTemplate jdbc;
    private final OrchestrixProperties properties;
    private final List<String> workflows = DemoCatalog.definitions().stream().map(WorkflowDefinition::name).toList();

    public DemoController(DemoSessions sessions, RunService runs, WorkerStore workers, JdbcTemplate jdbc, OrchestrixProperties properties) {
        this.sessions = sessions;
        this.runs = runs;
        this.workers = workers;
        this.jdbc = jdbc;
        this.properties = properties;
    }

    /** Always available, so the console knows whether to offer controls. */
    @GetMapping
    public DemoInfo info() {
        return new DemoInfo(properties.demo().controlsEnabled(), workflows, sessions.limits());
    }

    @PostMapping("/sessions")
    public ResponseEntity<SessionView> createSession() {
        requireEnabled();
        DemoSessions.Session s = sessions.create();
        return ResponseEntity.created(URI.create("/api/v1/demo/sessions/" + s.id())).body(view(s));
    }

    @GetMapping("/sessions/{sessionId}")
    public SessionView session(@PathVariable UUID sessionId) {
        requireEnabled();
        return view(sessions.get(sessionId));
    }

    /** Starts {@code count} runs of a predefined workflow with synthetic input. 202 with the run ids. */
    @PostMapping("/workloads")
    public ResponseEntity<WorkloadResponse> startWorkload(
            @RequestHeader(name = SESSION_HEADER, required = false) String sessionHeader,
            @RequestBody WorkloadRequest request) {
        requireEnabled();
        UUID session = sessionId(sessionHeader);
        if (request == null || request.workflow() == null || !workflows.contains(request.workflow())) {
            throw new BadRequestException("workflow must be one of " + workflows);
        }
        int count = request.count() == null ? 1 : request.count();
        if (count < 1 || count > properties.demo().maxRunsPerRequest()) {
            throw new BadRequestException("count must be between 1 and " + properties.demo().maxRunsPerRequest());
        }
        if (request.holdMs() != null && (request.holdMs() < 0 || request.holdMs() > 20_000)) {
            throw new BadRequestException("holdMs must be between 0 and 20000");
        }
        Integer active = jdbc.queryForObject(
                "SELECT count(*) FROM workflow_runs WHERE status IN ('RUNNING', 'FAILING')", Integer.class);
        if (active != null && active + count > properties.demo().maxActiveRuns()) {
            throw new TooManyRequestsException("system busy: " + active + " active runs (limit "
                    + properties.demo().maxActiveRuns() + "); try again when some finish");
        }
        sessions.spendRuns(session, count);
        String batch = Long.toString(ThreadLocalRandom.current().nextLong(0x10000, 0xFFFFF), 16).toUpperCase();
        List<UUID> ids = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            Map<String, Object> input = new HashMap<>(DemoCatalog.syntheticInput(request.workflow(), batch, i));
            if (request.holdMs() != null) {
                input.put("holdMs", request.holdMs());
            }
            ids.add(runs.submit(new SubmitRunRequest(request.workflow(), null, input), null, session).runId());
        }
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(new WorkloadResponse(request.workflow(), ids));
    }

    /** Tells an opted-in worker to terminate abruptly (exit code 137) on its next heartbeat. */
    @PostMapping("/workers/{workerId}/crash")
    public ResponseEntity<CommandResponse> crash(
            @RequestHeader(name = SESSION_HEADER, required = false) String sessionHeader, @PathVariable UUID workerId) {
        return command(sessionHeader, workerId, "CRASH");
    }

    /**
     * Tells an opted-in worker to act as if cut off from the orchestrator for {@code durationMs}
     * (default lease duration + 5 s): its attempts are reaped, and its late reports are rejected.
     */
    @PostMapping("/workers/{workerId}/partition")
    public ResponseEntity<CommandResponse> partition(
            @RequestHeader(name = SESSION_HEADER, required = false) String sessionHeader, @PathVariable UUID workerId,
            @RequestBody(required = false) PartitionRequest request) {
        long duration = request == null || request.durationMs() == null
                ? properties.lease().duration().toMillis() + 5_000
                : request.durationMs();
        if (duration < MIN_PARTITION_MS || duration > MAX_PARTITION_MS) {
            throw new BadRequestException("durationMs must be between " + MIN_PARTITION_MS + " and " + MAX_PARTITION_MS);
        }
        return command(sessionHeader, workerId, "PARTITION:" + duration);
    }

    private ResponseEntity<CommandResponse> command(String sessionHeader, UUID workerId, String command) {
        requireEnabled();
        UUID session = sessionId(sessionHeader);
        sessions.spendFault(session);
        WorkerStore.CommandOutcome outcome = workers.queueCommand(workerId, command, properties.worker().staleAfter());
        switch (outcome) {
            case QUEUED -> {
                return ResponseEntity.status(HttpStatus.ACCEPTED).body(new CommandResponse(workerId, command));
            }
            case NOT_FOUND -> {
                sessions.refundFault(session);
                throw new NotFoundException("worker " + workerId + " not found");
            }
            default -> {
                sessions.refundFault(session);
                throw new ConflictException("worker " + workerId + " does not accept demo faults, is not healthy,"
                        + " or already has a command pending");
            }
        }
    }

    private void requireEnabled() {
        if (!properties.demo().controlsEnabled()) {
            throw new NotFoundException("demo controls are disabled on this deployment");
        }
    }

    private static UUID sessionId(String header) {
        if (header == null || header.isBlank()) {
            throw new UnauthorizedException("missing " + SESSION_HEADER + " header; create a session with POST /api/v1/demo/sessions");
        }
        try {
            return UUID.fromString(header.trim());
        } catch (IllegalArgumentException e) {
            throw new UnauthorizedException("malformed " + SESSION_HEADER + " header");
        }
    }

    private SessionView view(DemoSessions.Session s) {
        return new SessionView(s.id(), s.expiresAt(), s.runsStarted(), s.faultsInjected(), sessions.limits());
    }
}
