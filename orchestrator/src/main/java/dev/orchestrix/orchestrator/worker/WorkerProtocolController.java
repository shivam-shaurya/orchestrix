package dev.orchestrix.orchestrator.worker;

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
import dev.orchestrix.engine.handler.TaskResult;
import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import dev.orchestrix.orchestrator.effect.EffectLedger;
import dev.orchestrix.orchestrator.error.BadRequestException;
import dev.orchestrix.orchestrator.error.ConflictException;
import dev.orchestrix.orchestrator.error.NotFoundException;
import dev.orchestrix.orchestrator.run.RunStore;
import dev.orchestrix.orchestrator.run.RunStore.Claim;
import dev.orchestrix.orchestrator.run.RunStore.CompletionOutcome;
import dev.orchestrix.orchestrator.run.RunStore.Renewal;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Internal worker protocol (see {@link WorkerProtocol}). Authenticated by {@link WorkerAuthFilter}. */
@RestController
@RequestMapping(WorkerProtocol.BASE)
public class WorkerProtocolController {

    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.-]{0,99}");
    private static final Pattern TYPE = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]{0,99}");

    private final WorkerStore workers;
    private final RunStore runs;
    private final EffectLedger effects;
    private final OrchestrixProperties properties;

    public WorkerProtocolController(WorkerStore workers, RunStore runs, EffectLedger effects, OrchestrixProperties properties) {
        this.workers = workers;
        this.runs = runs;
        this.effects = effects;
        this.properties = properties;
    }

    @PostMapping("/workers/register")
    public ResponseEntity<RegisterWorkerResponse> register(@RequestBody RegisterWorkerRequest request) {
        if (request.name() == null || !NAME.matcher(request.name()).matches()) {
            throw new BadRequestException("worker name must match " + NAME.pattern());
        }
        List<String> capabilities = request.capabilities() == null ? List.of() : request.capabilities();
        if (capabilities.isEmpty() || capabilities.size() > 100
                || !capabilities.stream().allMatch(c -> c != null && TYPE.matcher(c).matches())) {
            throw new BadRequestException("capabilities must be 1-100 task type names");
        }
        if (request.maxConcurrency() < 1 || request.maxConcurrency() > 256) {
            throw new BadRequestException("maxConcurrency must be between 1 and 256");
        }
        UUID id = workers.register(request.name(), capabilities.stream().distinct().toList(), request.maxConcurrency(),
                request.demoFaultsAccepted());
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(new RegisterWorkerResponse(id, properties.worker().heartbeatInterval().toMillis()));
    }

    /** 204, or 200 with a demo command for workers that opted in to demo faults. */
    @PostMapping("/workers/{workerId}/heartbeat")
    public ResponseEntity<WorkerHeartbeatResponse> heartbeat(@PathVariable UUID workerId) {
        WorkerStore.HeartbeatResult result = workers.heartbeat(workerId);
        if (!result.known()) {
            throw new NotFoundException("worker " + workerId + " is not registered");
        }
        return result.command() == null
                ? ResponseEntity.noContent().build()
                : ResponseEntity.ok(new WorkerHeartbeatResponse(result.command()));
    }

    /** 200 with an assignment, or 204 when nothing the worker can run is claimable. */
    @PostMapping("/workers/{workerId}/claim")
    public ResponseEntity<TaskAssignment> claim(@PathVariable UUID workerId, @RequestBody(required = false) ClaimRequest request) {
        WorkerStore.Worker worker = workers.find(workerId)
                .orElseThrow(() -> new NotFoundException("worker " + workerId + " is not registered"));
        UUID claimRequestId = request == null ? null : request.claimRequestId();
        return runs.claimNext(worker.id(), worker.capabilities(), claimRequestId)
                .map(c -> ResponseEntity.ok(toAssignment(c)))
                .orElseGet(() -> ResponseEntity.noContent().build());
    }

    @PostMapping("/tasks/{taskRunId}/complete")
    public ReportResponse complete(@PathVariable long taskRunId, @RequestBody CompleteTaskRequest request) {
        requireWorker(request.workerId());
        Map<String, Object> output = request.output() == null ? Map.of() : request.output();
        return report(taskRunId, runs.complete(taskRunId, request.workerId(), request.fencingToken(), TaskResult.success(output)));
    }

    @PostMapping("/tasks/{taskRunId}/fail")
    public ReportResponse fail(@PathVariable long taskRunId, @RequestBody FailTaskRequest request) {
        requireWorker(request.workerId());
        String error = request.error() == null || request.error().isBlank() ? "unspecified failure" : request.error();
        TaskResult failure = request.retryRequested() ? TaskResult.retryableFailure(error) : TaskResult.failure(error);
        return report(taskRunId, runs.complete(taskRunId, request.workerId(), request.fencingToken(), failure));
    }

    /** Renews the lease of a running attempt. 409 tells the worker to abandon the attempt. */
    @PostMapping("/tasks/{taskRunId}/heartbeat")
    public TaskHeartbeatResponse renewLease(@PathVariable long taskRunId, @RequestBody TaskHeartbeatRequest request) {
        requireWorker(request.workerId());
        Renewal renewal = runs.renewLease(taskRunId, request.workerId(), request.fencingToken());
        return switch (renewal.outcome()) {
            case RENEWED -> new TaskHeartbeatResponse(renewal.leaseExpiresInMs());
            case REJECTED -> throw new ConflictException("lease for task " + taskRunId
                    + " not renewed: attempt is no longer current, not owned by this worker, or past its deadline");
            case NOT_FOUND -> throw new NotFoundException("task " + taskRunId + " not found");
        };
    }

    /** The simulated external effect service (see {@link EffectLedger}). */
    @PostMapping("/demo-effects")
    public EffectResponse effect(@RequestBody EffectRequest request) {
        if (request.effectKey() == null || request.effectKey().isEmpty() || request.effectKey().length() > 200) {
            throw new BadRequestException("effectKey must be 1-200 characters");
        }
        if (!EffectLedger.TYPES.contains(request.effectType())) {
            throw new BadRequestException("effectType must be one of " + EffectLedger.TYPES);
        }
        EffectLedger.Outcome outcome = effects.apply(request.effectKey(), request.effectType(),
                request.request() == null ? Map.of() : request.request());
        return new EffectResponse(outcome.result(), outcome.replayed(), outcome.requestCount());
    }

    private static void requireWorker(UUID workerId) {
        if (workerId == null) {
            throw new BadRequestException("workerId is required");
        }
    }

    private static ReportResponse report(long taskRunId, CompletionOutcome outcome) {
        return switch (outcome) {
            case APPLIED, DUPLICATE -> new ReportResponse(outcome.name());
            case STALE -> throw new ConflictException("report for task " + taskRunId
                    + " rejected: attempt is no longer current or not owned by this worker");
            case NOT_FOUND -> throw new NotFoundException("task " + taskRunId + " not found");
        };
    }

    private static TaskAssignment toAssignment(Claim claim) {
        return new TaskAssignment(claim.taskRunId(), claim.runId(), claim.taskKey(), claim.taskType(), claim.fencingToken(),
                claim.attempt(), claim.context().runInput(), claim.context().parentOutputs(),
                claim.leaseDurationMs(), claim.timeoutMs());
    }
}
