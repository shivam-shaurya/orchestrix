package dev.orchestrix.orchestrator.api;

import dev.orchestrix.orchestrator.error.BadRequestException;
import dev.orchestrix.orchestrator.error.NotFoundException;
import dev.orchestrix.orchestrator.run.RunQueries;
import dev.orchestrix.orchestrator.run.RunService;
import dev.orchestrix.orchestrator.run.RunService.SubmitRunRequest;
import dev.orchestrix.orchestrator.run.RunStore;
import dev.orchestrix.orchestrator.run.RunViews.EventView;
import dev.orchestrix.orchestrator.run.RunViews.RunDetail;
import dev.orchestrix.orchestrator.run.RunViews.RunSummary;
import dev.orchestrix.orchestrator.run.RunViews.TaskView;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/runs")
public class RunController {

    private static final int MAX_PAGE = 500;

    private final RunService service;
    private final RunQueries queries;

    public RunController(RunService service, RunQueries queries) {
        this.service = service;
        this.queries = queries;
    }

    /**
     * 201 with the new run; 200 with the original run when the same Idempotency-Key and request are
     * replayed; 409 when the key was used for a different request.
     */
    @PostMapping
    public ResponseEntity<RunSummary> submit(
            @RequestBody SubmitRunRequest request,
            @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey) {
        RunStore.SubmitResult result = service.submit(request, idempotencyKey);
        RunSummary summary = queries.detail(result.runId()).orElseThrow().run();
        return result.created()
                ? ResponseEntity.created(URI.create("/api/v1/runs/" + result.runId())).body(summary)
                : ResponseEntity.ok(summary);
    }

    @GetMapping
    public List<RunSummary> list(@RequestParam(defaultValue = "50") int limit) {
        return queries.list(page(limit));
    }

    @GetMapping("/{runId}")
    public RunDetail get(@PathVariable UUID runId) {
        return queries.detail(runId).orElseThrow(() -> new NotFoundException("run " + runId + " not found"));
    }

    /** Tasks with attempt history, current owner, lease and retry timers. */
    @GetMapping("/{runId}/tasks")
    public List<TaskView> tasks(@PathVariable UUID runId) {
        return get(runId).tasks();
    }

    /** Controlled rerun of a finished run: a new run, same definition version and input. 201, 404 or 409. */
    @PostMapping("/{runId}/rerun")
    public ResponseEntity<RunSummary> rerun(
            @PathVariable UUID runId,
            @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey) {
        RunStore.SubmitResult result = service.rerun(queries, runId, idempotencyKey);
        RunSummary summary = queries.detail(result.runId()).orElseThrow().run();
        return result.created()
                ? ResponseEntity.created(URI.create("/api/v1/runs/" + result.runId())).body(summary)
                : ResponseEntity.ok(summary);
    }

    @GetMapping("/{runId}/events")
    public List<EventView> events(
            @PathVariable UUID runId,
            @RequestParam(defaultValue = "0") long afterSeq,
            @RequestParam(defaultValue = "200") int limit) {
        if (!queries.exists(runId)) {
            throw new NotFoundException("run " + runId + " not found");
        }
        return queries.events(runId, afterSeq, page(limit));
    }

    private static int page(int limit) {
        if (limit < 1 || limit > MAX_PAGE) {
            throw new BadRequestException("limit must be between 1 and " + MAX_PAGE);
        }
        return limit;
    }
}
