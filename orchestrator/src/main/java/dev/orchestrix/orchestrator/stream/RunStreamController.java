package dev.orchestrix.orchestrator.stream;

import dev.orchestrix.orchestrator.error.BadRequestException;
import dev.orchestrix.orchestrator.error.NotFoundException;
import dev.orchestrix.orchestrator.run.RunQueries;
import jakarta.servlet.http.HttpServletResponse;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** {@code GET /api/v1/runs/{runId}/stream}: live run events (see {@link RunEventStreams}). */
@RestController
public class RunStreamController {

    private final RunEventStreams streams;
    private final RunQueries queries;

    public RunStreamController(RunEventStreams streams, RunQueries queries) {
        this.streams = streams;
        this.queries = queries;
    }

    /**
     * Streams events after {@code afterSeq}, or after {@code Last-Event-ID} when a client
     * reconnects (the larger of the two wins).
     */
    @GetMapping(path = "/api/v1/runs/{runId}/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream(
            @PathVariable UUID runId,
            @RequestParam(defaultValue = "0") long afterSeq,
            @RequestHeader(name = "Last-Event-ID", required = false) String lastEventId,
            HttpServletResponse response) {
        long cursor = afterSeq;
        if (lastEventId != null && !lastEventId.isBlank()) {
            try {
                cursor = Math.max(cursor, Long.parseLong(lastEventId.trim()));
            } catch (NumberFormatException e) {
                throw new BadRequestException("Last-Event-ID must be an event sequence number");
            }
        }
        if (cursor < 0) {
            throw new BadRequestException("afterSeq must be >= 0");
        }
        if (!queries.exists(runId)) {
            throw new NotFoundException("run " + runId + " not found");
        }
        response.setHeader("X-Accel-Buffering", "no"); // tell nginx not to buffer the stream
        response.setHeader("Cache-Control", "no-cache");
        return streams.open(runId, cursor);
    }
}
