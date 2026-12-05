package dev.orchestrix.orchestrator.run;

import dev.orchestrix.orchestrator.config.JsonCodec;
import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import dev.orchestrix.orchestrator.definition.DefinitionStore;
import dev.orchestrix.orchestrator.definition.StoredDefinition;
import dev.orchestrix.orchestrator.error.BadRequestException;
import dev.orchestrix.orchestrator.error.ConflictException;
import dev.orchestrix.orchestrator.error.NotFoundException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Service;

/** Run submission: resolves the definition version, enforces limits and computes the request hash. */
@Service
public class RunService {

    public record SubmitRunRequest(String workflow, Integer version, Map<String, Object> input) {}

    private final DefinitionStore definitions;
    private final RunStore store;
    private final JsonCodec json;
    private final OrchestrixProperties properties;

    public RunService(DefinitionStore definitions, RunStore store, JsonCodec json, OrchestrixProperties properties) {
        this.definitions = definitions;
        this.store = store;
        this.json = json;
        this.properties = properties;
    }

    /**
     * The request hash covers the request as sent (workflow, version or null, input), not the
     * resolved version. Replaying a key therefore returns the original run even after a newer
     * version is registered.
     */
    public RunStore.SubmitResult submit(SubmitRunRequest request, String idempotencyKey) {
        return submit(request, idempotencyKey, null);
    }

    /** As {@link #submit(SubmitRunRequest, String)}, tagging the run with a demo session. */
    public RunStore.SubmitResult submit(SubmitRunRequest request, String idempotencyKey, UUID demoSessionId) {
        if (request == null || request.workflow() == null || request.workflow().isBlank()) {
            throw new BadRequestException("'workflow' is required");
        }
        if (idempotencyKey != null && (idempotencyKey.isBlank() || idempotencyKey.length() > 200)) {
            throw new BadRequestException("Idempotency-Key must be 1-200 characters");
        }
        Map<String, Object> input = request.input() == null ? Map.of() : request.input();
        int inputBytes = json.write(input).getBytes(StandardCharsets.UTF_8).length;
        if (inputBytes > properties.limits().maxInputBytes()) {
            throw new BadRequestException("input is " + inputBytes + " bytes; limit is " + properties.limits().maxInputBytes());
        }
        StoredDefinition definition = definitions.find(request.workflow(), request.version())
                .orElseThrow(() -> new NotFoundException("workflow '" + request.workflow() + "'"
                        + (request.version() == null ? "" : " v" + request.version()) + " not found"));

        Map<String, Object> hashed = new LinkedHashMap<>();
        hashed.put("workflow", request.workflow());
        hashed.put("version", request.version());
        hashed.put("input", input);
        return store.submit(definition, input, idempotencyKey, json.sha256Canonical(hashed), demoSessionId);
    }

    /**
     * Controlled rerun: a new run of the same definition version with the same input. Only for
     * finished runs. The original run is untouched. Effects keyed by run id are keyed by the
     * new run id, so a rerun performs its simulated effects again, by design.
     */
    public RunStore.SubmitResult rerun(RunQueries queries, UUID runId, String idempotencyKey) {
        RunViews.RunDetail original = queries.detail(runId)
                .orElseThrow(() -> new NotFoundException("run " + runId + " not found"));
        String status = original.run().status();
        if (!status.equals("SUCCEEDED") && !status.equals("FAILED")) {
            throw new ConflictException("run " + runId + " is " + status + "; only finished runs can be rerun");
        }
        return submit(new SubmitRunRequest(original.run().workflow(), original.run().version(), original.input()), idempotencyKey);
    }
}
