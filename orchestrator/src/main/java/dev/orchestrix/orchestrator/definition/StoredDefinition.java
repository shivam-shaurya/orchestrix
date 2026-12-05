package dev.orchestrix.orchestrator.definition;

import dev.orchestrix.engine.dag.WorkflowDefinition;
import java.time.Instant;

public record StoredDefinition(long id, WorkflowDefinition definition, Instant createdAt) {

    public String name() {
        return definition.name();
    }

    public int version() {
        return definition.version();
    }
}
