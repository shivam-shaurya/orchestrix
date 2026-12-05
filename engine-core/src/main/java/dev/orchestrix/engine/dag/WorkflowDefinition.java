package dev.orchestrix.engine.dag;

import java.util.List;
import java.util.Objects;

/**
 * An immutable, versioned workflow definition: a named list of tasks forming (once validated) a
 * directed acyclic graph. Declaration order is significant only as the deterministic tie-breaker
 * for topological ordering.
 */
public record WorkflowDefinition(String name, int version, List<TaskDefinition> tasks) {

    public WorkflowDefinition {
        Objects.requireNonNull(name, "name");
        tasks = tasks == null ? List.of() : List.copyOf(tasks);
    }
}
