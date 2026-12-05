package dev.orchestrix.orchestrator.definition;

import dev.orchestrix.engine.dag.DagValidator;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import java.util.Set;
import org.springframework.stereotype.Service;

/**
 * Validates definitions against the configured catalogue of task types ({@code orchestrix.task-types})
 * before storing them. Handlers themselves live in worker processes; a type with no capable worker
 * registered simply waits in READY.
 */
@Service
public class WorkflowService {

    private final DefinitionStore store;
    private final DagValidator validator;

    public WorkflowService(DefinitionStore store, OrchestrixProperties properties) {
        this.store = store;
        this.validator = new DagValidator(Set.copyOf(properties.taskTypes()), properties.limits().maxTasksPerWorkflow());
    }

    /** @throws dev.orchestrix.engine.dag.InvalidWorkflowException listing every validation error */
    public DefinitionStore.RegisterResult register(WorkflowDefinition definition) {
        validator.validate(definition);
        return store.register(definition);
    }
}
