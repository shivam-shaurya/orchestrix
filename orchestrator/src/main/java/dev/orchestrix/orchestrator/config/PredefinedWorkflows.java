package dev.orchestrix.orchestrator.config;

import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.demo.DemoCatalog;
import dev.orchestrix.orchestrator.definition.WorkflowService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/** Registers the synthetic predefined workflows ({@link DemoCatalog}) at startup (idempotent). */
@Component
public class PredefinedWorkflows implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(PredefinedWorkflows.class);

    private final WorkflowService workflows;
    private final OrchestrixProperties properties;

    public PredefinedWorkflows(WorkflowService workflows, OrchestrixProperties properties) {
        this.workflows = workflows;
        this.properties = properties;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!properties.demo().registerPredefined()) {
            return;
        }
        for (WorkflowDefinition definition : DemoCatalog.definitions()) {
            var result = workflows.register(definition);
            log.info("Predefined workflow {} v{} {}", result.definition().name(), result.definition().version(),
                    result.created() ? "registered" : "already present");
        }
    }
}
