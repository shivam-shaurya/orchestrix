package dev.orchestrix.orchestrator.worker;

import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Public, read-only view of worker health (advisory). */
@RestController
public class WorkerQueryController {

    private final WorkerStore workers;
    private final OrchestrixProperties properties;

    public WorkerQueryController(WorkerStore workers, OrchestrixProperties properties) {
        this.workers = workers;
        this.properties = properties;
    }

    @GetMapping("/api/v1/workers")
    public List<WorkerStore.WorkerView> list() {
        return workers.list(properties.worker().staleAfter());
    }
}
