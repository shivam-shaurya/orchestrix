package dev.orchestrix.orchestrator.api;

import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import dev.orchestrix.orchestrator.error.BadRequestException;
import dev.orchestrix.orchestrator.run.RunQueries;
import dev.orchestrix.orchestrator.run.RunViews.FailedTaskView;
import dev.orchestrix.orchestrator.run.RunViews.Stats;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Operator views: the failed-task list (dead-letter equivalent) and live aggregates. */
@RestController
@RequestMapping("/api/v1")
public class OperationsController {

    private final RunQueries queries;
    private final OrchestrixProperties properties;

    public OperationsController(RunQueries queries, OrchestrixProperties properties) {
        this.queries = queries;
        this.properties = properties;
    }

    @GetMapping("/failed-tasks")
    public List<FailedTaskView> failedTasks(@RequestParam(defaultValue = "50") int limit) {
        if (limit < 1 || limit > 500) {
            throw new BadRequestException("limit must be between 1 and 500");
        }
        return queries.failedTasks(limit);
    }

    @GetMapping("/stats")
    public Stats stats() {
        return queries.stats(properties.worker().staleAfter());
    }
}
