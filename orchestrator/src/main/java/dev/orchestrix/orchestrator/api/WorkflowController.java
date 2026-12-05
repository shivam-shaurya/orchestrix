package dev.orchestrix.orchestrator.api;

import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.orchestrator.definition.DefinitionStore;
import dev.orchestrix.orchestrator.definition.StoredDefinition;
import dev.orchestrix.orchestrator.definition.WorkflowService;
import dev.orchestrix.orchestrator.error.NotFoundException;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/workflows")
public class WorkflowController {

    public record WorkflowView(long id, String name, int version, List<TaskDefinition> tasks, Instant createdAt) {
        static WorkflowView of(StoredDefinition d) {
            return new WorkflowView(d.id(), d.name(), d.version(), d.definition().tasks(), d.createdAt());
        }
    }

    private final WorkflowService service;
    private final DefinitionStore store;

    public WorkflowController(WorkflowService service, DefinitionStore store) {
        this.service = service;
        this.store = store;
    }

    /** 201 when stored, 200 when an identical definition already exists, 409 when the version exists with different content. */
    @PostMapping
    public ResponseEntity<WorkflowView> register(@RequestBody WorkflowDefinition definition) {
        DefinitionStore.RegisterResult result = service.register(definition);
        WorkflowView view = WorkflowView.of(result.definition());
        return result.created()
                ? ResponseEntity.created(URI.create("/api/v1/workflows/" + view.name() + "/" + view.version())).body(view)
                : ResponseEntity.ok(view);
    }

    @GetMapping
    public List<WorkflowView> list() {
        return store.list().stream().map(WorkflowView::of).toList();
    }

    @GetMapping("/{name}/{version}")
    public WorkflowView get(@PathVariable String name, @PathVariable int version) {
        return store.find(name, version).map(WorkflowView::of)
                .orElseThrow(() -> new NotFoundException("workflow '" + name + "' v" + version + " not found"));
    }
}
