package dev.orchestrix.engine.run;

import dev.orchestrix.engine.state.RunState;
import dev.orchestrix.engine.state.TaskState;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Immutable copy of a run's state at one point in time. */
public record RunSnapshot(
        String runId,
        RunState state,
        Map<String, TaskState> taskStates,
        Map<String, Map<String, Object>> outputs,
        Map<String, String> errors,
        List<WorkflowEvent> events) {

    public RunSnapshot {
        // Copies preserve insertion (topological / completion) order for readable output.
        taskStates = Collections.unmodifiableMap(new LinkedHashMap<>(taskStates));
        outputs = Collections.unmodifiableMap(new LinkedHashMap<>(outputs));
        errors = Collections.unmodifiableMap(new LinkedHashMap<>(errors));
        events = List.copyOf(events);
    }

    public TaskState taskState(String taskId) {
        return taskStates.get(taskId);
    }

    public List<WorkflowEvent> eventsOfType(WorkflowEvent.Type type) {
        return events.stream().filter(e -> e.type() == type).toList();
    }
}
