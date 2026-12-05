package dev.orchestrix.engine.dag;

import dev.orchestrix.engine.dag.ValidationError.Code;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Validates a {@link WorkflowDefinition} and produces a {@link ValidatedDag}.
 *
 * <p>Checks, in order: definition metadata, task count bound, task id syntax and uniqueness, task
 * type registration, per-task timeout and retry limits, dependency references (unknown, self, duplicate) and finally acyclicity. The
 * cycle check runs only when every reference resolves, because cycles in an ill-formed graph are
 * not meaningful. All errors found up to that point are reported together.
 *
 * <p>Cycle detection and ordering use Kahn's algorithm in O(V + E): repeatedly emit a task whose
 * remaining in-degree is zero. If fewer than V tasks are emitted, the rest are on or downstream of
 * a cycle; one concrete cycle is then extracted for the error message by walking unemitted parents
 * backwards until a task repeats (every unemitted task has at least one unemitted parent).
 */
public final class DagValidator {

    public static final int DEFAULT_MAX_TASKS = 200;

    private static final Pattern TASK_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]{0,63}");

    private final Set<String> knownTaskTypes;
    private final int maxTasks;

    public DagValidator(Set<String> knownTaskTypes) {
        this(knownTaskTypes, DEFAULT_MAX_TASKS);
    }

    public DagValidator(Set<String> knownTaskTypes, int maxTasks) {
        if (maxTasks < 1) {
            throw new IllegalArgumentException("maxTasks must be positive");
        }
        this.knownTaskTypes = Set.copyOf(Objects.requireNonNull(knownTaskTypes, "knownTaskTypes"));
        this.maxTasks = maxTasks;
    }

    /** Returns the validated DAG or throws {@link InvalidWorkflowException} listing all errors. */
    public ValidatedDag validate(WorkflowDefinition definition) {
        List<ValidationError> errors = new ArrayList<>();
        ValidatedDag dag = check(definition, errors);
        if (!errors.isEmpty()) {
            throw new InvalidWorkflowException(errors);
        }
        return dag;
    }

    /** Returns every validation error; empty means the definition is valid. */
    public List<ValidationError> errors(WorkflowDefinition definition) {
        List<ValidationError> errors = new ArrayList<>();
        check(definition, errors);
        return List.copyOf(errors);
    }

    private ValidatedDag check(WorkflowDefinition definition, List<ValidationError> errors) {
        Objects.requireNonNull(definition, "definition");
        if (definition.name().isBlank()) {
            errors.add(new ValidationError(Code.INVALID_NAME, null, "workflow name must not be blank"));
        }
        if (definition.version() < 1) {
            errors.add(new ValidationError(Code.INVALID_VERSION, null, "version must be >= 1"));
        }
        List<TaskDefinition> tasks = definition.tasks();
        if (tasks.isEmpty()) {
            errors.add(new ValidationError(Code.EMPTY_WORKFLOW, null, "workflow must declare at least one task"));
            return null;
        }
        if (tasks.size() > maxTasks) {
            errors.add(new ValidationError(Code.TOO_MANY_TASKS, null,
                    "workflow declares " + tasks.size() + " tasks; limit is " + maxTasks));
            return null;
        }

        Map<String, TaskDefinition> byId = new LinkedHashMap<>();
        for (TaskDefinition task : tasks) {
            if (!TASK_ID.matcher(task.id()).matches()) {
                errors.add(new ValidationError(Code.INVALID_TASK_ID, task.id(),
                        "task id must match " + TASK_ID.pattern()));
            }
            if (byId.putIfAbsent(task.id(), task) != null) {
                errors.add(new ValidationError(Code.DUPLICATE_TASK_ID, task.id(), "task id declared more than once"));
            }
            if (!knownTaskTypes.contains(task.type())) {
                errors.add(new ValidationError(Code.UNKNOWN_TASK_TYPE, task.id(),
                        "no handler registered for type '" + task.type() + "'"));
            }
            Long timeout = task.timeoutMs();
            if (timeout != null && (timeout < TaskDefinition.MIN_TIMEOUT_MS || timeout > TaskDefinition.MAX_TIMEOUT_MS)) {
                errors.add(new ValidationError(Code.INVALID_TIMEOUT, task.id(), "timeoutMs must be between "
                        + TaskDefinition.MIN_TIMEOUT_MS + " and " + TaskDefinition.MAX_TIMEOUT_MS));
            }
            if (task.retry() != null && task.retry().problem() != null) {
                errors.add(new ValidationError(Code.INVALID_RETRY_POLICY, task.id(), task.retry().problem()));
            }
        }

        boolean referencesValid = true;
        for (TaskDefinition task : tasks) {
            Set<String> seen = new HashSet<>();
            for (String parent : task.dependsOn()) {
                if (parent.equals(task.id())) {
                    errors.add(new ValidationError(Code.SELF_DEPENDENCY, task.id(), "task depends on itself"));
                    referencesValid = false;
                } else if (!byId.containsKey(parent)) {
                    errors.add(new ValidationError(Code.UNKNOWN_DEPENDENCY, task.id(),
                            "depends on undeclared task '" + parent + "'"));
                    referencesValid = false;
                }
                if (!seen.add(parent)) {
                    errors.add(new ValidationError(Code.DUPLICATE_DEPENDENCY, task.id(),
                            "dependency '" + parent + "' listed more than once"));
                }
            }
        }
        if (!referencesValid || byId.size() != tasks.size()) {
            return null;
        }

        Map<String, List<String>> parents = new LinkedHashMap<>();
        Map<String, List<String>> children = new LinkedHashMap<>();
        for (String id : byId.keySet()) {
            children.put(id, new ArrayList<>());
        }
        for (TaskDefinition task : tasks) {
            List<String> distinctParents = List.copyOf(new LinkedHashSet<>(task.dependsOn()));
            parents.put(task.id(), distinctParents);
            for (String parent : distinctParents) {
                children.get(parent).add(task.id());
            }
        }

        List<String> order = kahn(byId.keySet(), parents, children);
        if (order.size() != byId.size()) {
            Set<String> emitted = new HashSet<>(order);
            List<String> cycle = findCycle(byId.keySet(), emitted, parents);
            errors.add(new ValidationError(Code.CYCLE, cycle.get(0),
                    "dependency cycle (each task depends on the next): " + String.join(" -> ", cycle)));
            return null;
        }
        if (!errors.isEmpty()) {
            return null;
        }

        Map<String, List<String>> frozenChildren = new LinkedHashMap<>();
        children.forEach((id, list) -> frozenChildren.put(id, List.copyOf(list)));
        return new ValidatedDag(
                definition,
                Collections.unmodifiableMap(byId),
                Collections.unmodifiableMap(parents),
                Collections.unmodifiableMap(frozenChildren),
                List.copyOf(order));
    }

    private static List<String> kahn(
            Set<String> ids, Map<String, List<String>> parents, Map<String, List<String>> children) {
        Map<String, Integer> inDegree = new HashMap<>();
        Deque<String> ready = new ArrayDeque<>();
        for (String id : ids) {
            int degree = parents.get(id).size();
            inDegree.put(id, degree);
            if (degree == 0) {
                ready.add(id);
            }
        }
        List<String> order = new ArrayList<>(ids.size());
        while (!ready.isEmpty()) {
            String id = ready.poll();
            order.add(id);
            for (String child : children.get(id)) {
                if (inDegree.merge(child, -1, Integer::sum) == 0) {
                    ready.add(child);
                }
            }
        }
        return order;
    }

    /** Returns a closed path such as [a, b, c, a] meaning a depends on b depends on c depends on a. */
    private static List<String> findCycle(Set<String> ids, Set<String> emitted, Map<String, List<String>> parents) {
        String start = ids.stream().filter(id -> !emitted.contains(id)).findFirst().orElseThrow();
        Map<String, Integer> positionInPath = new HashMap<>();
        List<String> path = new ArrayList<>();
        String current = start;
        while (!positionInPath.containsKey(current)) {
            positionInPath.put(current, path.size());
            path.add(current);
            current = parents.get(current).stream()
                    .filter(parent -> !emitted.contains(parent))
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("unemitted task without unemitted parent"));
        }
        List<String> cycle = new ArrayList<>(path.subList(positionInPath.get(current), path.size()));
        cycle.add(current);
        return cycle;
    }
}
