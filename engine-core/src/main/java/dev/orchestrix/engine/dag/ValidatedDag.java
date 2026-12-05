package dev.orchestrix.engine.dag;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A workflow definition that has passed {@link DagValidator}: ids are unique, references resolve,
 * every task type is registered and the graph is acyclic. Only the validator can construct one, so
 * holding a {@code ValidatedDag} is proof that those checks ran.
 *
 * <p>All collections are immutable. {@code parents} and {@code children} list neighbours in task
 * declaration order; {@code topologicalOrder} is deterministic for a given definition.
 */
public final class ValidatedDag {

    private final WorkflowDefinition definition;
    private final Map<String, TaskDefinition> tasksById;
    private final Map<String, List<String>> parents;
    private final Map<String, List<String>> children;
    private final List<String> topologicalOrder;

    ValidatedDag(
            WorkflowDefinition definition,
            Map<String, TaskDefinition> tasksById,
            Map<String, List<String>> parents,
            Map<String, List<String>> children,
            List<String> topologicalOrder) {
        this.definition = definition;
        this.tasksById = tasksById;
        this.parents = parents;
        this.children = children;
        this.topologicalOrder = topologicalOrder;
    }

    public WorkflowDefinition definition() {
        return definition;
    }

    /** Task ids in declaration order. */
    public Set<String> taskIds() {
        return tasksById.keySet();
    }

    public TaskDefinition task(String taskId) {
        TaskDefinition task = tasksById.get(taskId);
        if (task == null) {
            throw new IllegalArgumentException("Unknown task: " + taskId);
        }
        return task;
    }

    public List<String> parentsOf(String taskId) {
        task(taskId);
        return parents.get(taskId);
    }

    public List<String> childrenOf(String taskId) {
        task(taskId);
        return children.get(taskId);
    }

    /** Tasks with no dependencies, in declaration order. */
    public List<String> roots() {
        return topologicalOrder.stream().filter(id -> parents.get(id).isEmpty()).toList();
    }

    /**
     * A topological order produced by Kahn's algorithm with a FIFO queue seeded in declaration
     * order: every task appears after all of its parents.
     */
    public List<String> topologicalOrder() {
        return topologicalOrder;
    }

    public int size() {
        return tasksById.size();
    }
}
