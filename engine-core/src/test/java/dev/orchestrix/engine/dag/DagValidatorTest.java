package dev.orchestrix.engine.dag;

import static dev.orchestrix.engine.dag.TaskDefinition.of;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.orchestrix.engine.dag.ValidationError.Code;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

class DagValidatorTest {

    private final DagValidator validator = new DagValidator(Set.of("t"));

    private static WorkflowDefinition wf(TaskDefinition... tasks) {
        return new WorkflowDefinition("wf", 1, List.of(tasks));
    }

    private List<Code> codes(WorkflowDefinition definition) {
        return validator.errors(definition).stream().map(ValidationError::code).toList();
    }

    @Test
    void validDiamondProducesDeterministicTopologicalOrderAndAdjacency() {
        ValidatedDag dag = validator.validate(wf(
                of("a", "t"),
                of("b", "t", "a"),
                of("c", "t", "a"),
                of("d", "t", "b", "c")));

        assertThat(dag.topologicalOrder()).containsExactly("a", "b", "c", "d");
        assertThat(dag.roots()).containsExactly("a");
        assertThat(dag.childrenOf("a")).containsExactly("b", "c");
        assertThat(dag.parentsOf("d")).containsExactly("b", "c");
    }

    @Test
    void topologicalOrderIgnoresDeclarationOrderWhenDependenciesRequireIt() {
        ValidatedDag dag = validator.validate(wf(
                of("d", "t", "b", "c"),
                of("c", "t", "a"),
                of("b", "t", "a"),
                of("a", "t")));

        assertThat(dag.topologicalOrder()).containsExactly("a", "c", "b", "d");
    }

    @Test
    void rejectsSimpleCycleAndNamesIt() {
        List<ValidationError> errors = validator.errors(wf(
                of("a", "t", "c"),
                of("b", "t", "a"),
                of("c", "t", "b")));

        assertThat(errors).singleElement().satisfies(e -> {
            assertThat(e.code()).isEqualTo(Code.CYCLE);
            assertThat(e.message()).contains("a -> c -> b -> a");
        });
    }

    @Test
    void rejectsCycleThatIsDownstreamOfValidTasks() {
        assertThatThrownBy(() -> validator.validate(wf(
                        of("root", "t"),
                        of("x", "t", "root", "y"),
                        of("y", "t", "x"),
                        of("tail", "t", "y"))))
                .isInstanceOf(InvalidWorkflowException.class)
                .satisfies(e -> assertThat(((InvalidWorkflowException) e).errors())
                        .extracting(ValidationError::code)
                        .containsExactly(Code.CYCLE));
    }

    @Test
    void rejectsSelfDependency() {
        assertThat(codes(wf(of("a", "t", "a")))).containsExactly(Code.SELF_DEPENDENCY);
    }

    @Test
    void rejectsUnknownDependency() {
        assertThat(codes(wf(of("a", "t", "ghost")))).containsExactly(Code.UNKNOWN_DEPENDENCY);
    }

    @Test
    void rejectsDuplicateTaskIdAndDuplicateDependency() {
        assertThat(codes(wf(of("a", "t"), of("a", "t")))).containsExactly(Code.DUPLICATE_TASK_ID);
        assertThat(codes(wf(of("a", "t"), of("b", "t", "a", "a")))).containsExactly(Code.DUPLICATE_DEPENDENCY);
    }

    @Test
    void rejectsUnregisteredTaskType() {
        assertThat(codes(wf(of("a", "shell_exec")))).containsExactly(Code.UNKNOWN_TASK_TYPE);
    }

    @Test
    void rejectsEmptyWorkflowBadMetadataAndBadIds() {
        assertThat(codes(new WorkflowDefinition(" ", 0, List.of())))
                .containsExactly(Code.INVALID_NAME, Code.INVALID_VERSION, Code.EMPTY_WORKFLOW);
        assertThat(codes(wf(of("has space", "t")))).containsExactly(Code.INVALID_TASK_ID);
    }

    @Test
    void enforcesTaskLimit() {
        DagValidator small = new DagValidator(Set.of("t"), 2);
        assertThat(small.errors(wf(of("a", "t"), of("b", "t"), of("c", "t"))))
                .extracting(ValidationError::code)
                .containsExactly(Code.TOO_MANY_TASKS);
    }

    @Test
    void reportsMultipleIndependentErrorsTogether() {
        assertThat(codes(wf(of("a", "nope"), of("b", "t", "missing"))))
                .containsExactlyInAnyOrder(Code.UNKNOWN_TASK_TYPE, Code.UNKNOWN_DEPENDENCY);
    }

    /**
     * Randomised property check (fixed seeds, so failures reproduce): any graph whose edges only
     * point from a lower to a higher hidden rank is acyclic, so it must validate and its
     * topological order must respect every edge. Adding one edge from the highest-ranked task on a
     * path back to its start creates a cycle that must be rejected.
     */
    @Test
    void randomDagsValidateAndBackEdgesAreRejected() {
        for (long s = 1; s <= 300; s++) {
            final long seed = s;
            Random random = new Random(seed);
            int n = 2 + random.nextInt(40);
            List<String> ids = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                ids.add("n" + i);
            }
            Map<String, List<String>> deps = new HashMap<>();
            for (int i = 0; i < n; i++) {
                List<String> parents = new ArrayList<>();
                for (int j = 0; j < i; j++) {
                    if (random.nextDouble() < 0.15) {
                        parents.add(ids.get(j));
                    }
                }
                deps.put(ids.get(i), parents);
            }
            // Ensure the last task has a parent so a back edge can be added below.
            if (deps.get(ids.get(n - 1)).isEmpty()) {
                deps.get(ids.get(n - 1)).add(ids.get(0));
            }
            List<String> declaration = new ArrayList<>(ids);
            Collections.shuffle(declaration, random);

            List<TaskDefinition> tasks = declaration.stream()
                    .map(id -> new TaskDefinition(id, "t", deps.get(id)))
                    .toList();
            ValidatedDag dag = new DagValidator(Set.of("t")).validate(new WorkflowDefinition("r", 1, tasks));

            Map<String, Integer> position = new HashMap<>();
            for (int i = 0; i < dag.topologicalOrder().size(); i++) {
                position.put(dag.topologicalOrder().get(i), i);
            }
            assertThat(position).hasSize(n);
            deps.forEach((child, parents) -> parents.forEach(parent ->
                    assertThat(position.get(parent)).as("seed %d: %s before %s", seed, parent, child)
                            .isLessThan(position.get(child))));

            // Back edge: make the earliest parent of the last task depend on that last task.
            String last = ids.get(n - 1);
            String parent = deps.get(last).get(0);
            List<TaskDefinition> cyclic = tasks.stream()
                    .map(t -> {
                        if (!t.id().equals(parent)) {
                            return t;
                        }
                        List<String> withBackEdge = new ArrayList<>(t.dependsOn());
                        withBackEdge.add(last);
                        return new TaskDefinition(t.id(), t.type(), withBackEdge);
                    })
                    .toList();
            List<ValidationError> errors = new DagValidator(Set.of("t")).errors(new WorkflowDefinition("r", 1, cyclic));
            assertThat(errors).as("seed %d", seed).extracting(ValidationError::code).containsExactly(Code.CYCLE);
        }
    }
}
