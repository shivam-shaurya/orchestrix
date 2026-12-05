package dev.orchestrix.engine.state;

import static dev.orchestrix.engine.state.TaskState.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class StateMachineTest {

    private static final Map<TaskState, Set<TaskState>> LEGAL_TASK = Map.of(
            PENDING, EnumSet.of(READY, SKIPPED),
            READY, EnumSet.of(RUNNING, SKIPPED),
            RUNNING, EnumSet.of(SUCCEEDED, RETRY_WAIT, FAILED),
            RETRY_WAIT, EnumSet.of(READY, SKIPPED),
            SUCCEEDED, EnumSet.noneOf(TaskState.class),
            FAILED, EnumSet.noneOf(TaskState.class),
            SKIPPED, EnumSet.noneOf(TaskState.class));

    @Test
    void taskTransitionTableIsExactlyTheDocumentedOne() {
        for (TaskState from : TaskState.values()) {
            for (TaskState to : TaskState.values()) {
                boolean legal = LEGAL_TASK.get(from).contains(to);
                assertThat(from.canTransitionTo(to)).as("%s -> %s", from, to).isEqualTo(legal);
                if (!legal) {
                    assertThatThrownBy(() -> from.transitionTo(to, "x"))
                            .isInstanceOf(IllegalTransitionException.class);
                }
            }
        }
    }

    @Test
    void terminalTaskStates() {
        assertThat(EnumSet.allOf(TaskState.class).stream().filter(TaskState::isTerminal))
                .containsExactlyInAnyOrder(SUCCEEDED, FAILED, SKIPPED);
    }

    @Test
    void runTransitions() {
        assertThat(RunState.RUNNING.canTransitionTo(RunState.SUCCEEDED)).isTrue();
        assertThat(RunState.RUNNING.canTransitionTo(RunState.FAILING)).isTrue();
        assertThat(RunState.RUNNING.canTransitionTo(RunState.FAILED)).isTrue();
        assertThat(RunState.FAILING.canTransitionTo(RunState.FAILED)).isTrue();
        assertThat(RunState.FAILING.canTransitionTo(RunState.SUCCEEDED)).isFalse();
        assertThat(RunState.FAILING.canTransitionTo(RunState.RUNNING)).isFalse();
        assertThat(RunState.SUCCEEDED.isTerminal()).isTrue();
        assertThat(RunState.FAILED.isTerminal()).isTrue();
        assertThatThrownBy(() -> RunState.SUCCEEDED.transitionTo(RunState.FAILED, "r"))
                .isInstanceOf(IllegalTransitionException.class);
    }
}
