package dev.orchestrix.engine.dag;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {

    private final RetryPolicy policy = new RetryPolicy(10, 500, 10_000);

    @Test
    void backoffDoublesUntilTheCap() {
        // jitter just below 1 gives (almost) the full base delay
        assertThat(policy.backoffMs(1, 0.999_999)).isEqualTo(499);
        assertThat(policy.backoffMs(2, 0.999_999)).isEqualTo(999);
        assertThat(policy.backoffMs(3, 0.999_999)).isEqualTo(1_999);
        assertThat(policy.backoffMs(6, 0.999_999)).isEqualTo(9_999);
        assertThat(policy.backoffMs(7, 0.999_999)).isEqualTo(9_999);
        assertThat(policy.backoffMs(60, 0.999_999)).isEqualTo(9_999); // no overflow
    }

    @Test
    void equalJitterKeepsAtLeastHalfTheBase() {
        assertThat(policy.backoffMs(1, 0.0)).isEqualTo(250);
        assertThat(policy.backoffMs(3, 0.0)).isEqualTo(1_000);
        for (double u = 0; u < 1; u += 0.01) {
            assertThat(policy.backoffMs(4, u)).isBetween(2_000L, 4_000L);
        }
    }

    @Test
    void rejectsInvalidArguments() {
        assertThatThrownBy(() -> policy.backoffMs(0, 0.5)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> policy.backoffMs(1, 1.0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void validatorReportsBadRetryAndTimeoutSettings() {
        WorkflowDefinition def = new WorkflowDefinition("w", 1, List.of(
                TaskDefinition.of("a", "t").withRetry(new RetryPolicy(0, 1, 1)),
                TaskDefinition.of("b", "t").withRetry(new RetryPolicy(3, 5_000, 1_000)),
                TaskDefinition.of("c", "t").withTimeoutMs(10L),
                TaskDefinition.of("d", "t").withTimeoutMs(5_000L).withRetry(new RetryPolicy(1, 0, 0))));
        List<ValidationError> errors = new DagValidator(Set.of("t")).errors(def);
        assertThat(errors).extracting(ValidationError::code, ValidationError::taskId).containsExactly(
                org.assertj.core.groups.Tuple.tuple(ValidationError.Code.INVALID_RETRY_POLICY, "a"),
                org.assertj.core.groups.Tuple.tuple(ValidationError.Code.INVALID_RETRY_POLICY, "b"),
                org.assertj.core.groups.Tuple.tuple(ValidationError.Code.INVALID_TIMEOUT, "c"));
    }
}
