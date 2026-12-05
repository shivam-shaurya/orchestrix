package dev.orchestrix.engine.local;

import static dev.orchestrix.engine.dag.TaskDefinition.of;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.orchestrix.engine.dag.DagValidator;
import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.ValidatedDag;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.demo.OrderFulfillmentDemo;
import dev.orchestrix.engine.handler.HandlerRegistry;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.handler.TaskHandler;
import dev.orchestrix.engine.handler.TaskResult;
import dev.orchestrix.engine.run.RunSnapshot;
import dev.orchestrix.engine.run.WorkflowEvent;
import dev.orchestrix.engine.state.RunState;
import dev.orchestrix.engine.state.TaskState;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 20, unit = TimeUnit.SECONDS)
class LocalExecutorTest {

    /** Handler defined by a lambda, for compact tests. */
    private static TaskHandler handler(String type, Body body) {
        return new TaskHandler() {
            @Override
            public String type() {
                return type;
            }

            @Override
            public TaskResult execute(TaskContext context) throws Exception {
                return body.run(context);
            }
        };
    }

    private interface Body {
        TaskResult run(TaskContext context) throws Exception;
    }

    private static TaskResult ok() {
        return TaskResult.success(Map.of());
    }

    private static ValidatedDag dag(HandlerRegistry registry, TaskDefinition... tasks) {
        return new DagValidator(registry.types()).validate(new WorkflowDefinition("wf", 1, List.of(tasks)));
    }

    private static long seq(RunSnapshot result, WorkflowEvent.Type type, String taskId) {
        return result.events().stream()
                .filter(e -> e.type() == type && taskId.equals(e.taskId()))
                .findFirst()
                .orElseThrow()
                .sequence();
    }

    @Test
    void orderFulfillmentDemoRunsToSuccess() throws Exception {
        HandlerRegistry registry = OrderFulfillmentDemo.handlers();
        ValidatedDag dag = new DagValidator(registry.types()).validate(OrderFulfillmentDemo.definition());
        try (LocalExecutor executor = new LocalExecutor(registry, 4)) {
            RunSnapshot result = executor.execute("r1", dag, Map.of("orderId", "ORD-1"));

            assertThat(result.state()).isEqualTo(RunState.SUCCEEDED);
            assertThat(result.taskStates().values()).containsOnly(TaskState.SUCCEEDED);
            assertThat(result.outputs().get("payment")).containsEntry("paymentKey", "r1:payment");
            assertThat(result.outputs().get("invoice")).containsEntry("invoice", "INV-ORD-1");
        }
    }

    /**
     * Deterministic overlap proof: both branch handlers wait on a two-party barrier, which can only
     * trip if they are executing at the same time. A sequential executor would time out.
     */
    @Test
    void independentBranchesActuallyRunConcurrently() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);
        HandlerRegistry registry = HandlerRegistry.of(
                handler("noop", ctx -> ok()),
                handler("rendezvous", ctx -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return ok();
                }));
        ValidatedDag dag = dag(registry,
                of("start", "noop"),
                of("left", "rendezvous", "start"),
                of("right", "rendezvous", "start"),
                of("join", "noop", "left", "right"));

        try (LocalExecutor executor = new LocalExecutor(registry, 2)) {
            RunSnapshot result = executor.execute("r1", dag, Map.of());
            assertThat(result.state()).isEqualTo(RunState.SUCCEEDED);
        }
    }

    /** Control for the test above: with one slot the barrier cannot trip, so the test is meaningful. */
    @Test
    void singleSlotExecutorCannotOverlapBranches() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);
        HandlerRegistry registry = HandlerRegistry.of(
                handler("noop", ctx -> ok()),
                handler("rendezvous", ctx -> {
                    barrier.await(300, TimeUnit.MILLISECONDS);
                    return ok();
                }));
        ValidatedDag dag = dag(registry,
                of("start", "noop"),
                of("left", "rendezvous", "start"),
                of("right", "rendezvous", "start"));

        try (LocalExecutor executor = new LocalExecutor(registry, 1)) {
            RunSnapshot result = executor.execute("r1", dag, Map.of());
            assertThat(result.state()).isEqualTo(RunState.FAILED);
            assertThat(result.errors().get("left")).contains("TimeoutException");
        }
    }

    @Test
    void concurrencyNeverExceedsTheConfiguredBound() throws Exception {
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maxActive = new AtomicInteger();
        HandlerRegistry registry = HandlerRegistry.of(handler("work", ctx -> {
            int now = active.incrementAndGet();
            maxActive.accumulateAndGet(now, Math::max);
            Thread.sleep(50);
            active.decrementAndGet();
            return ok();
        }));
        List<TaskDefinition> tasks = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            tasks.add(of("t" + i, "work"));
        }
        ValidatedDag dag = dag(registry, tasks.toArray(TaskDefinition[]::new));

        try (LocalExecutor executor = new LocalExecutor(registry, 3)) {
            RunSnapshot result = executor.execute("r1", dag, Map.of());
            assertThat(result.state()).isEqualTo(RunState.SUCCEEDED);
            assertThat(maxActive.get()).isLessThanOrEqualTo(3);
        }
    }

    @Test
    void fanInStartsOnlyAfterAllParentsSucceededAndSeesTheirOutputs() throws Exception {
        HandlerRegistry registry = HandlerRegistry.of(
                handler("emit", ctx -> {
                    Thread.sleep(ctx.taskId().equals("slow") ? 200 : 10);
                    return TaskResult.success(Map.of("value", ctx.taskId()));
                }),
                handler("collect", ctx -> TaskResult.success(Map.of("seen", ctx.parentOutputs().keySet()))));
        ValidatedDag dag = dag(registry,
                of("fast", "emit"),
                of("slow", "emit"),
                of("join", "collect", "fast", "slow"));

        try (LocalExecutor executor = new LocalExecutor(registry, 4)) {
            RunSnapshot result = executor.execute("r1", dag, Map.of());

            assertThat(result.state()).isEqualTo(RunState.SUCCEEDED);
            long joinStarted = seq(result, WorkflowEvent.Type.TASK_STARTED, "join");
            assertThat(joinStarted).isGreaterThan(seq(result, WorkflowEvent.Type.TASK_SUCCEEDED, "fast"));
            assertThat(joinStarted).isGreaterThan(seq(result, WorkflowEvent.Type.TASK_SUCCEEDED, "slow"));
            assertThat(result.outputs().get("join")).isEqualTo(Map.of("seen", Set.of("fast", "slow")));
        }
    }

    @Test
    void handlerExceptionFailsRunFastWhileInFlightSiblingFinishes() throws Exception {
        HandlerRegistry registry = HandlerRegistry.of(
                handler("noop", ctx -> ok()),
                handler("boom", ctx -> {
                    throw new IllegalStateException("simulated fraud service error");
                }),
                handler("slow", ctx -> {
                    Thread.sleep(200);
                    return ok();
                }));
        ValidatedDag dag = dag(registry,
                of("validate", "noop"),
                of("fraud", "boom", "validate"),
                of("stock", "slow", "validate"),
                of("reserve", "noop", "fraud", "stock"),
                of("notify", "noop", "reserve"));

        try (LocalExecutor executor = new LocalExecutor(registry, 4)) {
            RunSnapshot result = executor.execute("r1", dag, Map.of());

            assertThat(result.state()).isEqualTo(RunState.FAILED);
            assertThat(result.taskState("fraud")).isEqualTo(TaskState.FAILED);
            assertThat(result.taskState("stock")).isEqualTo(TaskState.SUCCEEDED);
            assertThat(result.taskState("reserve")).isEqualTo(TaskState.SKIPPED);
            assertThat(result.taskState("notify")).isEqualTo(TaskState.SKIPPED);
            assertThat(result.errors().get("fraud")).isEqualTo("IllegalStateException: simulated fraud service error");
            assertThat(result.eventsOfType(WorkflowEvent.Type.RUN_FAILING)).hasSize(1);
            assertThat(result.eventsOfType(WorkflowEvent.Type.TASK_STARTED))
                    .extracting(WorkflowEvent::taskId)
                    .containsExactlyInAnyOrder("validate", "fraud", "stock");
        }
    }

    @Test
    void nullResultAndFailureResultAreTaskFailures() throws Exception {
        HandlerRegistry registry = HandlerRegistry.of(
                handler("nothing", ctx -> null),
                handler("declined", ctx -> TaskResult.failure("declined")));
        try (LocalExecutor executor = new LocalExecutor(registry, 2)) {
            assertThat(executor.execute("r1", dag(registry, of("a", "nothing")), Map.of()).errors())
                    .containsEntry("a", "handler returned null");
            assertThat(executor.execute("r2", dag(registry, of("a", "declined")), Map.of()).errors())
                    .containsEntry("a", "declined");
        }
    }

    @Test
    void rejectsDagContainingTypesThisExecutorCannotRun() {
        ValidatedDag dag = new DagValidator(Set.of("known", "other"))
                .validate(new WorkflowDefinition("wf", 1, List.of(of("a", "known"), of("b", "other", "a"))));
        HandlerRegistry registry = HandlerRegistry.of(handler("known", ctx -> ok()));

        try (LocalExecutor executor = new LocalExecutor(registry, 1)) {
            assertThatThrownBy(() -> executor.execute("r1", dag, Map.of()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("other");
        }
    }

    @Test
    void duplicateHandlerRegistrationIsRejected() {
        assertThatThrownBy(() -> HandlerRegistry.of(handler("x", ctx -> ok()), handler("x", ctx -> ok())))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
