package dev.orchestrix.engine.demo;

import static dev.orchestrix.engine.demo.OrderFulfillmentDemo.simulated;

import dev.orchestrix.engine.dag.RetryPolicy;
import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.TaskHandler;
import java.util.List;
import java.util.Map;

/**
 * The order-fulfillment shape slowed down for the guided failure demo: the parallel checks take a
 * few seconds (so the overlap is visible), and the payment step performs its simulated effect and
 * then holds for {@code holdMs} (run input, default 10 s, at most 20 s) before reporting. Crashing
 * its worker during the hold shows lease expiry, reassignment and the effect being replayed rather
 * than repeated.
 */
public final class RecoveryDemo {

    public static final long DEFAULT_HOLD_MS = 10_000;
    public static final long MAX_HOLD_MS = 20_000;

    private RecoveryDemo() {}

    public static WorkflowDefinition definition() {
        return new WorkflowDefinition("recovery-demo", 1, List.of(
                TaskDefinition.of("validate", "validate_order"),
                TaskDefinition.of("fraud", "slow_check_demo", "validate"),
                TaskDefinition.of("stock", "slow_check_demo", "validate"),
                TaskDefinition.of("reserve", "reserve_stock_demo", "fraud", "stock"),
                TaskDefinition.of("payment", "payment_slow_demo", "reserve")
                        .withTimeoutMs(45_000L)
                        .withRetry(new RetryPolicy(3, 1_000, 5_000)),
                TaskDefinition.of("invoice", "invoice_demo", "payment"),
                TaskDefinition.of("notify", "notification_demo", "payment")));
    }

    /** Hold time from run input {@code holdMs}, clamped to [0, MAX_HOLD_MS]. */
    public static long holdMs(Map<String, Object> runInput) {
        Object value = runInput.get("holdMs");
        long hold = value instanceof Number n ? n.longValue() : DEFAULT_HOLD_MS;
        return Math.max(0, Math.min(MAX_HOLD_MS, hold));
    }

    static List<TaskHandler> handlers() {
        return List.of(simulated("slow_check_demo", 3_000, ctx -> Map.of("check", ctx.taskId(), "passed", true)));
    }
}
