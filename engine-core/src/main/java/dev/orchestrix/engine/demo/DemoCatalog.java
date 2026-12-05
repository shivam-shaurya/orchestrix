package dev.orchestrix.engine.demo;

import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.HandlerRegistry;
import dev.orchestrix.engine.handler.TaskHandler;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * All predefined synthetic workflows and their simulated handlers, plus the benchmark handlers
 * ({@link BenchmarkHandlers}; benchmark workflows are registered by the benchmark harness, not here). Worker processes replace the
 * effectful types ({@code reserve_stock_demo}, {@code payment_demo}, {@code payment_slow_demo})
 * with handlers that call the effect ledger; the versions here only simulate the effect.
 */
public final class DemoCatalog {

    private DemoCatalog() {}

    public static List<WorkflowDefinition> definitions() {
        return List.of(OrderFulfillmentDemo.definition(), CiPipelineDemo.definition(), RecoveryDemo.definition());
    }

    public static HandlerRegistry simulatedHandlers() {
        List<TaskHandler> all = new ArrayList<>(OrderFulfillmentDemo.handlers().handlers());
        all.addAll(CiPipelineDemo.handlers());
        all.addAll(RecoveryDemo.handlers());
        all.addAll(BenchmarkHandlers.handlers());
        all.add(OrderFulfillmentDemo.simulated("payment_slow_demo", 100,
                ctx -> Map.of("paymentKey", ctx.idempotencyKey(), "status", "SIMULATED_OK")));
        return HandlerRegistry.of(all);
    }

    /** Synthetic run input for a predefined workflow; {@code n} distinguishes runs of one workload. */
    public static Map<String, Object> syntheticInput(String workflow, String batch, int n) {
        return switch (workflow) {
            case "ci-pipeline" -> Map.of("branch", "demo/" + batch + "-" + n, "synthetic", true);
            default -> Map.of("orderId", "ORD-" + batch + "-" + n + "-SYNTHETIC", "synthetic", true);
        };
    }
}
