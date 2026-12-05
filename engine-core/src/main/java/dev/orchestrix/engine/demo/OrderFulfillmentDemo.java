package dev.orchestrix.engine.demo;

import dev.orchestrix.engine.dag.DagValidator;
import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.ValidatedDag;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.HandlerRegistry;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.handler.TaskHandler;
import dev.orchestrix.engine.handler.TaskResult;
import dev.orchestrix.engine.local.LocalExecutor;
import dev.orchestrix.engine.run.RunSnapshot;
import dev.orchestrix.engine.run.WorkflowEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Synthetic, bounded demonstration of the order-fulfillment DAG on the M1 local executor.
 *
 * <p>Everything here is simulated: fictional order data, fixed short delays, no payment, email or
 * network calls. It is a reliability demonstration of dependency scheduling, not a checkout system
 * or Saga implementation.
 *
 * <p>Run with {@code ./gradlew :engine-core:runLocalDemo}.
 */
public final class OrderFulfillmentDemo {

    private OrderFulfillmentDemo() {}

    public static WorkflowDefinition definition() {
        return new WorkflowDefinition("order-fulfillment", 1, List.of(
                TaskDefinition.of("validate", "validate_order"),
                TaskDefinition.of("fraud", "fraud_check", "validate"),
                TaskDefinition.of("stock", "stock_check", "validate"),
                TaskDefinition.of("reserve", "reserve_stock_demo", "fraud", "stock"),
                TaskDefinition.of("payment", "payment_demo", "reserve"),
                TaskDefinition.of("invoice", "invoice_demo", "payment"),
                TaskDefinition.of("notify", "notification_demo", "payment")));
    }

    /** Simulated handlers with fixed delays (milliseconds). */
    public static HandlerRegistry handlers() {
        return HandlerRegistry.of(
                simulated("validate_order", 50, ctx -> Map.of("orderId", ctx.runInput().get("orderId"), "valid", true)),
                simulated("fraud_check", 150, ctx -> Map.of("riskScore", 12)),
                simulated("stock_check", 150, ctx -> Map.of("inStock", true)),
                simulated("reserve_stock_demo", 80, ctx -> Map.of("reservationKey", ctx.idempotencyKey())),
                simulated("payment_demo", 100, ctx -> Map.of("paymentKey", ctx.idempotencyKey(), "status", "SIMULATED_OK")),
                simulated("invoice_demo", 120, ctx -> Map.of("invoice", "INV-" + ctx.runInput().get("orderId"))),
                simulated("notification_demo", 120, ctx -> Map.of("notified", true)));
    }

    public static void main(String[] args) throws InterruptedException {
        ValidatedDag dag = new DagValidator(handlers().types()).validate(definition());
        System.out.println("Topological order: " + dag.topologicalOrder());

        try (LocalExecutor executor = new LocalExecutor(handlers(), 4)) {
            Instant start = Instant.now();
            RunSnapshot result = executor.execute("demo-run-1", dag, Map.of("orderId", "ORD-1001-SYNTHETIC"));
            for (WorkflowEvent event : result.events()) {
                System.out.printf("%5d ms  #%-3d %-15s %-9s %s%n",
                        Duration.between(start, event.at()).toMillis(),
                        event.sequence(),
                        event.type(),
                        event.taskId() == null ? "" : event.taskId(),
                        event.detail() == null ? "" : event.detail());
            }
            System.out.println("Final run state: " + result.state());
            System.out.println("Task states: " + result.taskStates());
        }
    }

    interface OutputFn {
        Map<String, Object> apply(TaskContext context);
    }

    static TaskHandler simulated(String type, long delayMillis, OutputFn output) {
        return new TaskHandler() {
            @Override
            public String type() {
                return type;
            }

            @Override
            public TaskResult execute(TaskContext context) throws InterruptedException {
                Thread.sleep(delayMillis);
                return TaskResult.success(output.apply(context));
            }
        };
    }
}
