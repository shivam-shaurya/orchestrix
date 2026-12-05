package dev.orchestrix.worker;

import dev.orchestrix.contracts.WorkerProtocol.EffectRequest;
import dev.orchestrix.contracts.WorkerProtocol.EffectResponse;
import dev.orchestrix.engine.demo.DemoCatalog;
import dev.orchestrix.engine.demo.RecoveryDemo;
import dev.orchestrix.engine.handler.HandlerRegistry;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.handler.TaskHandler;
import dev.orchestrix.engine.handler.TaskResult;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The demo handler set used by worker processes: {@link DemoCatalog}'s simulated handlers, except
 * that {@code reserve_stock_demo}, {@code payment_demo} and {@code payment_slow_demo} perform their
 * (simulated) side effect through the orchestrator's effect ledger, keyed by the task's stable idempotency key
 * ({@code runId:taskId}). A retry after a crash therefore replays the first result instead of
 * charging twice. An unreachable effect service is a transient failure (the call is safe to retry).
 *
 * <p>{@code payment_slow_demo} performs the effect first and then holds for the run input's
 * {@code holdMs} (see {@link RecoveryDemo#holdMs}) before reporting: the window in which the guided
 * demo crashes its worker, so the effect has happened but has not been acknowledged.
 */
public final class DemoEffectHandlers {

    private DemoEffectHandlers() {}

    public static HandlerRegistry registry(OrchestratorClient client) {
        List<TaskHandler> handlers = new ArrayList<>();
        for (TaskHandler handler : DemoCatalog.simulatedHandlers().handlers()) {
            switch (handler.type()) {
                case "reserve_stock_demo", "payment_demo", "payment_slow_demo" -> handlers.add(effectHandler(handler.type(), client));
                default -> handlers.add(handler);
            }
        }
        return HandlerRegistry.of(handlers);
    }

    static TaskHandler effectHandler(String type, OrchestratorClient client) {
        return new TaskHandler() {
            @Override
            public String type() {
                return type;
            }

            @Override
            public TaskResult execute(TaskContext context) throws Exception {
                boolean slow = type.equals("payment_slow_demo");
                String effectType = slow ? "payment_demo" : type;
                Map<String, Object> request = new LinkedHashMap<>();
                request.put("orderId", context.runInput().get("orderId"));
                if (effectType.equals("payment_demo")) {
                    request.put("amountMinor", context.runInput().getOrDefault("amountMinor", 1999));
                    request.put("currency", "XXX"); // ISO 4217 "no currency": nothing real is charged
                }
                EffectResponse response;
                try {
                    response = client.effect(new EffectRequest(context.idempotencyKey(), effectType, request));
                } catch (OrchestratorClient.Unavailable e) {
                    return TaskResult.retryableFailure("effect service unavailable: " + e.getMessage());
                }
                if (slow) {
                    Thread.sleep(RecoveryDemo.holdMs(context.runInput())); // effect done, not yet acknowledged
                }
                Map<String, Object> output = new LinkedHashMap<>(response.result());
                output.put("replayed", response.replayed());
                output.put("effectRequestCount", response.requestCount());
                return TaskResult.success(output);
            }
        };
    }
}
