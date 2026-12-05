package dev.orchestrix.engine.demo;

import static dev.orchestrix.engine.demo.OrderFulfillmentDemo.simulated;

import dev.orchestrix.engine.dag.TaskDefinition;
import dev.orchestrix.engine.dag.WorkflowDefinition;
import dev.orchestrix.engine.handler.TaskHandler;
import java.util.List;
import java.util.Map;

/**
 * Synthetic CI pipeline: checkout, two parallel module builds and a lint, two test suites that wait
 * for both builds, then package and report. Every step only sleeps for a fixed time and returns
 * fabricated, clearly labelled output: no repository is fetched and no command is executed.
 */
public final class CiPipelineDemo {

    private CiPipelineDemo() {}

    public static WorkflowDefinition definition() {
        return new WorkflowDefinition("ci-pipeline", 1, List.of(
                TaskDefinition.of("checkout", "ci_checkout"),
                TaskDefinition.of("build-api", "ci_build", "checkout"),
                TaskDefinition.of("build-worker", "ci_build", "checkout"),
                TaskDefinition.of("lint", "ci_lint", "checkout"),
                TaskDefinition.of("unit-tests", "ci_test", "build-api", "build-worker"),
                TaskDefinition.of("integration-tests", "ci_test", "build-api", "build-worker"),
                TaskDefinition.of("package", "ci_package", "unit-tests", "integration-tests", "lint"),
                TaskDefinition.of("report", "ci_report", "package")));
    }

    static List<TaskHandler> handlers() {
        return List.of(
                simulated("ci_checkout", 200, ctx -> Map.of("commit", "synthetic-" + ctx.runId().substring(0, 8), "synthetic", true)),
                simulated("ci_build", 600, ctx -> Map.of("module", ctx.taskId(), "artifact", ctx.taskId() + ".jar", "synthetic", true)),
                simulated("ci_lint", 300, ctx -> Map.of("warnings", 0, "synthetic", true)),
                simulated("ci_test", 900, ctx -> Map.of("suite", ctx.taskId(), "passed", 42, "failed", 0, "synthetic", true)),
                simulated("ci_package", 400, ctx -> Map.of("bundle", "orchestrix-demo.tar", "synthetic", true)),
                simulated("ci_report", 150, ctx -> Map.of("summary", "all synthetic checks passed", "synthetic", true)));
    }
}
