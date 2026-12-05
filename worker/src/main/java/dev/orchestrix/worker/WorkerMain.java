package dev.orchestrix.worker;

import java.net.InetAddress;
import java.util.concurrent.CountDownLatch;

/**
 * Worker process entry point. Configured entirely through environment variables (see
 * {@link WorkerConfig#fromEnvironment}; fault injection through {@code ORCHESTRIX_WORKER_FAULTS}, see
 * {@link WorkerFaults}). Runs only the registered synthetic demo handlers: it never
 * executes code, commands or URLs supplied in workflow definitions.
 */
public final class WorkerMain {

    private WorkerMain() {}

    public static void main(String[] args) throws Exception {
        System.setProperty("java.util.logging.SimpleFormatter.format", "%1$tT.%1$tL %4$-7s [%3$s] %5$s%6$s%n");
        WorkerConfig config = WorkerConfig.fromEnvironment(System.getenv(), defaultName());
        WorkerFaults faults = WorkerFaults.fromEnvironment(System.getenv());
        OrchestratorClient client = new OrchestratorClient(config);
        WorkerRuntime runtime = new WorkerRuntime(config, DemoEffectHandlers.registry(client), client, faults);

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            runtime.close();
            stopped.countDown();
        }, "worker-shutdown"));
        runtime.start();
        stopped.await();
    }

    private static String defaultName() {
        try {
            return "worker-" + InetAddress.getLocalHost().getHostName().replaceAll("[^A-Za-z0-9_.-]", "-");
        } catch (Exception e) {
            return "worker-" + ProcessHandle.current().pid();
        }
    }
}
