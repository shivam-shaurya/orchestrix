package dev.orchestrix.engine.local;

import dev.orchestrix.engine.dag.ValidatedDag;
import dev.orchestrix.engine.handler.HandlerRegistry;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.handler.TaskHandler;
import dev.orchestrix.engine.handler.TaskResult;
import dev.orchestrix.engine.run.RunSnapshot;
import dev.orchestrix.engine.run.WorkflowRun;
import dev.orchestrix.engine.state.RunState;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Executes a validated DAG in-process using a fixed pool of handler threads (M1). This is a
 * non-durable reference executor: it proves the scheduling semantics before persistence, workers
 * and leases are introduced, and it loses all progress if the JVM stops.
 *
 * <p><b>Threading model.</b> The thread calling {@link #execute} is the run's single coordinator:
 * it alone mutates the {@link WorkflowRun}, so the run needs no locks. Handlers execute on pool
 * threads and communicate only by putting a completion on a {@link BlockingQueue}, which provides
 * the happens-before edge from handler output to coordinator. The coordinator dispatches at most
 * {@code maxConcurrency} tasks of a run at once; the pool has exactly that many threads, so across
 * concurrent {@code execute} calls on one executor no more than {@code maxConcurrency} handlers run
 * at a time (extra submissions wait in the pool queue).
 *
 * <p><b>Failure semantics.</b> A handler that returns {@link TaskResult.Failure}, returns null or
 * throws fails its task, which triggers fail-fast. There are no retries or timeouts in M1; a handler
 * that never returns blocks its run. Errors such as {@link OutOfMemoryError} are recorded as task
 * failures and then rethrown on the pool thread.
 */
public final class LocalExecutor implements AutoCloseable {

    private final HandlerRegistry registry;
    private final int maxConcurrency;
    private final Clock clock;
    private final ExecutorService pool;

    public LocalExecutor(HandlerRegistry registry, int maxConcurrency) {
        this(registry, maxConcurrency, Clock.systemUTC());
    }

    public LocalExecutor(HandlerRegistry registry, int maxConcurrency, Clock clock) {
        if (maxConcurrency < 1) {
            throw new IllegalArgumentException("maxConcurrency must be positive");
        }
        this.registry = Objects.requireNonNull(registry, "registry");
        this.maxConcurrency = maxConcurrency;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.pool = Executors.newFixedThreadPool(maxConcurrency, namedThreads());
    }

    public int maxConcurrency() {
        return maxConcurrency;
    }

    /** Runs the DAG to a terminal state and returns the final snapshot. Blocks the calling thread. */
    public RunSnapshot execute(String runId, ValidatedDag dag, Map<String, Object> input) throws InterruptedException {
        for (String taskId : dag.taskIds()) {
            registry.handlerFor(dag.task(taskId).type()); // fail before starting if a type is unregistered
        }
        WorkflowRun run = WorkflowRun.start(runId, dag, input, clock);
        Deque<String> ready = new ArrayDeque<>(run.readyTasks());
        BlockingQueue<Completion> completions = new LinkedBlockingQueue<>();
        int inFlight = 0;

        while (!run.state().isTerminal()) {
            while (run.state() == RunState.RUNNING && inFlight < maxConcurrency && !ready.isEmpty()) {
                TaskContext context = run.markRunning(ready.poll());
                TaskHandler handler = registry.handlerFor(context.taskType());
                pool.execute(() -> invoke(handler, context, completions));
                inFlight++;
            }
            if (inFlight == 0) {
                // Unreachable for a validated DAG: a non-terminal run always has ready or running work.
                throw new IllegalStateException("run " + runId + " stalled in state " + run.state());
            }
            Completion completion = completions.take();
            inFlight--;
            switch (completion.result()) {
                case TaskResult.Success success -> ready.addAll(run.markSucceeded(completion.taskId(), success.output()));
                case TaskResult.Failure failure -> run.markFailed(completion.taskId(), failure.message());
            }
        }
        return run.snapshot();
    }

    private static void invoke(TaskHandler handler, TaskContext context, BlockingQueue<Completion> completions) {
        TaskResult result;
        Error fatal = null;
        try {
            result = handler.execute(context);
            if (result == null) {
                result = TaskResult.failure("handler returned null");
            }
        } catch (Error e) {
            fatal = e;
            result = TaskResult.failure(describe(e));
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            result = TaskResult.failure(describe(e));
        }
        completions.add(new Completion(context.taskId(), result));
        if (fatal != null) {
            throw fatal;
        }
    }

    private static String describe(Throwable t) {
        return t.getClass().getSimpleName() + (t.getMessage() == null ? "" : ": " + t.getMessage());
    }

    /**
     * Stops accepting work, waits up to five seconds for running handlers, then interrupts them.
     * Interruption is cooperative: a handler may ignore it.
     */
    @Override
    public void close() {
        pool.shutdown();
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                pool.shutdownNow();
            }
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static ThreadFactory namedThreads() {
        AtomicInteger counter = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, "orchestrix-local-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    private record Completion(String taskId, TaskResult result) {}
}
