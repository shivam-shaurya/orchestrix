package dev.orchestrix.worker;

import dev.orchestrix.contracts.WorkerProtocol.CompleteTaskRequest;
import dev.orchestrix.contracts.WorkerProtocol.FailTaskRequest;
import dev.orchestrix.contracts.WorkerProtocol.RegisterWorkerRequest;
import dev.orchestrix.contracts.WorkerProtocol.RegisterWorkerResponse;
import dev.orchestrix.contracts.WorkerProtocol.TaskAssignment;
import dev.orchestrix.contracts.WorkerProtocol.TaskHeartbeatRequest;
import dev.orchestrix.engine.handler.HandlerRegistry;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.handler.TaskHandler;
import dev.orchestrix.engine.handler.TaskResult;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * A worker process's execution loop: register, heartbeat, claim when there is capacity, run the
 * registered handler outside any lock, and report the result with the attempt's fencing token.
 *
 * <p><b>Capacity and backpressure:</b> a semaphore with {@code concurrency} permits is taken before
 * each claim, so the worker never holds more attempts than it has handler threads. When nothing is
 * claimable, polling backs off exponentially from {@code pollMin} to {@code pollMax}. A finishing
 * handler wakes the loop at once.
 *
 * <p><b>Orchestrator outages:</b> a claim that fails with a network error or 5xx is retried with the
 * <em>same claim request id</em> until it gets an answer, so a claim committed before its response was
 * lost is delivered rather than stranded. Reports are retried for {@code reportRetryBudget}; they are
 * idempotent (a repeat is acknowledged as DUPLICATE).
 *
 * <p><b>Leases (M4):</b> while a handler runs, the worker renews the attempt's lease every third of
 * the lease duration. If the orchestrator refuses a renewal (409: the attempt was reaped or
 * superseded), or the attempt reaches its timeout, the handler is interrupted and its result is
 * discarded, never reported. Renewal failures caused by an unreachable orchestrator are tolerated:
 * the attempt continues and its report decides.
 *
 * <p><b>Failure classification:</b> an exception thrown by a handler is a transient (retryable)
 * failure; a {@link TaskResult.Failure} returned by a handler keeps its own {@code retryable} flag;
 * a handler returning null is a permanent failure (a bug that retrying will not fix).
 *
 * <p><b>Demo commands (M5):</b> a worker started with {@code ORCHESTRIX_WORKER_ACCEPT_DEMO_FAULTS}
 * obeys commands on heartbeat responses: {@code CRASH} halts the JVM (exit 137);
 * {@code PARTITION:<ms>} makes the worker behave as if cut off for that long: no heartbeats,
 * renewals, claims or reports. Handlers keep running; finished results wait and are reported when
 * the partition ends, typically to be rejected because the attempt was reaped meanwhile.
 *
 * <p><b>Shutdown:</b> stop claiming, let running handlers finish for {@code shutdownGrace} (their
 * results are still reported), then interrupt the rest. An interrupted attempt is not reported; its
 * lease lapses and the orchestrator's reaper hands the task to another worker.
 */
public final class WorkerRuntime implements AutoCloseable {

    private static final System.Logger log = System.getLogger(WorkerRuntime.class.getName());

    private final WorkerConfig config;
    private final HandlerRegistry handlers;
    private final OrchestratorClient client;
    private final List<String> capabilities;

    private final Semaphore slots;
    private final ExecutorService pool;
    private final ScheduledExecutorService heartbeats;
    private final ScheduledExecutorService leaseTimer;
    private final WorkerFaults faults;
    private final ConcurrentMap<Long, Attempt> inFlight = new ConcurrentHashMap<>();
    private final AtomicLong executed = new AtomicLong();
    private final AtomicLong reportsApplied = new AtomicLong();
    private final AtomicLong reportsRejected = new AtomicLong();
    private final AtomicLong attemptsRevoked = new AtomicLong();

    private volatile UUID workerId;
    private volatile long partitionedUntilNanos = System.nanoTime();
    private volatile boolean stopping;
    private volatile boolean reRegister;
    private Thread loopThread;

    public WorkerRuntime(WorkerConfig config, HandlerRegistry handlers, OrchestratorClient client) {
        this(config, handlers, client, WorkerFaults.NONE);
    }

    public WorkerRuntime(WorkerConfig config, HandlerRegistry handlers, OrchestratorClient client, WorkerFaults faults) {
        this.config = config;
        this.faults = faults;
        this.handlers = handlers;
        this.client = client;
        List<String> caps = new ArrayList<>(config.capabilities().isEmpty() ? handlers.types() : config.capabilities());
        for (String cap : caps) {
            handlers.handlerFor(cap); // fail fast if advertising a type with no handler
        }
        caps.sort(null);
        this.capabilities = List.copyOf(caps);
        this.slots = new Semaphore(config.concurrency());
        AtomicInteger counter = new AtomicInteger();
        this.pool = Executors.newFixedThreadPool(config.concurrency(),
                r -> new Thread(r, config.name() + "-handler-" + counter.incrementAndGet()));
        this.heartbeats = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, config.name() + "-heartbeat");
            t.setDaemon(true);
            return t;
        });
        AtomicInteger timerCounter = new AtomicInteger();
        this.leaseTimer = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, config.name() + "-lease-" + timerCounter.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
    }

    /** Registers (retrying until the orchestrator answers) and starts the claim loop and heartbeats. */
    public synchronized void start() throws InterruptedException {
        RegisterWorkerResponse registration = registerWithRetry();
        if (registration == null) {
            return; // stopped while waiting for the orchestrator
        }
        long interval = Math.max(500, registration.heartbeatIntervalMs());
        heartbeats.scheduleWithFixedDelay(this::heartbeat, interval, interval, TimeUnit.MILLISECONDS);
        loopThread = new Thread(this::loop, config.name() + "-claim-loop");
        loopThread.start();
    }

    public UUID workerId() {
        return workerId;
    }

    public List<String> capabilities() {
        return capabilities;
    }

    public long executedCount() {
        return executed.get();
    }

    public long reportsApplied() {
        return reportsApplied.get();
    }

    public long reportsRejected() {
        return reportsRejected.get();
    }

    /** Attempts abandoned because their lease was refused or their timeout elapsed. */
    public long attemptsRevoked() {
        return attemptsRevoked.get();
    }

    private RegisterWorkerResponse registerWithRetry() throws InterruptedException {
        long backoff = 200;
        while (!stopping) {
            try {
                RegisterWorkerResponse response = client.register(new RegisterWorkerRequest(
                        config.name(), capabilities, config.concurrency(), faults.acceptsRemoteCommands() ? Boolean.TRUE : null));
                workerId = response.workerId();
                log.log(Level.INFO, "Registered worker {0} as {1} with capabilities {2}", config.name(), workerId, capabilities);
                return response;
            } catch (OrchestratorClient.Unavailable e) {
                log.log(Level.WARNING, "Orchestrator unavailable for registration ({0}); retrying in {1} ms", e.getMessage(), backoff);
                Thread.sleep(backoff);
                backoff = Math.min(backoff * 2, 5_000);
            }
        }
        return null;
    }

    /** True while a simulated partition is in effect. */
    public boolean partitioned() {
        return System.nanoTime() - partitionedUntilNanos < 0;
    }

    private void heartbeat() {
        if (partitioned()) {
            return;
        }
        try {
            client.heartbeat(workerId).ifPresent(this::obey);
        } catch (OrchestratorClient.UnknownWorker e) {
            reRegister = true;
        } catch (OrchestratorClient.Unavailable e) {
            log.log(Level.DEBUG, "Heartbeat failed: {0}", e.getMessage());
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "Heartbeat error", e);
        }
    }

    private void obey(String command) {
        if (!faults.acceptsRemoteCommands()) {
            log.log(Level.WARNING, "Ignoring demo command {0}: this worker does not accept demo faults", command);
            return;
        }
        if (command.equals("CRASH")) {
            faults.remoteCrash();
        } else if (command.startsWith("PARTITION:")) {
            long ms = Long.parseLong(command.substring("PARTITION:".length()));
            log.log(Level.WARNING, "DEMO FAULT: simulating a network partition for {0} ms (no heartbeats, renewals,"
                    + " claims or reports)", ms);
            partitionedUntilNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ms);
        } else {
            log.log(Level.WARNING, "Unknown demo command {0}", command);
        }
    }

    private void awaitPartitionEnd() {
        while (partitioned()) {
            LockSupport.parkNanos(Math.max(1, partitionedUntilNanos - System.nanoTime()));
        }
    }

    private void loop() {
        long idleNanos = config.pollMin().toNanos();
        while (!stopping) {
            try {
                if (reRegister) {
                    reRegister = false;
                    if (registerWithRetry() == null) {
                        break;
                    }
                }
                if (partitioned()) {
                    LockSupport.parkNanos(config.pollMax().toNanos());
                    continue;
                }
                if (!slots.tryAcquire(config.pollMax().toMillis(), TimeUnit.MILLISECONDS)) {
                    continue; // all slots busy
                }
                Optional<TaskAssignment> assignment;
                UUID claimedAs = workerId;
                try {
                    assignment = claimWithRetry(claimedAs);
                } catch (OrchestratorClient.UnknownWorker e) {
                    slots.release();
                    reRegister = true;
                    continue;
                } catch (RuntimeException e) {
                    slots.release();
                    log.log(Level.ERROR, "Claim failed", e);
                    LockSupport.parkNanos(config.pollMax().toNanos());
                    continue;
                }
                if (assignment.isEmpty()) {
                    slots.release();
                    LockSupport.parkNanos(idleNanos);
                    idleNanos = Math.min(idleNanos * 2, config.pollMax().toNanos());
                    continue;
                }
                idleNanos = config.pollMin().toNanos();
                TaskAssignment task = assignment.get();
                try {
                    pool.execute(() -> execute(claimedAs, task));
                } catch (RejectedExecutionException e) {
                    slots.release();
                    log.log(Level.WARNING, "Shutting down; claimed task {0} not executed", task.taskKey());
                }
            } catch (InterruptedException e) {
                break;
            }
        }
    }

    /** Retries a claim with the same request id while the orchestrator is unreachable. */
    private Optional<TaskAssignment> claimWithRetry(UUID claimedAs) throws InterruptedException, OrchestratorClient.UnknownWorker {
        UUID claimRequestId = UUID.randomUUID();
        long backoff = 100;
        while (true) {
            try {
                return client.claim(claimedAs, claimRequestId);
            } catch (OrchestratorClient.Unavailable e) {
                if (stopping) {
                    return Optional.empty();
                }
                log.log(Level.WARNING, "Claim {0} failed ({1}); retrying with same id in {2} ms",
                        claimRequestId, e.getMessage(), backoff);
                Thread.sleep(backoff);
                backoff = Math.min(backoff * 2, 5_000);
            }
        }
    }

    /** One attempt this worker is executing. Guarded by its own monitor for interrupt hand-off. */
    private static final class Attempt {
        final UUID claimedAs;
        final TaskAssignment task;
        final Thread thread = Thread.currentThread();
        volatile boolean revoked;
        volatile boolean renewalSuspended;
        boolean inHandler = true; // guarded by this
        ScheduledFuture<?> renewal;
        ScheduledFuture<?> timeout;

        Attempt(UUID claimedAs, TaskAssignment task) {
            this.claimedAs = claimedAs;
            this.task = task;
        }

        String describe() {
            return "task " + task.taskKey() + " (run " + task.runId() + ", attempt " + task.attempt() + ")";
        }

        /** Marks the attempt revoked and interrupts the handler if it is still running. */
        synchronized void revoke() {
            revoked = true;
            if (inHandler) {
                thread.interrupt();
            }
        }

        /** Handler finished: later revocations must not interrupt the report. */
        synchronized void leaveHandler() {
            inHandler = false;
        }

        void cancelTimers() {
            if (renewal != null) {
                renewal.cancel(false);
            }
            if (timeout != null) {
                timeout.cancel(false);
            }
        }
    }

    private void execute(UUID claimedAs, TaskAssignment task) {
        Attempt attempt = new Attempt(claimedAs, task);
        inFlight.put(task.taskRunId(), attempt);
        try {
            scheduleLeaseTimers(attempt);
            TaskResult result = runHandler(task);
            attempt.leaveHandler();
            boolean interrupted = Thread.interrupted(); // clear a revocation interrupt that raced the handler's end
            executed.incrementAndGet();
            if (attempt.revoked) {
                attemptsRevoked.incrementAndGet();
                log.log(Level.WARNING, "Discarding result of {0}: attempt was revoked", attempt.describe());
                return;
            }
            if (stopping && interrupted) {
                log.log(Level.WARNING, "Abandoned {0} during shutdown", attempt.describe());
                return;
            }
            if (result instanceof TaskResult.Success) {
                faults.afterSuccess(task.taskType(), attempt.describe());
                long stall = faults.stallBeforeReportMs(task.taskType());
                if (stall > 0) {
                    attempt.renewalSuspended = true;
                    attempt.cancelTimers();
                    log.log(Level.WARNING, "FAULT: stalling {0} ms before reporting {1}, lease renewals suspended",
                            stall, attempt.describe());
                    try {
                        Thread.sleep(stall);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
            report(claimedAs, task, result);
        } finally {
            attempt.cancelTimers();
            inFlight.remove(task.taskRunId(), attempt);
            slots.release();
            Thread loop = loopThread;
            if (loop != null) {
                LockSupport.unpark(loop);
            }
        }
    }

    private TaskResult runHandler(TaskAssignment task) {
        try {
            TaskHandler handler = handlers.handlerFor(task.taskType());
            TaskContext context = new TaskContext(task.runId().toString(), task.taskKey(), task.taskType(),
                    task.input() == null ? Map.of() : task.input(),
                    task.parentOutputs() == null ? Map.of() : task.parentOutputs());
            TaskResult returned = handler.execute(context);
            return returned == null ? TaskResult.failure("handler returned null") : returned;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return TaskResult.retryableFailure("InterruptedException");
        } catch (Exception e) {
            return TaskResult.retryableFailure(e.getClass().getSimpleName() + (e.getMessage() == null ? "" : ": " + e.getMessage()));
        }
    }

    private void scheduleLeaseTimers(Attempt attempt) {
        TaskAssignment task = attempt.task;
        try {
            if (task.leaseDurationMs() > 0) {
                long every = Math.max(50, task.leaseDurationMs() / 3);
                attempt.renewal = leaseTimer.scheduleWithFixedDelay(() -> renewLease(attempt), every, every, TimeUnit.MILLISECONDS);
            }
            if (task.timeoutMs() > 0) {
                attempt.timeout = leaseTimer.schedule(() -> {
                    log.log(Level.WARNING, "{0} reached its {1} ms timeout; interrupting handler", attempt.describe(), task.timeoutMs());
                    attempt.revoke();
                }, task.timeoutMs(), TimeUnit.MILLISECONDS);
            }
        } catch (RejectedExecutionException e) {
            // shutting down: the attempt runs without renewal and is reaped if it outlives its lease
        }
    }

    private void renewLease(Attempt attempt) {
        if (attempt.renewalSuspended || attempt.revoked || partitioned()) {
            return;
        }
        try {
            client.renewLease(attempt.task.taskRunId(),
                    new TaskHeartbeatRequest(attempt.claimedAs, attempt.task.fencingToken()));
        } catch (OrchestratorClient.ReportRejected e) {
            if (!attempt.renewalSuspended) {
                log.log(Level.WARNING, "Lease for {0} refused ({1}); abandoning the attempt", attempt.describe(), e.getMessage());
                attempt.revoke();
            }
        } catch (OrchestratorClient.Unavailable e) {
            log.log(Level.WARNING, "Lease renewal for {0} failed ({1}); will retry", attempt.describe(), e.getMessage());
        } catch (RuntimeException e) {
            log.log(Level.WARNING, "Lease renewal error for " + attempt.describe(), e);
        }
    }

    private void report(UUID claimedAs, TaskAssignment task, TaskResult result) {
        if (partitioned()) {
            log.log(Level.WARNING, "Holding report for task {0} (run {1}, attempt {2}) until the simulated partition ends",
                    task.taskKey(), task.runId(), task.attempt());
            awaitPartitionEnd();
        }
        long deadline = System.nanoTime() + config.reportRetryBudget().toNanos();
        long backoff = 100;
        while (true) {
            try {
                switch (result) {
                    case TaskResult.Success s -> client.complete(task.taskRunId(),
                            new CompleteTaskRequest(claimedAs, task.fencingToken(), s.output()));
                    case TaskResult.Failure f -> client.fail(task.taskRunId(),
                            new FailTaskRequest(claimedAs, task.fencingToken(), f.message(), f.retryable()));
                }
                reportsApplied.incrementAndGet();
                return;
            } catch (OrchestratorClient.ReportRejected e) {
                reportsRejected.incrementAndGet();
                log.log(Level.WARNING, "Report for task {0} (run {1}, attempt {2}) rejected: {3}",
                        task.taskKey(), task.runId(), task.attempt(), e.getMessage());
                return;
            } catch (OrchestratorClient.Unavailable e) {
                if (System.nanoTime() > deadline || Thread.currentThread().isInterrupted()) {
                    log.log(Level.ERROR, "Giving up reporting task {0} (run {1}) after {2}: {3}",
                            task.taskKey(), task.runId(), config.reportRetryBudget(), e.getMessage());
                    return;
                }
                log.log(Level.WARNING, "Report for task {0} (run {1}) failed ({2}); retrying in {3} ms",
                        task.taskKey(), task.runId(), e.getMessage(), backoff);
                LockSupport.parkNanos(Duration.ofMillis(backoff).toNanos());
                backoff = Math.min(backoff * 2, 5_000);
            } catch (RuntimeException e) {
                log.log(Level.ERROR, "Report for task " + task.taskKey() + " failed permanently", e);
                return;
            }
        }
    }

    @Override
    public synchronized void close() {
        stopping = true;
        heartbeats.shutdownNow();
        // Lease renewals continue while handlers drain; stopped last.
        try {
            if (loopThread != null) {
                loopThread.interrupt();
                loopThread.join(5_000);
            }
            pool.shutdown();
            if (!pool.awaitTermination(config.shutdownGrace().toMillis(), TimeUnit.MILLISECONDS)) {
                log.log(Level.WARNING, "Handlers still running after {0}; interrupting", config.shutdownGrace());
                pool.shutdownNow();
                pool.awaitTermination(2, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            leaseTimer.shutdownNow();
        }
    }
}
