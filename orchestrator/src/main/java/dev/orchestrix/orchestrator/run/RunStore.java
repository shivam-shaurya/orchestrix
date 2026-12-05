package dev.orchestrix.orchestrator.run;

import dev.orchestrix.engine.dag.ValidatedDag;
import dev.orchestrix.engine.handler.TaskContext;
import dev.orchestrix.engine.handler.TaskResult;
import dev.orchestrix.engine.run.RunSnapshot;
import dev.orchestrix.engine.run.WorkflowEvent;
import dev.orchestrix.engine.run.WorkflowRun;
import dev.orchestrix.engine.state.RunState;
import dev.orchestrix.engine.state.TaskState;
import dev.orchestrix.orchestrator.config.JsonCodec;
import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import dev.orchestrix.orchestrator.definition.DefinitionStore;
import dev.orchestrix.orchestrator.definition.StoredDefinition;
import dev.orchestrix.orchestrator.error.ConflictException;
import dev.orchestrix.orchestrator.metrics.RunMetrics;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Durable run state and every state-changing transaction.
 *
 * <p><b>Locking protocol.</b> Each transaction that changes a run first locks that run's
 * {@code workflow_runs} row ({@code FOR UPDATE}, or {@code FOR UPDATE SKIP LOCKED} when claiming),
 * then reads and writes only that run's task, attempt and event rows. Holding the run lock
 * serialises all transitions of one run, so the engine's {@link WorkflowRun} aggregate can be
 * rebuilt from the rows, apply exactly one transition with the same rules as the in-memory executor,
 * and have its changes written back atomically. Lock order is always run row, then task rows.
 * Transactions run at READ COMMITTED, are short, and never perform network calls.
 *
 * <p><b>Ownership and fencing.</b> A claim makes the claiming worker the task's owner and
 * increments {@code fencing_version}, returned as the attempt's token. A report is applied only if
 * the task is RUNNING, the token matches and the reporting worker is the owner. Anything else
 * changes no task state; a refused report is recorded as a {@code REPORT_REJECTED} event.
 *
 * <p><b>Leases and deadlines (M4).</b> A claim sets {@code lease_expires_at} (renewed by the owning
 * worker's task heartbeats) and {@code attempt_deadline} (the task's timeout, never extended). The
 * lease is always capped at the deadline. {@link #reapExpired} moves attempts whose lease lapsed
 * (outcome LOST) or whose deadline passed (outcome TIMED_OUT) to RETRY_WAIT or FAILED according to
 * the task's retry policy. Renewal, reporting and reaping all take the run lock, so for one attempt
 * exactly one of "renewed/reported" and "reaped" wins; the loser sees a changed state or token.
 * A report that arrives after the lease lapsed but before the attempt was reaped is still accepted
 * (nobody else can hold the task yet); after the deadline it is refused and the attempt timed out.
 *
 * <p><b>Retries.</b> A task in RETRY_WAIT becomes claimable when {@code available_at} (now + backoff
 * delay, set when it entered RETRY_WAIT) has passed; the claim moves it through READY to RUNNING.
 *
 * <p><b>Write guard.</b> Each task update includes {@code AND state = <state read under lock>} and
 * must affect exactly one row. A mismatch means the locking protocol was violated, and the whole
 * transaction rolls back.
 */
@Repository
public class RunStore {

    private static final int MAX_ERROR_LENGTH = 2000;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final DefinitionStore definitions;
    private final JsonCodec json;
    private final Clock clock = Clock.systemUTC();
    private final Duration leaseDuration;
    private final RunMetrics metrics;

    /** Test-only fault injection point, invoked inside transactions after task rows are written. */
    private volatile Consumer<String> faultInjector = point -> {};

    public RunStore(JdbcTemplate jdbc, PlatformTransactionManager transactionManager, DefinitionStore definitions,
            JsonCodec json, OrchestrixProperties properties, RunMetrics metrics) {
        this.jdbc = jdbc;
        this.metrics = metrics;
        this.leaseDuration = properties.lease().duration();
        this.tx = new TransactionTemplate(transactionManager);
        this.definitions = definitions;
        this.json = json;
    }

    void setFaultInjector(Consumer<String> faultInjector) {
        this.faultInjector = faultInjector;
    }

    // ------------------------------------------------------------------ submission

    public record SubmitResult(UUID runId, boolean created) {}

    /**
     * Creates a run pinned to {@code definition}: run row, all task rows (roots READY, others
     * PENDING), all dependency edges and the initial events, in one transaction.
     *
     * <p>With an idempotency key, {@code INSERT ... ON CONFLICT DO NOTHING} on the unique key makes
     * concurrent submissions race safely: a loser blocks until the winner commits, then finds its row.
     * Same key and same request hash returns the existing run; a different hash is a conflict.
     */
    public SubmitResult submit(StoredDefinition definition, Map<String, Object> input, String idempotencyKey, String requestHash) {
        return submit(definition, input, idempotencyKey, requestHash, null);
    }

    /** As above; {@code demoSessionId} tags runs started by a demo session (may be null). */
    public SubmitResult submit(StoredDefinition definition, Map<String, Object> input, String idempotencyKey, String requestHash,
            UUID demoSessionId) {
        return tx.execute(status -> {
            UUID runId = UUID.randomUUID();
            int inserted = jdbc.update(
                    "INSERT INTO workflow_runs (id, definition_id, input, status, idempotency_key, request_hash, demo_session_id) "
                            + "VALUES (?, ?, ?::jsonb, 'RUNNING', ?, ?, ?) ON CONFLICT (idempotency_key) DO NOTHING",
                    runId, definition.id(), json.write(input), idempotencyKey, idempotencyKey == null ? null : requestHash,
                    demoSessionId);
            if (inserted == 0) {
                Map<String, Object> existing = jdbc.queryForMap(
                        "SELECT id, request_hash FROM workflow_runs WHERE idempotency_key = ?", idempotencyKey);
                if (!requestHash.equals(existing.get("request_hash"))) {
                    throw new ConflictException("Idempotency-Key '" + idempotencyKey
                            + "' was already used with a different request");
                }
                return new SubmitResult((UUID) existing.get("id"), false);
            }

            ValidatedDag dag = definitions.dag(definition.id());
            WorkflowRun run = WorkflowRun.start(runId.toString(), dag, input, clock);
            List<String> order = dag.topologicalOrder();
            Map<String, Long> taskIds = new HashMap<>();
            for (int i = 0; i < order.size(); i++) {
                String key = order.get(i);
                Long id = jdbc.queryForObject(
                        "INSERT INTO task_runs (run_id, task_key, task_type, topo_index, state) VALUES (?, ?, ?, ?, ?) RETURNING id",
                        Long.class, runId, key, dag.task(key).type(), i, run.taskState(key).name());
                taskIds.put(key, id);
            }
            List<Object[]> edges = new ArrayList<>();
            for (String child : order) {
                for (String parent : dag.parentsOf(child)) {
                    edges.add(new Object[] {runId, taskIds.get(parent), taskIds.get(child)});
                }
            }
            if (!edges.isEmpty()) {
                jdbc.batchUpdate("INSERT INTO task_dependencies (run_id, parent_task_id, child_task_id) VALUES (?, ?, ?)", edges);
            }
            insertEvents(runId, run.newEvents());
            jdbc.update("UPDATE workflow_runs SET event_seq = ? WHERE id = ?", run.lastSequence(), runId);
            return new SubmitResult(runId, true);
        });
    }

    // ------------------------------------------------------------------ claiming

    /** A claimed attempt. {@code fencingToken} must accompany its report. */
    public record Claim(long taskRunId, UUID runId, String taskKey, String taskType, long fencingToken, int attempt,
            TaskContext context, long leaseDurationMs, long timeoutMs) {}

    private record ClaimInfo(UUID workerId, UUID claimRequestId) {}

    /**
     * Claims for {@code workerId} one READY task, or RETRY_WAIT task whose backoff has elapsed, whose
     * type is in {@code types}, from the oldest active run that no other transaction holds.
     *
     * <p>Candidate selection locks the run row with {@code FOR UPDATE SKIP LOCKED}, so concurrent
     * claimers spread across runs instead of queueing on one. Under the lock the run is reloaded and
     * eligibility is re-checked. The READY to RUNNING transition, owner, attempt and fencing
     * increments, the attempt row and the TASK_STARTED event commit together.
     *
     * <p><b>Idempotent retry:</b> if {@code claimRequestId} already produced an attempt for this
     * worker, that attempt is returned again while it is still current (task RUNNING, same token, same
     * owner). If it is no longer current, nothing is returned. This covers a lost claim response: the
     * worker retries with the same id and receives the task it already owns.
     */
    public Optional<Claim> claimNext(UUID workerId, Set<String> types, UUID claimRequestId) {
        Objects.requireNonNull(workerId, "workerId");
        if (types.isEmpty()) {
            return Optional.empty();
        }
        return tx.execute(status -> {
            if (claimRequestId != null) {
                List<Map<String, Object>> prior = jdbc.queryForList("""
                        SELECT a.task_run_id, a.fencing_token, t.run_id
                        FROM task_attempts a JOIN task_runs t ON t.id = a.task_run_id
                        WHERE a.claim_request_id = ? AND a.worker_id = ?""",
                        claimRequestId, workerId);
                if (!prior.isEmpty()) {
                    return redeliver(prior.get(0), workerId);
                }
            }
            List<Map<String, Object>> candidates = jdbc.queryForList("""
                    SELECT r.id, r.definition_id, r.input::text AS input, r.status, r.event_seq
                    FROM workflow_runs r
                    WHERE r.status = 'RUNNING'
                      AND EXISTS (SELECT 1 FROM task_runs t
                                  WHERE t.run_id = r.id AND t.state IN ('READY', 'RETRY_WAIT') AND t.available_at <= now()
                                    AND t.task_type = ANY (?))
                    ORDER BY r.created_at, r.id
                    LIMIT 1
                    FOR UPDATE OF r SKIP LOCKED""",
                    (Object) types.toArray(String[]::new));
            if (candidates.isEmpty()) {
                return Optional.<Claim>empty();
            }
            LoadedRun loaded = load(candidates.get(0));
            if (loaded.run().state() != RunState.RUNNING) {
                return Optional.<Claim>empty();
            }
            Optional<TaskRow> eligible = loaded.tasks().values().stream()
                    .filter(t -> (t.state() == TaskState.READY || t.state() == TaskState.RETRY_WAIT)
                            && t.available() && types.contains(t.type()))
                    .findFirst(); // tasks are in topological order
            if (eligible.isEmpty()) {
                return Optional.<Claim>empty();
            }
            TaskRow task = eligible.get();
            if (task.state() == TaskState.RETRY_WAIT) {
                loaded.run().markRetryReady(task.key());
            }
            TaskContext context = loaded.run().markRunning(task.key());
            persist(loaded, task.key(), new ClaimInfo(workerId, claimRequestId), Map.of());
            return Optional.of(toClaim(loaded, task, task.fencingVersion() + 1, task.attempts() + 1, context));
        });
    }

    private Optional<Claim> redeliver(Map<String, Object> prior, UUID workerId) {
        UUID runId = (UUID) prior.get("run_id");
        long taskRunId = ((Number) prior.get("task_run_id")).longValue();
        long token = ((Number) prior.get("fencing_token")).longValue();
        LoadedRun loaded = lockAndLoad(runId);
        TaskRow task = loaded.taskById(taskRunId);
        if (task.state() != TaskState.RUNNING || task.fencingVersion() != token || !workerId.equals(task.owner())) {
            return Optional.empty();
        }
        return Optional.of(toClaim(loaded, task, token, task.attempts(), loaded.run().contextFor(task.key())));
    }

    private Claim toClaim(LoadedRun loaded, TaskRow task, long token, int attempt, TaskContext context) {
        long timeout = timeoutMs(loaded, task.key());
        return new Claim(task.id(), loaded.runId(), task.key(), task.type(), token, attempt, context,
                Math.min(leaseDuration.toMillis(), timeout), timeout);
    }

    private static long timeoutMs(LoadedRun loaded, String taskKey) {
        return loaded.run().dag().task(taskKey).effectiveTimeoutMs();
    }

    // ------------------------------------------------------------------ completion

    public enum CompletionOutcome {
        /** The report changed state. */
        APPLIED,
        /** Same attempt already reported the same outcome; nothing changed. */
        DUPLICATE,
        /** Fenced-out attempt, non-owning worker, or conflicting outcome; no task state changed. */
        STALE,
        NOT_FOUND
    }

    /**
     * Records an attempt's outcome. Success releases children whose last parent this was, in the
     * same transaction. A retryable failure schedules a retry while the retry policy allows;
     * otherwise failure triggers fail-fast. Applied only for the current attempt of the owning
     * worker, before its deadline. A report after the deadline times the attempt out instead.
     */
    public CompletionOutcome complete(long taskRunId, UUID workerId, long fencingToken, TaskResult result) {
        return tx.execute(status -> {
            List<UUID> owner = jdbc.queryForList("SELECT run_id FROM task_runs WHERE id = ?", UUID.class, taskRunId);
            if (owner.isEmpty()) {
                return CompletionOutcome.NOT_FOUND;
            }
            LoadedRun loaded = lockAndLoad(owner.get(0));
            TaskRow task = loaded.taskById(taskRunId);
            CompletionOutcome refusal = null;
            if (task.fencingVersion() != fencingToken) {
                refusal = CompletionOutcome.STALE;
            } else if (task.state() != TaskState.RUNNING) {
                String expected = result instanceof TaskResult.Success ? "SUCCEEDED" : "FAILED";
                if (expected.equals(attemptOutcome(taskRunId, task.attempts(), workerId))) {
                    return CompletionOutcome.DUPLICATE;
                }
                refusal = CompletionOutcome.STALE;
            } else if (!workerId.equals(task.owner())) {
                refusal = CompletionOutcome.STALE;
            } else if (task.deadlinePassed()) {
                // The attempt overran its timeout: time it out now rather than accept a late result.
                String reason = "attempt " + task.attempts() + " exceeded its " + timeoutMs(loaded, task.key()) + " ms timeout";
                loaded.run().markAttemptLost(task.key(), reason);
                persist(loaded, null, null, Map.of(task.key(), new AttemptClose("TIMED_OUT", reason)));
                appendEvent(loaded, WorkflowEvent.Type.REPORT_REJECTED, task.key(),
                        "worker " + workerId + " token " + fencingToken + " reported after the attempt deadline");
                return CompletionOutcome.STALE;
            }
            if (refusal != null) {
                appendEvent(loaded, WorkflowEvent.Type.REPORT_REJECTED, task.key(),
                        "worker " + workerId + " token " + fencingToken + "; current token " + task.fencingVersion()
                                + ", state " + task.state());
                return refusal;
            }
            AttemptClose close;
            switch (result) {
                case TaskResult.Success success -> {
                    loaded.run().markSucceeded(task.key(), success.output());
                    close = new AttemptClose("SUCCEEDED", null);
                }
                case TaskResult.Failure failure -> {
                    String message = truncate(failure.message());
                    loaded.run().markFailed(task.key(), message, failure.retryable());
                    close = new AttemptClose("FAILED", message);
                }
            }
            persist(loaded, null, null, Map.of(task.key(), close));
            return CompletionOutcome.APPLIED;
        });
    }

    /** Outcome of the given attempt if it belongs to {@code workerId}; null otherwise. */
    private String attemptOutcome(long taskRunId, int attemptNo, UUID workerId) {
        List<String> rows = jdbc.queryForList(
                "SELECT outcome FROM task_attempts WHERE task_run_id = ? AND attempt_no = ? AND worker_id = ?",
                String.class, taskRunId, attemptNo, workerId);
        return rows.isEmpty() ? null : rows.get(0);
    }

    // ------------------------------------------------------------------ leases

    public enum RenewOutcome {
        RENEWED,
        /** Not the current attempt of this worker (fenced out, reaped, finished) or past its deadline. */
        REJECTED,
        NOT_FOUND
    }

    public record Renewal(RenewOutcome outcome, long leaseExpiresInMs) {}

    /**
     * Extends the lease of the current attempt by the lease duration, capped at the attempt
     * deadline. Takes the run lock first, like every other transition, so it cannot interleave
     * with the reaper's decision for the same run. A lapsed lease that has not been reaped yet may
     * still be renewed: nobody else can hold the task until the reaper has run under this lock.
     */
    public Renewal renewLease(long taskRunId, UUID workerId, long fencingToken) {
        return tx.execute(status -> {
            List<UUID> run = jdbc.queryForList("SELECT run_id FROM task_runs WHERE id = ?", UUID.class, taskRunId);
            if (run.isEmpty()) {
                return new Renewal(RenewOutcome.NOT_FOUND, 0);
            }
            jdbc.queryForList("SELECT id FROM workflow_runs WHERE id = ? FOR UPDATE", UUID.class, run.get(0));
            List<Long> remaining = jdbc.queryForList("""
                    UPDATE task_runs
                    SET lease_expires_at = LEAST(now() + ? * interval '1 millisecond', attempt_deadline), updated_at = now()
                    WHERE id = ? AND state = 'RUNNING' AND fencing_version = ? AND owner_worker_id = ?
                      AND attempt_deadline > now()
                    RETURNING (EXTRACT(EPOCH FROM (lease_expires_at - now())) * 1000)::bigint""",
                    Long.class, leaseDuration.toMillis(), taskRunId, fencingToken, workerId);
            return remaining.isEmpty()
                    ? new Renewal(RenewOutcome.REJECTED, 0)
                    : new Renewal(RenewOutcome.RENEWED, remaining.get(0));
        });
    }

    /**
     * One reaper pass: finds runs with an attempt whose lease lapsed or deadline passed, and for
     * each run that no other transaction holds, marks those attempts lost (LOST) or timed out
     * (TIMED_OUT). The retry policy then decides between RETRY_WAIT and FAILED. Each run is handled
     * in its own short transaction. Returns the number of attempts reaped.
     */
    public int reapExpired(int maxRuns) {
        List<UUID> candidates = jdbc.queryForList("""
                SELECT DISTINCT run_id FROM task_runs
                WHERE state = 'RUNNING' AND (lease_expires_at <= now() OR attempt_deadline <= now())
                LIMIT ?""", UUID.class, maxRuns);
        int reaped = 0;
        for (UUID runId : candidates) {
            Integer count = tx.execute(status -> reapRun(runId));
            reaped += count == null ? 0 : count;
        }
        return reaped;
    }

    private int reapRun(UUID runId) {
        List<Map<String, Object>> row = jdbc.queryForList(
                "SELECT id, definition_id, input::text AS input, status, event_seq FROM workflow_runs WHERE id = ? FOR UPDATE SKIP LOCKED",
                runId);
        if (row.isEmpty()) {
            return 0; // another transaction holds the run; a later pass re-checks it
        }
        LoadedRun loaded = load(row.get(0));
        Map<String, AttemptClose> closes = new LinkedHashMap<>();
        for (TaskRow task : loaded.tasks().values()) {
            if (task.state() != TaskState.RUNNING || !(task.leaseExpired() || task.deadlinePassed())) {
                continue; // renewed or finished since the candidate scan
            }
            String outcome;
            String reason;
            if (task.deadlinePassed()) {
                outcome = "TIMED_OUT";
                reason = "attempt " + task.attempts() + " exceeded its " + timeoutMs(loaded, task.key()) + " ms timeout";
            } else {
                outcome = "LOST";
                reason = "attempt " + task.attempts() + " lease expired (worker " + task.owner() + " stopped renewing)";
            }
            loaded.run().markAttemptLost(task.key(), reason);
            closes.put(task.key(), new AttemptClose(outcome, reason));
        }
        if (!closes.isEmpty()) {
            persist(loaded, null, null, closes);
        }
        return closes.size();
    }

    // ------------------------------------------------------------------ internals

    /** {@code waitedMs}: time since the task became claimable ({@code available_at}), for the scheduling-delay metric. */
    private record TaskRow(long id, String key, String type, TaskState state, int attempts, long fencingVersion,
            UUID owner, boolean available, boolean leaseExpired, boolean deadlinePassed, long waitedMs) {}

    /** How the attempt of a task leaving RUNNING in this transaction ended. */
    private record AttemptClose(String outcome, String error) {}

    private record LoadedRun(UUID runId, WorkflowRun run, Map<String, TaskRow> tasks, RunState initialState) {
        TaskRow taskById(long id) {
            return tasks.values().stream().filter(t -> t.id() == id).findFirst()
                    .orElseThrow(() -> new IllegalStateException("task " + id + " not in run " + runId));
        }
    }

    private LoadedRun lockAndLoad(UUID runId) {
        Map<String, Object> row = jdbc.queryForMap(
                "SELECT id, definition_id, input::text AS input, status, event_seq FROM workflow_runs WHERE id = ? FOR UPDATE",
                runId);
        return load(row);
    }

    /** Rebuilds the aggregate. Caller must hold the run row lock. */
    private LoadedRun load(Map<String, Object> runRow) {
        UUID runId = (UUID) runRow.get("id");
        long definitionId = ((Number) runRow.get("definition_id")).longValue();
        Map<String, TaskRow> tasks = new LinkedHashMap<>();
        Map<String, TaskState> states = new LinkedHashMap<>();
        Map<String, Map<String, Object>> outputs = new HashMap<>();
        Map<String, String> errors = new HashMap<>();
        Map<String, Integer> attempts = new HashMap<>();
        jdbc.query("""
                SELECT id, task_key, task_type, state, attempt_count, fencing_version, owner_worker_id,
                       output::text AS output, error, available_at <= now() AS available,
                       COALESCE(lease_expires_at <= now(), false) AS lease_expired,
                       COALESCE(attempt_deadline <= now(), false) AS deadline_passed,
                       GREATEST(0, EXTRACT(EPOCH FROM now() - available_at) * 1000)::bigint AS waited_ms
                FROM task_runs WHERE run_id = ? ORDER BY topo_index""",
                rs -> {
                    String key = rs.getString("task_key");
                    TaskState state = TaskState.valueOf(rs.getString("state"));
                    tasks.put(key, new TaskRow(rs.getLong("id"), key, rs.getString("task_type"), state,
                            rs.getInt("attempt_count"), rs.getLong("fencing_version"),
                            rs.getObject("owner_worker_id", UUID.class), rs.getBoolean("available"),
                            rs.getBoolean("lease_expired"), rs.getBoolean("deadline_passed"), rs.getLong("waited_ms")));
                    states.put(key, state);
                    attempts.put(key, rs.getInt("attempt_count"));
                    String output = rs.getString("output");
                    if (output != null) {
                        outputs.put(key, json.readMap(output));
                    }
                    String error = rs.getString("error");
                    if (error != null) {
                        errors.put(key, error);
                    }
                },
                runId);
        WorkflowRun run = WorkflowRun.restore(
                runId.toString(),
                definitions.dag(definitionId),
                json.readMap((String) runRow.get("input")),
                clock,
                RunState.valueOf((String) runRow.get("status")),
                states, outputs, errors, attempts,
                ((Number) runRow.get("event_seq")).longValue());
        return new LoadedRun(runId, run, tasks, run.state());
    }

    /**
     * Writes the aggregate's changes: changed task rows and their attempt rows, new events, run
     * status and event cursor. {@code claimedKey}/{@code claim} identify a task being claimed in this
     * transaction: its owner is set, attempt and fencing counters increment and an attempt row is
     * inserted, and its lease and deadline are set. A task leaving RUNNING closes its current attempt
     * row with the outcome from {@code closes} (default: from the new state) and drops its lease. A
     * task entering RETRY_WAIT becomes claimable after the aggregate's backoff delay.
     */
    private void persist(LoadedRun loaded, String claimedKey, ClaimInfo claim, Map<String, AttemptClose> closes) {
        RunSnapshot after = loaded.run().snapshot();
        Map<String, Long> retryDelays = loaded.run().retryDelays();
        RunMetrics.Batch observed = metrics.batch();
        for (TaskRow before : loaded.tasks().values()) {
            TaskState next = after.taskState(before.key());
            if (next == before.state()) {
                continue;
            }
            boolean claimed = before.key().equals(claimedKey);
            long timeout = claimed ? timeoutMs(loaded, before.key()) : 0;
            boolean schedule = next == TaskState.READY || next == TaskState.RETRY_WAIT;
            long delayMs = next == TaskState.RETRY_WAIT ? retryDelays.getOrDefault(before.key(), 0L) : 0;
            Map<String, Object> output = after.outputs().get(before.key());
            String error = next == TaskState.FAILED ? after.errors().get(before.key()) : null;
            int updated = jdbc.update("""
                    UPDATE task_runs SET
                        state = ?,
                        output = ?::jsonb,
                        error = ?,
                        owner_worker_id = CASE WHEN ? THEN ? WHEN ? THEN NULL ELSE owner_worker_id END,
                        attempt_count = attempt_count + ?,
                        fencing_version = fencing_version + ?,
                        started_at = CASE WHEN ? THEN now() ELSE started_at END,
                        available_at = CASE WHEN ? THEN now() + ? * interval '1 millisecond' ELSE available_at END,
                        attempt_deadline = CASE WHEN ? THEN now() + ? * interval '1 millisecond'
                                                WHEN ? THEN NULL ELSE attempt_deadline END,
                        lease_expires_at = CASE WHEN ? THEN now() + LEAST(?, ?) * interval '1 millisecond'
                                                WHEN ? THEN NULL ELSE lease_expires_at END,
                        finished_at = CASE WHEN ? THEN now() ELSE NULL END,
                        updated_at = now()
                    WHERE id = ? AND state = ?""",
                    next.name(),
                    next == TaskState.SUCCEEDED && output != null ? json.write(output) : null,
                    error,
                    claimed, claimed ? claim.workerId() : null, next != TaskState.RUNNING,
                    claimed ? 1 : 0,
                    claimed ? 1 : 0,
                    claimed,
                    schedule, delayMs,
                    claimed, timeout, next != TaskState.RUNNING,
                    claimed, leaseDuration.toMillis(), timeout, next != TaskState.RUNNING,
                    next.isTerminal(),
                    before.id(),
                    before.state().name());
            if (updated != 1) {
                throw new IllegalStateException("task " + before.id() + " changed outside the run lock (expected state "
                        + before.state() + ")");
            }
            if (claimed) {
                jdbc.update("""
                        INSERT INTO task_attempts (task_run_id, attempt_no, worker_id, fencing_token, claim_request_id, outcome)
                        VALUES (?, ?, ?, ?, ?, 'RUNNING')""",
                        before.id(), before.attempts() + 1, claim.workerId(), before.fencingVersion() + 1, claim.claimRequestId());
                observed.claimed(before.waitedMs());
            } else if (before.state() == TaskState.RUNNING) {
                AttemptClose close = closes.getOrDefault(before.key(), new AttemptClose(
                        next == TaskState.SUCCEEDED ? "SUCCEEDED" : next == TaskState.FAILED ? "FAILED" : "LOST", error));
                List<Long> duration = jdbc.queryForList("""
                        UPDATE task_attempts SET outcome = ?, error = ?, finished_at = now()
                        WHERE task_run_id = ? AND attempt_no = ? AND outcome = 'RUNNING'
                        RETURNING (EXTRACT(EPOCH FROM finished_at - claimed_at) * 1000)::bigint""",
                        Long.class, close.outcome(), close.error(), before.id(), before.attempts());
                duration.forEach(ms -> observed.attemptClosed(close.outcome(), ms));
            }
        }
        faultInjector.accept("after-task-updates");
        insertEvents(loaded.runId(), loaded.run().newEvents());
        RunState runState = loaded.run().state();
        List<Long> runDuration = jdbc.queryForList("""
                UPDATE workflow_runs SET status = ?, event_seq = ?, updated_at = now(),
                    finished_at = CASE WHEN ? THEN COALESCE(finished_at, now()) ELSE NULL END
                WHERE id = ?
                RETURNING COALESCE((EXTRACT(EPOCH FROM finished_at - created_at) * 1000)::bigint, 0)""",
                Long.class, runState.name(), loaded.run().lastSequence(), runState.isTerminal(), loaded.runId());
        if (runState.isTerminal() && !loaded.initialState().isTerminal() && !runDuration.isEmpty()) {
            observed.runFinished(runState.name(), runDuration.get(0));
        }
        observed.commit();
    }

    /** Appends an orchestrator-level event that changes no task state. Caller holds the run lock. */
    private void appendEvent(LoadedRun loaded, WorkflowEvent.Type type, String taskKey, String detail) {
        long seq = loaded.run().lastSequence() + 1;
        jdbc.update("INSERT INTO workflow_events (run_id, seq, type, task_key, detail) VALUES (?, ?, ?, ?, ?)",
                loaded.runId(), seq, type.name(), taskKey, detail);
        RunMetrics.Batch observed = metrics.batch();
        observed.event(type.name());
        observed.commit();
        jdbc.update("UPDATE workflow_runs SET event_seq = ?, updated_at = now() WHERE id = ?", seq, loaded.runId());
    }

    private void insertEvents(UUID runId, List<WorkflowEvent> events) {
        if (events.isEmpty()) {
            return;
        }
        List<Object[]> rows = new ArrayList<>(events.size());
        RunMetrics.Batch observed = metrics.batch();
        for (WorkflowEvent e : events) {
            rows.add(new Object[] {runId, e.sequence(), e.type().name(), e.taskId(), e.detail()});
            observed.event(e.type().name());
        }
        jdbc.batchUpdate("INSERT INTO workflow_events (run_id, seq, type, task_key, detail) VALUES (?, ?, ?, ?, ?)", rows);
        observed.commit();
    }

    private static String truncate(String message) {
        return message.length() <= MAX_ERROR_LENGTH ? message : message.substring(0, MAX_ERROR_LENGTH) + "…";
    }
}
