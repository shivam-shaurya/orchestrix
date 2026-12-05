package dev.orchestrix.orchestrator.run;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Read models returned by the API. All timestamps come from the database clock. */
public final class RunViews {

    private RunViews() {}

    public record RunSummary(
            UUID runId, String workflow, int version, String status, String idempotencyKey,
            Instant createdAt, Instant updatedAt, Instant finishedAt) {}

    /** One attempt of a task: who ran it, with which fencing token, and how it ended. */
    public record AttemptView(
            int attempt, UUID workerId, String workerName, long fencingToken, String outcome, String error,
            Instant claimedAt, Instant finishedAt) {}

    /**
     * {@code ownerWorkerId}/{@code leaseExpiresAt}/{@code attemptDeadline} are set while RUNNING;
     * {@code availableAt} is when a RETRY_WAIT task becomes claimable again.
     */
    public record TaskView(
            String taskKey, String type, String state, int attempts, List<String> dependsOn,
            Map<String, Object> output, String error, Instant startedAt, Instant finishedAt, Instant updatedAt,
            UUID ownerWorkerId, String ownerWorkerName, long fencingToken, Instant leaseExpiresAt, Instant attemptDeadline,
            Instant availableAt, List<AttemptView> attemptHistory) {}

    /** A simulated side effect recorded in the effect ledger for this run. */
    public record EffectView(String effectKey, String effectType, int requestCount, Map<String, Object> result,
            Instant createdAt, Instant lastRequestedAt) {}

    /** {@code serverTime}: database time of the snapshot, for client-side countdowns without clock skew. */
    public record RunDetail(RunSummary run, Map<String, Object> input, List<TaskView> tasks, List<EffectView> effects,
            Instant serverTime) {}

    public record EventView(long seq, String type, String taskKey, String detail, Instant at) {}

    /** Operator view of a terminally failed task (dead-letter equivalent). */
    public record FailedTaskView(UUID runId, String workflow, int version, String runStatus, String taskKey, String type,
            int attempts, String error, Instant finishedAt) {}

    /** Aggregates computed from the database on request; nothing is estimated. */
    public record Stats(Map<String, Long> runsByStatus, Map<String, Long> tasksByState, Map<String, Long> attemptsByOutcome,
            long reportsRejected, long effects, long effectRequests, long effectReplays, long workersHealthy,
            long workersStale, Instant serverTime) {}
}
