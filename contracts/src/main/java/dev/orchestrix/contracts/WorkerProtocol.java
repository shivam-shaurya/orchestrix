package dev.orchestrix.contracts;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Internal worker protocol (REST/JSON, version 1). All routes require the shared worker token in
 * {@link #TOKEN_HEADER}. Workers pull: they claim only when they have free capacity.
 *
 * <pre>
 * POST {BASE}/workers/register              RegisterWorkerRequest -> 201 RegisterWorkerResponse
 * POST {BASE}/workers/{workerId}/heartbeat   -> 204, 200 WorkerHeartbeatResponse (a demo command), or 404 if unknown (re-register)
 * POST {BASE}/workers/{workerId}/claim       ClaimRequest -> 200 TaskAssignment | 204 nothing claimable | 404 unknown worker
 * POST {BASE}/tasks/{taskRunId}/complete     CompleteTaskRequest -> 200 ReportResponse | 409 stale | 404
 * POST {BASE}/tasks/{taskRunId}/fail         FailTaskRequest -> 200 ReportResponse | 409 stale | 404
 * POST {BASE}/tasks/{taskRunId}/heartbeat    TaskHeartbeatRequest -> 200 TaskHeartbeatResponse | 409 attempt no longer current | 404
 * POST {BASE}/demo-effects                   EffectRequest -> 200 EffectResponse | 409 key reused with a different request
 * </pre>
 *
 * <p><b>Leases (M4):</b> a claim grants a lease of {@code leaseDurationMs} and an attempt deadline of
 * {@code timeoutMs}. The worker must renew the lease (task heartbeat) well before it expires. If the
 * lease lapses or the deadline passes, the orchestrator may reap the attempt and hand the task to
 * another worker; the old attempt's reports and renewals are then refused with 409, and the worker
 * should stop the handler and discard its result.
 */
public final class WorkerProtocol {

    public static final String BASE = "/internal/v1";
    public static final String TOKEN_HEADER = "X-Orchestrix-Worker-Token";

    private WorkerProtocol() {}

    /**
     * {@code acceptsDemoFaults}: the worker obeys demo fault commands (crash, partition) delivered on
     * heartbeat responses. Optional; absent means false. Only sandbox demo workers should set it.
     */
    public record RegisterWorkerRequest(String name, List<String> capabilities, int maxConcurrency, Boolean acceptsDemoFaults) {
        public RegisterWorkerRequest(String name, List<String> capabilities, int maxConcurrency) {
            this(name, capabilities, maxConcurrency, null);
        }

        public boolean demoFaultsAccepted() {
            return Boolean.TRUE.equals(acceptsDemoFaults);
        }
    }

    /**
     * Sent only to workers registered with {@code acceptsDemoFaults}. {@code command} is
     * {@code CRASH} (terminate the process abruptly) or {@code PARTITION:<ms>} (stop renewing,
     * claiming, heartbeating and reporting for that long, as if cut off from the network).
     */
    public record WorkerHeartbeatResponse(String command) {}

    public record RegisterWorkerResponse(UUID workerId, long heartbeatIntervalMs) {}

    /**
     * {@code claimRequestId} makes claiming idempotent: if the response to a committed claim is lost,
     * retrying with the same id returns the same assignment (while it is still current) instead of
     * claiming another task and stranding the first one.
     */
    public record ClaimRequest(UUID claimRequestId) {}

    /** One claimed attempt. {@code fencingToken} must accompany its report. */
    public record TaskAssignment(
            long taskRunId,
            UUID runId,
            String taskKey,
            String taskType,
            long fencingToken,
            int attempt,
            Map<String, Object> input,
            Map<String, Map<String, Object>> parentOutputs,
            long leaseDurationMs,
            long timeoutMs) {}

    public record CompleteTaskRequest(UUID workerId, long fencingToken, Map<String, Object> output) {}

    /**
     * {@code retryable}: true for a transient failure that the task's retry policy may retry; false
     * or absent (M3 workers do not send it) for a permanent one.
     */
    public record FailTaskRequest(UUID workerId, long fencingToken, String error, Boolean retryable) {
        public boolean retryRequested() {
            return Boolean.TRUE.equals(retryable);
        }
    }

    public record TaskHeartbeatRequest(UUID workerId, long fencingToken) {}

    /** {@code leaseExpiresInMs}: time until the renewed lease lapses (capped by the attempt deadline). */
    public record TaskHeartbeatResponse(long leaseExpiresInMs) {}

    /**
     * A request to the simulated external effect service (for example "charge payment"). The
     * {@code effectKey} is the idempotency key: the first request performs the effect, later requests
     * with the same key and an identical {@code request} replay the stored result.
     */
    public record EffectRequest(String effectKey, String effectType, Map<String, Object> request) {}

    /** {@code replayed}: true when the effect already existed and was not performed again. */
    public record EffectResponse(Map<String, Object> result, boolean replayed, int requestCount) {}

    /** {@code outcome} is APPLIED or DUPLICATE (both mean the result is recorded). */
    public record ReportResponse(String outcome) {}
}
