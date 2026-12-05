package dev.orchestrix.engine.dag;

/**
 * How often a task may be attempted and how long to wait between attempts.
 *
 * <p><b>Backoff:</b> capped exponential with "equal jitter". After the {@code n}-th failed attempt
 * the base delay is {@code min(maxBackoffMs, initialBackoffMs * 2^(n-1))}; the actual delay is
 * uniformly drawn from {@code [base/2, base]}. Half of the base is kept so retries never collapse to
 * zero; the random half spreads retries of many tasks that failed together (for example after one
 * worker crashed) so they do not hit the next worker in lockstep.
 *
 * @param maxAttempts total attempts including the first; 1 means never retry
 */
public record RetryPolicy(int maxAttempts, long initialBackoffMs, long maxBackoffMs) {

    /** Applied to tasks that declare no policy. */
    public static final RetryPolicy DEFAULT = new RetryPolicy(3, 500, 10_000);

    public static final int MAX_ATTEMPTS_LIMIT = 20;
    public static final long MAX_BACKOFF_LIMIT_MS = 3_600_000;

    /** Returns a description of what is wrong, or null if the policy is valid. */
    public String problem() {
        if (maxAttempts < 1 || maxAttempts > MAX_ATTEMPTS_LIMIT) {
            return "maxAttempts must be between 1 and " + MAX_ATTEMPTS_LIMIT;
        }
        if (initialBackoffMs < 0 || maxBackoffMs < 0 || maxBackoffMs > MAX_BACKOFF_LIMIT_MS) {
            return "backoff must be between 0 and " + MAX_BACKOFF_LIMIT_MS + " ms";
        }
        if (initialBackoffMs > maxBackoffMs) {
            return "initialBackoffMs must not exceed maxBackoffMs";
        }
        return null;
    }

    /**
     * Delay before the next attempt after {@code failedAttempts} attempts have failed.
     *
     * @param jitter a value in [0, 1); injected so tests are deterministic
     */
    public long backoffMs(int failedAttempts, double jitter) {
        if (failedAttempts < 1) {
            throw new IllegalArgumentException("failedAttempts must be >= 1");
        }
        if (jitter < 0 || jitter >= 1) {
            throw new IllegalArgumentException("jitter must be in [0, 1)");
        }
        int shift = Math.min(failedAttempts - 1, 40); // initial <= 2^22, so << 40 cannot overflow
        long base = Math.min(maxBackoffMs, initialBackoffMs << shift);
        long half = base / 2;
        return half + (long) (jitter * (base - half));
    }
}
