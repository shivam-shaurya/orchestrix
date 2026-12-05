package dev.orchestrix.orchestrator.error;

/** The request contradicts stored state, e.g. a reused idempotency key with a different payload. */
public class ConflictException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ConflictException(String message) {
        super(message);
    }
}
