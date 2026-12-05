package dev.orchestrix.orchestrator.error;

/** A capacity limit or quota was reached (HTTP 429). */
public class TooManyRequestsException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public TooManyRequestsException(String message) {
        super(message);
    }
}
