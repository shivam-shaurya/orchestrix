package dev.orchestrix.orchestrator.error;

/** A required credential, such as a demo session, is missing, unknown or expired (HTTP 401). */
public class UnauthorizedException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public UnauthorizedException(String message) {
        super(message);
    }
}
