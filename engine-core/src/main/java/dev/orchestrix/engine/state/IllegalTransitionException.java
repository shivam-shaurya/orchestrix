package dev.orchestrix.engine.state;

/** Raised when a caller attempts a task or run transition the state machine does not allow. */
public final class IllegalTransitionException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public IllegalTransitionException(String message) {
        super(message);
    }
}
