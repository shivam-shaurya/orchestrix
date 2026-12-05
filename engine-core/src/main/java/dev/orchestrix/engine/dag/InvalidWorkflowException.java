package dev.orchestrix.engine.dag;

import java.util.List;

/** Thrown when a workflow definition fails validation; carries every detected problem. */
public final class InvalidWorkflowException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final transient List<ValidationError> errors;

    public InvalidWorkflowException(List<ValidationError> errors) {
        super("Invalid workflow definition: " + errors);
        this.errors = List.copyOf(errors);
    }

    public List<ValidationError> errors() {
        return errors;
    }
}
