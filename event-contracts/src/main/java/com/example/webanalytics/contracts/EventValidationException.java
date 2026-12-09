package com.example.webanalytics.contracts;

import java.util.List;

/**
 * The body was syntactically valid, but the event violates the v1 contract.
 * Maps to HTTP 400 {@code VALIDATION_ERROR}. Messages never contain the submitted values.
 */
public class EventValidationException extends RuntimeException {

    private final List<FieldError> errors;

    public EventValidationException(List<FieldError> errors) {
        super("Event validation failed: " + errors.size() + " error(s)");
        if (errors.isEmpty()) {
            throw new IllegalArgumentException("errors must not be empty");
        }
        this.errors = List.copyOf(errors);
    }

    public List<FieldError> errors() {
        return errors;
    }
}
