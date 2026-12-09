package com.example.webanalytics.contracts;

import java.util.Objects;

/** One validation problem, reported as an item of the {@code details} array (docs/01 §6). */
public record FieldError(String field, String message) {

    public FieldError {
        Objects.requireNonNull(field, "field");
        Objects.requireNonNull(message, "message");
    }
}
