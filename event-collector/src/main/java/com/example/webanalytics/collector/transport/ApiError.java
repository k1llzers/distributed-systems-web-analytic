package com.example.webanalytics.collector.transport;

import com.example.webanalytics.contracts.FieldError;
import java.util.List;

/** Unified error body (docs/01 §6). Never contains payload, stack traces or secrets. */
public record ApiError(String code, String message, List<FieldError> details) {

    public static ApiError of(String code, String message) {
        return new ApiError(code, message, List.of());
    }
}
