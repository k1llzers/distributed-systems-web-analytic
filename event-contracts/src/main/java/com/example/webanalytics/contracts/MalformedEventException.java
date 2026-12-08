package com.example.webanalytics.contracts;

/**
 * The body could not be parsed as a JSON object / Protobuf {@code WebEvent}.
 * Maps to HTTP 400 {@code MALFORMED_BODY}. The message never contains payload content.
 */
public class MalformedEventException extends RuntimeException {

    public MalformedEventException(String message) {
        super(message);
    }

    public MalformedEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
