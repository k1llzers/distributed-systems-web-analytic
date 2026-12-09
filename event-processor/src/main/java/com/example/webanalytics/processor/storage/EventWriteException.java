package com.example.webanalytics.processor.storage;

/** A batch INSERT failed or its outcome is unknown; the whole batch must be retried. */
public class EventWriteException extends RuntimeException {

    public EventWriteException(String message, Throwable cause) {
        super(message, cause);
    }
}
