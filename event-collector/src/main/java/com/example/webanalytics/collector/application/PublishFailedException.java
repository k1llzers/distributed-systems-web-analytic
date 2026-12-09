package com.example.webanalytics.collector.application;

/**
 * Kafka did not acknowledge the record in time or reported an error → HTTP 503.
 * For {@link Outcome#TIMEOUT} the record may still be written: the result is unknown and the
 * client retries with the same eventId.
 */
public class PublishFailedException extends RuntimeException {

    public enum Outcome {
        /** No ACK within the send timeout; the record may or may not be in Kafka. */
        TIMEOUT,
        /** The producer reported a failure (e.g. delivery timeout, broker unavailable). */
        ERROR,
        /** The request thread was interrupted while waiting (e.g. shutdown). */
        INTERRUPTED
    }

    private final Outcome outcome;

    public PublishFailedException(Outcome outcome, Throwable cause) {
        super("Kafka publish not acknowledged: " + outcome, cause);
        this.outcome = outcome;
    }

    public Outcome outcome() {
        return outcome;
    }
}
