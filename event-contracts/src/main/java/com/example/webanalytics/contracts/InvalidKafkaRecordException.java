package com.example.webanalytics.contracts;

/**
 * A Kafka record that the Collector could not have produced (poison record).
 * The message describes the violation only, never the payload.
 */
public class InvalidKafkaRecordException extends RuntimeException {

    public InvalidKafkaRecordException(String message) {
        super(message);
    }

    public InvalidKafkaRecordException(String message, Throwable cause) {
        super(message, cause);
    }
}
