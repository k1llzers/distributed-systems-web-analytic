package com.example.webanalytics.processor.listener;

/**
 * A Kafka record the Collector could not have produced. Carries its position for the logs and for
 * manual recovery; never the payload.
 */
public class PoisonRecordException extends RuntimeException {

    private final String topic;
    private final int partition;
    private final long offset;

    public PoisonRecordException(String topic, int partition, long offset, Throwable cause) {
        super("Invalid record at " + topic + "-" + partition + "@" + offset + ": " + cause.getMessage(), cause);
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
    }

    public String topic() {
        return topic;
    }

    public int partition() {
        return partition;
    }

    public long offset() {
        return offset;
    }
}
