package com.example.webanalytics.processor.listener;

import com.example.webanalytics.processor.storage.EventWriteException;
import java.time.Duration;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ErrorHandlingUtils;
import org.springframework.kafka.listener.RetryListener;

/**
 * Logs every failed delivery attempt of a batch (storage errors and unexpected exceptions alike), so an
 * endless retry is always visible. Positions and error class/message only, never record payloads.
 */
public class BatchRetryLogger implements RetryListener {

    private static final Logger log = LoggerFactory.getLogger(BatchRetryLogger.class);
    private static final int MAX_MESSAGE_LENGTH = 300;

    private final Duration backoff;

    public BatchRetryLogger(Duration backoff) {
        this.backoff = backoff;
    }

    @Override
    public void failedDelivery(ConsumerRecords<?, ?> records, Exception ex, int deliveryAttempt) {
        Throwable cause = rootCause(ex);
        log.warn("Batch attempt {} failed, whole batch retried in {} ms without commit: records={}, from={}, error={}: {}",
                deliveryAttempt, backoff.toMillis(), records.count(), firstOffsets(records),
                cause.getClass().getSimpleName(), shortMessage(cause));
    }

    @Override
    public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
        // Record-level retries do not happen with a batch listener.
    }

    static Throwable rootCause(Exception ex) {
        Throwable cause = ErrorHandlingUtils.findRootCause(ex);
        if (cause instanceof EventWriteException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    private static String firstOffsets(ConsumerRecords<?, ?> records) {
        return records.partitions().stream()
                .map(tp -> tp.partition() + "@" + records.records(tp).get(0).offset())
                .collect(Collectors.joining(",", "[", "]"));
    }

    private static String shortMessage(Throwable cause) {
        String message = String.valueOf(cause.getMessage()).replaceAll("\\s+", " ");
        return message.length() <= MAX_MESSAGE_LENGTH ? message : message.substring(0, MAX_MESSAGE_LENGTH) + "…";
    }
}
