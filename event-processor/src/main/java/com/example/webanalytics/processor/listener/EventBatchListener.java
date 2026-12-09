package com.example.webanalytics.processor.listener;

import com.example.webanalytics.contracts.InvalidKafkaRecordException;
import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.processor.config.KafkaListenerConfiguration;
import com.example.webanalytics.processor.storage.EventRowWriter;
import com.example.webanalytics.processor.storage.EventWriteException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * One poll batch (1..max.poll.records) → validate every record → one synchronous batch INSERT.
 * The method returns normally only after the whole batch is stored; the container then commits the
 * offsets synchronously (AckMode.BATCH). Any failure propagates, so no offset of the batch is committed.
 * No buffering between polls.
 */
@Component
public class EventBatchListener {

    private static final Logger log = LoggerFactory.getLogger(EventBatchListener.class);

    private final EventRowWriter writer;
    private final ProcessorMetrics metrics;
    private final Clock clock;

    public EventBatchListener(EventRowWriter writer, ProcessorMetrics metrics, Clock clock) {
        this.writer = writer;
        this.metrics = metrics;
        this.clock = clock;
    }

    @KafkaListener(
            id = KafkaListenerConfiguration.LISTENER_ID,
            topics = "${webanalytics.kafka.topic}",
            groupId = "${webanalytics.kafka.group-id}",
            containerFactory = KafkaListenerConfiguration.CONTAINER_FACTORY,
            batch = "true")
    public void onBatch(List<ConsumerRecord<String, byte[]>> records) {
        List<IngestedEvent> batch = decode(records);

        long start = System.nanoTime();
        try {
            writer.write(batch);
        } catch (EventWriteException e) {
            metrics.writeFailed();
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            log.warn("Batch INSERT failed, batch will be retried: size={}, first={}, error={}: {}",
                    batch.size(), position(records.get(0)), cause.getClass().getSimpleName(), cause.getMessage());
            throw e;
        }
        Duration insertDuration = Duration.ofNanos(System.nanoTime() - start);
        metrics.batchStored(batch.size(), insertDuration);

        long now = clock.millis();
        for (IngestedEvent event : batch) {
            metrics.endToEnd(Duration.ofMillis(now - event.getReceivedAtMs()));
        }
    }

    /** Validates the whole batch before writing anything (receivedAt as reference time). */
    private List<IngestedEvent> decode(List<ConsumerRecord<String, byte[]>> records) {
        List<IngestedEvent> batch = new ArrayList<>(records.size());
        for (ConsumerRecord<String, byte[]> record : records) {
            try {
                batch.add(KafkaEventRecords.decode(record.key(), record.value()));
            } catch (InvalidKafkaRecordException e) {
                metrics.poisonRecord();
                log.error("Invalid Kafka record {}: {}", position(record), e.getMessage());
                throw new PoisonRecordException(record.topic(), record.partition(), record.offset(), e);
            }
        }
        return batch;
    }

    private static String position(ConsumerRecord<?, ?> record) {
        return record.topic() + "-" + record.partition() + "@" + record.offset();
    }
}
