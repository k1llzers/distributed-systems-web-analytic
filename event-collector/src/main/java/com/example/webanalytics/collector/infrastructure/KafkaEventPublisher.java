package com.example.webanalytics.collector.infrastructure;

import com.example.webanalytics.collector.application.CollectorMetrics;
import com.example.webanalytics.collector.application.EventPublisher;
import com.example.webanalytics.collector.application.PublishFailedException;
import com.example.webanalytics.collector.application.PublishFailedException.Outcome;
import com.example.webanalytics.collector.config.CollectorProperties;
import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

/**
 * Sends {@code IngestedEvent} bytes to {@code web-events.v1} with the shared, long-lived producer of
 * {@link KafkaTemplate} and blocks the request until the broker ACK (acks=all), an error, or the
 * bounded send timeout. No local retry queue and no fire-and-forget: a request either sees the ACK
 * or fails with 503. A timeout does not cancel the send, so the record may still be written.
 *
 * <p>Producer settings (application.yaml, docs/02 §1): acks=all, enable.idempotence=true,
 * max.in.flight=5, delivery.timeout.ms=5000, request.timeout.ms=3000, max.block.ms=2000, linger.ms=5,
 * compression lz4. Worst case: send() blocks ≤ 2 s for metadata, then the wait ≤ 6 s.
 */
@Component
public class KafkaEventPublisher implements EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaEventPublisher.class);

    private final KafkaTemplate<String, byte[]> kafkaTemplate;
    private final Clock clock;
    private final CollectorMetrics metrics;
    private final String topic;
    private final Duration sendTimeout;

    public KafkaEventPublisher(KafkaTemplate<String, byte[]> kafkaTemplate, Clock clock,
                               CollectorMetrics metrics, CollectorProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.clock = clock;
        this.metrics = metrics;
        this.topic = properties.kafka().topic();
        this.sendTimeout = properties.collector().sendTimeout();
    }

    @Override
    public void publish(WebEvent canonicalEvent) {
        IngestedEvent ingested = KafkaEventRecords.ingest(canonicalEvent, clock); // server receivedAt
        String key = KafkaEventRecords.key(canonicalEvent);
        long start = System.nanoTime();
        try {
            CompletableFuture<SendResult<String, byte[]>> future =
                    kafkaTemplate.send(topic, key, KafkaEventRecords.value(ingested));
            future.get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
            metrics.publishDuration("success", elapsed(start));
        } catch (TimeoutException e) {
            throw failed(Outcome.TIMEOUT, e, start);
        } catch (ExecutionException e) {
            throw failed(Outcome.ERROR, e.getCause() != null ? e.getCause() : e, start);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw failed(Outcome.INTERRUPTED, e, start);
        } catch (RuntimeException e) {
            // send() itself can throw, e.g. metadata not available within max.block.ms
            throw failed(Outcome.ERROR, e, start);
        }
    }

    private PublishFailedException failed(Outcome outcome, Throwable cause, long start) {
        metrics.publishDuration(outcome.name().toLowerCase(), elapsed(start));
        // Spring wraps producer errors ("Failed to send"); log the Kafka error underneath.
        Throwable reason = cause instanceof KafkaException && cause.getCause() != null ? cause.getCause() : cause;
        // No payload or IDs in the log; the error class and Kafka message are enough to diagnose.
        log.warn("Kafka publish not acknowledged: outcome={}, error={}: {}",
                outcome, reason.getClass().getSimpleName(), reason.getMessage());
        return new PublishFailedException(outcome, cause);
    }

    private static Duration elapsed(long start) {
        return Duration.ofNanos(System.nanoTime() - start);
    }
}
