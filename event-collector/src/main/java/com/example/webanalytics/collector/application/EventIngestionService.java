package com.example.webanalytics.collector.application;

import com.example.webanalytics.contracts.EventValidationException;
import com.example.webanalytics.contracts.MalformedEventException;
import com.example.webanalytics.contracts.WebEventCodec;
import com.example.webanalytics.contracts.proto.WebEvent;
import org.springframework.stereotype.Service;

/**
 * Decode + validate (shared contracts module), then publish to Kafka and wait for the ACK.
 * No database or Analytics lookup: an unknown but well-formed websiteId is accepted (ADR-12).
 */
@Service
public class EventIngestionService {

    public enum Format {
        JSON("json"), PROTOBUF("protobuf");

        private final String tag;

        Format(String tag) {
            this.tag = tag;
        }

        public String tag() {
            return tag;
        }
    }

    private final WebEventCodec codec;
    private final EventPublisher publisher;
    private final CollectorMetrics metrics;

    public EventIngestionService(WebEventCodec codec, EventPublisher publisher, CollectorMetrics metrics) {
        this.codec = codec;
        this.publisher = publisher;
        this.metrics = metrics;
    }

    /**
     * @return the canonical event that Kafka acknowledged
     * @throws MalformedEventException  400 MALFORMED_BODY, nothing published
     * @throws EventValidationException 400 VALIDATION_ERROR, nothing published
     * @throws PublishFailedException   503 KAFKA_UNAVAILABLE
     */
    public WebEvent ingest(Format format, byte[] body) {
        metrics.payloadBytes(format.tag(), body.length);
        WebEvent event = decode(format, body);
        try {
            publisher.publish(event);
        } catch (PublishFailedException e) {
            metrics.publishError(format.tag(), e.outcome());
            throw e;
        }
        metrics.accepted(format.tag());
        return event;
    }

    private WebEvent decode(Format format, byte[] body) {
        long start = System.nanoTime();
        String outcome = "invalid";
        try {
            WebEvent event = switch (format) {
                case JSON -> codec.decodeJson(body);
                case PROTOBUF -> codec.decodeProtobuf(body);
            };
            outcome = "valid";
            return event;
        } catch (MalformedEventException e) {
            metrics.rejected(format.tag(), "malformed");
            throw e;
        } catch (EventValidationException e) {
            metrics.rejected(format.tag(), "validation");
            throw e;
        } finally {
            metrics.decodeDuration(format.tag(), outcome, java.time.Duration.ofNanos(System.nanoTime() - start));
        }
    }
}
