package com.example.webanalytics.contracts;

import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import com.google.protobuf.InvalidProtocolBufferException;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;

/**
 * Kafka record contract of topic {@code web-events.v1} (docs/01 §4): key is the UTF-8 string
 * {@code <websiteId>:<visitorId>}, value is {@code IngestedEvent.toByteArray()}.
 * Use {@code StringSerializer}/{@code ByteArraySerializer} and the matching deserializers.
 */
public final class KafkaEventRecords {

    private KafkaEventRecords() {
    }

    /** Partitioning key of a canonical event (UUIDs are already lowercase). */
    public static String key(WebEvent event) {
        return event.getWebsiteId() + ":" + event.getVisitorId();
    }

    /**
     * Wraps a canonical event with the server ingestion time. Only the Collector calls this;
     * receivedAt is never taken from the client.
     */
    public static IngestedEvent ingest(WebEvent canonicalEvent, Clock clock) {
        Objects.requireNonNull(canonicalEvent, "canonicalEvent");
        return IngestedEvent.newBuilder()
                .setEvent(canonicalEvent)
                .setReceivedAtMs(clock.millis())
                .build();
    }

    public static byte[] value(IngestedEvent ingested) {
        return ingested.toByteArray();
    }

    /**
     * Decodes and checks a record read from Kafka: structure, receivedAt presence, the event
     * contract with receivedAt as reference time (not the current retry time), canonical form
     * and the canonical key.
     *
     * @throws InvalidKafkaRecordException if the record violates the contract
     */
    public static IngestedEvent decode(String key, byte[] value) {
        if (value == null) {
            throw new InvalidKafkaRecordException("Record value is null");
        }
        IngestedEvent ingested;
        try {
            ingested = IngestedEvent.parseFrom(value);
        } catch (InvalidProtocolBufferException e) {
            throw new InvalidKafkaRecordException("Record value is not a Protobuf IngestedEvent", e);
        }
        if (!ingested.hasEvent()) {
            throw new InvalidKafkaRecordException("IngestedEvent.event is missing");
        }
        if (!ingested.hasReceivedAtMs() || ingested.getReceivedAtMs() < 0) {
            throw new InvalidKafkaRecordException("IngestedEvent.received_at_ms is missing or negative");
        }
        WebEvent canonical;
        try {
            canonical = WebEventValidator.validate(
                    WebEventProtobufMapper.toRaw(ingested.getEvent()),
                    Instant.ofEpochMilli(ingested.getReceivedAtMs()));
        } catch (EventValidationException e) {
            throw new InvalidKafkaRecordException("Event violates the v1 contract: " + e.errors(), e);
        } catch (MalformedEventException e) {
            throw new InvalidKafkaRecordException("Event is malformed: " + e.getMessage(), e);
        }
        if (!canonical.equals(ingested.getEvent())) {
            throw new InvalidKafkaRecordException("Event is not in canonical form");
        }
        if (!key(canonical).equals(key)) {
            throw new InvalidKafkaRecordException("Record key does not match <websiteId>:<visitorId>");
        }
        return ingested;
    }
}
