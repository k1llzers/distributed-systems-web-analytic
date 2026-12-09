package com.example.webanalytics.collector.application;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import org.springframework.stereotype.Component;

/**
 * Collector business metrics (docs/03 §3). Tags are bounded: format, reason, outcome only
 * (the {@code instance} tag is added globally). Never eventId, websiteId, visitorId or path.
 */
@Component
public class CollectorMetrics {

    private final MeterRegistry registry;

    public CollectorMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    public void accepted(String format) {
        Counter.builder("collector.events.accepted")
                .description("Events acknowledged by Kafka (one per 202 response)")
                .tag("format", format)
                .register(registry).increment();
    }

    /** @param reason validation | malformed | too_large | unsupported_media_type */
    public void rejected(String format, String reason) {
        Counter.builder("collector.events.rejected")
                .description("Requests rejected before publishing")
                .tag("format", format)
                .tag("reason", reason)
                .register(registry).increment();
    }

    public void publishError(String format, PublishFailedException.Outcome outcome) {
        Counter.builder("collector.publish.errors")
                .description("Kafka publish failures and timeouts (503 responses)")
                .tag("format", format)
                .tag("outcome", outcome.name().toLowerCase())
                .register(registry).increment();
    }

    public void payloadBytes(String format, int bytes) {
        DistributionSummary.builder("collector.payload.bytes")
                .description("Actual request body size")
                .baseUnit("bytes")
                .tag("format", format)
                .publishPercentileHistogram()
                .register(registry).record(bytes);
    }

    /** Body decoding + validation time, i.e. the format-dependent part (experiment E3). */
    public void decodeDuration(String format, String outcome, Duration duration) {
        Timer.builder("collector.decode.duration")
                .description("JSON/Protobuf decoding and validation")
                .tag("format", format)
                .tag("outcome", outcome)
                .publishPercentileHistogram()
                .register(registry).record(duration);
    }

    /** @param outcome success | timeout | error | interrupted */
    public void publishDuration(String outcome, Duration duration) {
        Timer.builder("collector.publish.duration")
                .description("Kafka send until ACK, error or timeout")
                .tag("outcome", outcome)
                .publishPercentileHistogram()
                .register(registry).record(duration);
    }
}
