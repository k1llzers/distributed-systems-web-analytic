package com.example.webanalytics.collector.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Collector settings (docs/03 §2), bound from {@code webanalytics.*} in application.yaml. */
@ConfigurationProperties(prefix = "webanalytics")
public record CollectorProperties(
        @DefaultValue("collector") String instanceId,
        Kafka kafka,
        Collector collector) {

    public record Kafka(@DefaultValue("web-events.v1") String topic) {
    }

    /**
     * @param maxBodyBytes     request body limit for both formats, also for chunked bodies
     * @param sendTimeout      how long a request waits for the Kafka ACK after send()
     * @param readinessTimeout bound for the Kafka metadata check of the readiness probe
     */
    public record Collector(
            @DefaultValue("16384") int maxBodyBytes,
            @DefaultValue("6000ms") Duration sendTimeout,
            @DefaultValue("1500ms") Duration readinessTimeout) {
    }
}
