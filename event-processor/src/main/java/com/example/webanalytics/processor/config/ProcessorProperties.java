package com.example.webanalytics.processor.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Processor settings (docs/02 §2, docs/03 §2), bound from {@code webanalytics.*}. */
@ConfigurationProperties(prefix = "webanalytics")
public record ProcessorProperties(
        @DefaultValue("processor") String instanceId,
        Kafka kafka,
        Clickhouse clickhouse,
        Processor processor) {

    /**
     * @param retryBackoff fixed backoff between whole-batch retries of a failed write
     */
    public record Kafka(
            @DefaultValue("web-events.v1") String topic,
            @DefaultValue("web-event-processors-v1") String groupId,
            @DefaultValue("1000ms") Duration retryBackoff) {
    }

    /**
     * @param table         Distributed table written by the Processor (created by storage init, never here)
     * @param insertTimeout bound for one batch INSERT (≤ 30 s)
     */
    public record Clickhouse(
            @DefaultValue("analytics.events") String table,
            @DefaultValue("30000ms") Duration insertTimeout) {
    }

    /**
     * @param autoStartup     start the Kafka listener with the application (tests may start it manually)
     * @param shutdownTimeout how long the container waits for the in-flight batch on shutdown
     */
    public record Processor(
            @DefaultValue("true") boolean autoStartup,
            @DefaultValue("50s") Duration shutdownTimeout) {
    }
}
