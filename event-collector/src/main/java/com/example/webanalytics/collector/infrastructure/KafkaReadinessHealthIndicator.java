package com.example.webanalytics.collector.infrastructure;

import com.example.webanalytics.collector.config.CollectorProperties;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

/**
 * Readiness contributor "kafka" (docs/03 §3): the Collector is ready only if Kafka metadata for the
 * event topic can be fetched within a bounded time. Part of the readiness group only, so a Kafka
 * outage makes HAProxy stop routing here but never fails liveness (no restart loop).
 * Details contain only the topic name and partition count.
 */
@Component("kafkaHealthIndicator")
public class KafkaReadinessHealthIndicator implements HealthIndicator, DisposableBean {

    private final KafkaAdmin kafkaAdmin;
    private final String topic;
    private final Duration timeout;
    private volatile Admin admin;

    public KafkaReadinessHealthIndicator(KafkaAdmin kafkaAdmin, CollectorProperties properties) {
        this.kafkaAdmin = kafkaAdmin;
        this.topic = properties.kafka().topic();
        this.timeout = properties.collector().readinessTimeout();
    }

    @Override
    public Health health() {
        try {
            TopicDescription description = admin()
                    .describeTopics(List.of(topic), new DescribeTopicsOptions().timeoutMs((int) timeout.toMillis()))
                    .topicNameValues().get(topic)
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            return Health.up()
                    .withDetail("topic", topic)
                    .withDetail("partitions", description.partitions().size())
                    .build();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Health.down().withDetail("topic", topic).withDetail("error", "interrupted").build();
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            return Health.down()
                    .withDetail("topic", topic)
                    .withDetail("error", cause.getClass().getSimpleName())
                    .build();
        }
    }

    /** Created on first use, so the application starts (not ready) even if Kafka is down. */
    private Admin admin() {
        Admin current = admin;
        if (current == null) {
            synchronized (this) {
                current = admin;
                if (current == null) {
                    Map<String, Object> config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
                    int timeoutMs = (int) timeout.toMillis();
                    config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, timeoutMs);
                    config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, timeoutMs);
                    config.putIfAbsent(AdminClientConfig.CLIENT_ID_CONFIG, "collector-readiness");
                    current = Admin.create(config);
                    admin = current;
                }
            }
        }
        return current;
    }

    @Override
    public void destroy() {
        Admin current = admin;
        if (current != null) {
            current.close(Duration.ofSeconds(2));
        }
    }
}
