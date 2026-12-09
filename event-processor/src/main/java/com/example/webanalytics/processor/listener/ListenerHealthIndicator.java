package com.example.webanalytics.processor.listener;

import com.example.webanalytics.processor.config.KafkaListenerConfiguration;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

/**
 * Readiness contributor {@code eventListener} (docs/03 §3): UP only while the Kafka listener is consuming.
 *
 * <p>After an invalid record the error handler stops the <em>child</em> consumer container abnormally while the
 * concurrent parent still reports {@code isRunning() == true}, so the child state is checked explicitly.
 * Also exported as gauge {@code processor.listener.running} (1/0).
 */
@Component("eventListenerHealthIndicator")
public class ListenerHealthIndicator implements HealthIndicator {

    private final KafkaListenerEndpointRegistry registry;

    public ListenerHealthIndicator(KafkaListenerEndpointRegistry registry, MeterRegistry meterRegistry) {
        this.registry = registry;
        Gauge.builder("processor.listener.running", this, indicator -> indicator.consuming() ? 1 : 0)
                .description("1 while the Kafka batch listener is consuming, 0 when stopped or failed")
                .register(meterRegistry);
    }

    @Override
    public Health health() {
        MessageListenerContainer container = registry.getListenerContainer(KafkaListenerConfiguration.LISTENER_ID);
        if (container == null) {
            return Health.down().withDetail("state", "MISSING").build();
        }
        if (consuming(container)) {
            return Health.up().withDetail("state", "RUNNING").build();
        }
        // Not in the expected state = stopped by the error handler (invalid record): manual recovery needed.
        String state = container.isInExpectedState() ? "STOPPED" : "FAILED";
        return Health.down().withDetail("state", state).build();
    }

    boolean consuming() {
        MessageListenerContainer container = registry.getListenerContainer(KafkaListenerConfiguration.LISTENER_ID);
        return container != null && consuming(container);
    }

    private static boolean consuming(MessageListenerContainer container) {
        if (!container.isRunning()) {
            return false;
        }
        return !(container instanceof ConcurrentMessageListenerContainer<?, ?> concurrent) || concurrent.isChildRunning();
    }
}
