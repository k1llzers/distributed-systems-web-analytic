package com.example.webanalytics.processor.listener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.example.webanalytics.processor.config.KafkaListenerConfiguration;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;

class ListenerHealthIndicatorTest {

    private final KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
    private final ConcurrentMessageListenerContainer<?, ?> container = mock(ConcurrentMessageListenerContainer.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final ListenerHealthIndicator indicator = new ListenerHealthIndicator(registry, meters);

    @Test
    void upWhileTheConsumerIsRunning() {
        state(true, true, true);
        assertThat(indicator.health()).isEqualTo(Health.up().withDetail("state", "RUNNING").build());
        assertThat(meters.get("processor.listener.running").gauge().value()).isEqualTo(1);
    }

    @Test
    void downWhenTheErrorHandlerStoppedTheChildButTheParentStillReportsRunning() {
        state(true, false, false);
        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("state", "FAILED");
        assertThat(meters.get("processor.listener.running").gauge().value()).isZero();
    }

    @Test
    void downWhenStoppedOrNotStarted() {
        state(false, false, true);
        assertThat(indicator.health()).isEqualTo(Health.down().withDetail("state", "STOPPED").build());
    }

    @Test
    void downWhenTheListenerDoesNotExist() {
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
    }

    private void state(boolean running, boolean childRunning, boolean expected) {
        when(registry.getListenerContainer(KafkaListenerConfiguration.LISTENER_ID)).thenAnswer(i -> container);
        when(container.isRunning()).thenReturn(running);
        when(container.isChildRunning()).thenReturn(childRunning);
        when(container.isInExpectedState()).thenReturn(expected);
    }
}
