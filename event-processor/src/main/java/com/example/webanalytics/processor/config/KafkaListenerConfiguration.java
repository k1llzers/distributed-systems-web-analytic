package com.example.webanalytics.processor.config;

import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Batch listener container (docs/02 §2): one listener thread per instance, AckMode.BATCH with
 * synchronous offset commits after the listener returns, i.e. only after the whole batch was stored.
 *
 * <p>Failure handling here is the minimum that never skips records: a failed batch is retried as a
 * whole with an unlimited fixed backoff (no recoverer, no log-and-skip). Poison-record handling
 * (stop the container, readiness false) is added in R06.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ProcessorProperties.class)
public class KafkaListenerConfiguration {

    public static final String LISTENER_ID = "web-events-writer";
    public static final String CONTAINER_FACTORY = "eventBatchContainerFactory";

    @Bean(CONTAINER_FACTORY)
    ConcurrentKafkaListenerContainerFactory<String, byte[]> eventBatchContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            ProcessorProperties properties) {
        ConcurrentKafkaListenerContainerFactory<String, byte[]> factory = new ConcurrentKafkaListenerContainerFactory<>();
        // Applies spring.kafka.listener.* (type=batch, ack-mode, poll-timeout, concurrency) from application.yaml.
        configurer.configure(castFactory(factory), consumerFactory);

        factory.setBatchListener(true);
        factory.setConcurrency(1);
        factory.setAutoStartup(properties.processor().autoStartup());
        var container = factory.getContainerProperties();
        container.setAckMode(AckMode.BATCH);
        container.setSyncCommits(true);
        container.setShutdownTimeout(properties.processor().shutdownTimeout().toMillis());

        FixedBackOff backOff = new FixedBackOff(properties.kafka().retryBackoff().toMillis(), FixedBackOff.UNLIMITED_ATTEMPTS);
        factory.setCommonErrorHandler(new DefaultErrorHandler(backOff));
        return factory;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static ConcurrentKafkaListenerContainerFactory<Object, Object> castFactory(
            ConcurrentKafkaListenerContainerFactory<String, byte[]> factory) {
        return (ConcurrentKafkaListenerContainerFactory) factory;
    }
}
