package com.example.webanalytics.processor.config;

import com.example.webanalytics.processor.listener.BatchRetryLogger;
import com.example.webanalytics.processor.listener.PoisonRecordException;
import java.time.Duration;
import java.util.Map;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.CommonDelegatingErrorHandler;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Batch listener container (docs/02 §2): one listener thread per instance, AckMode.BATCH with
 * synchronous offset commits after the listener returns, i.e. only after the whole batch was stored.
 * Failure handling: see {@link #errorHandler(Duration)}.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ProcessorProperties.class)
public class KafkaListenerConfiguration {

    public static final String LISTENER_ID = "web-events-writer";
    public static final String CONTAINER_FACTORY = "eventBatchContainerFactory";

    /**
     * Last line of defence: the retrying handler never reaches its recoverer (unlimited attempts, every
     * exception retryable). If it ever did, throwing makes Spring re-seek the batch instead of skipping it.
     */
    private static final ConsumerRecordRecoverer NEVER_SKIP = (record, cause) -> {
        throw new IllegalStateException("Refusing to skip record " + record.topic() + "-" + record.partition()
                + "@" + record.offset(), cause);
    };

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

        factory.setCommonErrorHandler(errorHandler(properties.kafka().retryBackoff()));
        return factory;
    }

    /**
     * docs/02 §2 steps 4–5, checked against the pinned Spring Kafka 3.3.16 sources:
     * <ul>
     *   <li>{@link PoisonRecordException} (a record the Collector cannot have produced) →
     *       {@link CommonContainerStoppingErrorHandler}: the container stops abnormally, the handler throws,
     *       so nothing of the batch is committed. Recovery is manual (runbook in implementation notes).</li>
     *   <li>Anything else (storage outage, timeout with unknown outcome, unexpected bug) →
     *       {@link DefaultErrorHandler}: the listener throws a plain exception (no
     *       {@code BatchListenerFailedException}), so the whole batch is re-delivered to the listener after a
     *       fixed backoff, without limit. During the backoff the consumer is paused and keeps polling, so the
     *       group membership survives ({@code max.poll.interval.ms}). Offsets are committed only after a
     *       successful attempt. If the container stops during retries, nothing is committed.</li>
     * </ul>
     * Spring's default classification treats e.g. {@code ClassCastException} or {@code DeserializationException}
     * as not retryable and sends them to a recoverer that logs "Records discarded" — a silent skip. Every
     * exception is therefore classified retryable, and the recoverer throws.
     */
    public static CommonErrorHandler errorHandler(Duration retryBackoff) {
        FixedBackOff backOff = new FixedBackOff(retryBackoff.toMillis(), FixedBackOff.UNLIMITED_ATTEMPTS);
        DefaultErrorHandler retryWholeBatch = new DefaultErrorHandler(NEVER_SKIP, backOff);
        retryWholeBatch.setClassifications(Map.of(), true);
        retryWholeBatch.setRetryListeners(new BatchRetryLogger(retryBackoff));

        CommonDelegatingErrorHandler handler = new CommonDelegatingErrorHandler(retryWholeBatch);
        handler.addDelegate(PoisonRecordException.class, new CommonContainerStoppingErrorHandler());
        return handler;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static ConcurrentKafkaListenerContainerFactory<Object, Object> castFactory(
            ConcurrentKafkaListenerContainerFactory<String, byte[]> factory) {
        return (ConcurrentKafkaListenerContainerFactory) factory;
    }
}
