package com.example.webanalytics.processor.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.webanalytics.processor.listener.PoisonRecordException;
import com.example.webanalytics.processor.storage.EventWriteException;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;

/**
 * The real error handler of the Processor (docs/02 §2 steps 4–5) driven like the container drives it for a
 * failed batch: {@code handleBatch} returning normally means "ack (commit) the batch"; throwing means
 * "do not commit". No Docker needed; real-broker behaviour is covered by ProcessorFailureIT.
 */
class ErrorHandlerTest {

    private static final Duration BACKOFF = Duration.ofMillis(20);
    private static final TopicPartition TP = new TopicPartition("web-events.v1", 2);

    private final CommonErrorHandler handler = KafkaListenerConfiguration.errorHandler(BACKOFF);
    private final MockConsumer<String, byte[]> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
    private final MessageListenerContainer container = mock(MessageListenerContainer.class);
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final ConsumerRecords<String, byte[]> batch = new ConsumerRecords<>(Map.of(TP, List.of(
            new ConsumerRecord<>(TP.topic(), TP.partition(), 40, "k", new byte[] {1}),
            new ConsumerRecord<>(TP.topic(), TP.partition(), 41, "k", new byte[] {2}))));

    @BeforeEach
    void setUp() {
        consumer.assign(List.of(TP));
        consumer.updateBeginningOffsets(Map.of(TP, 0L));
        when(container.isRunning()).thenAnswer(invocation -> running.get());
        when(container.getContainerFor(anyString(), anyInt())).thenReturn(container);
        doAnswer(invocation -> {
            running.set(false);
            return null;
        }).when(container).stopAbnormally(any());
    }

    @Test
    void storageFailuresRetryTheWholeBatchUntilItSucceedsThenAck() {
        AtomicInteger calls = new AtomicInteger();
        long start = System.nanoTime();

        handler.handleBatch(failure(new EventWriteException("down", new SQLException("Connection refused"))),
                batch, consumer, container, listenerFailingTimes(calls, 4, attempt ->
                        new EventWriteException("timeout", new SQLTimeoutException("Read timed out"))));

        assertThat(calls).as("redeliveries of the same batch").hasValue(5);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).as("fixed backoff before every redelivery")
                .isGreaterThanOrEqualTo(BACKOFF.multipliedBy(5));
        assertThat(handler.isAckAfterHandle()).as("returning normally = commit after the successful attempt").isTrue();
        assertThat(consumer.paused()).as("consumer resumed after the retries").isEmpty();
        verify(container, never()).stopAbnormally(any());
    }

    @Test
    void exceptionsSpringClassifiesAsFatalAreRetriedNotDiscarded() {
        // Out of the box, DefaultErrorHandler sends ClassCastException straight to its recoverer ("Records discarded").
        AtomicInteger calls = new AtomicInteger();

        handler.handleBatch(failure(new ClassCastException("bug")), batch, consumer, container,
                listenerFailingTimes(calls, 2, attempt -> new ClassCastException("bug")));

        assertThat(calls).hasValue(3);
        verify(container, never()).stopAbnormally(any());
    }

    @Test
    void retriesNeverGiveUpAndAStoppedContainerCommitsNothing() {
        AtomicInteger calls = new AtomicInteger();
        Runnable alwaysFails = () -> {
            if (calls.incrementAndGet() == 50) {
                running.set(false); // e.g. graceful shutdown during a long ClickHouse outage
            }
            throw failure(new EventWriteException("down", new SQLException("Connection refused")));
        };

        assertThatThrownBy(() -> handler.handleBatch(
                failure(new EventWriteException("down", new SQLException())), batch, consumer, container, alwaysFails))
                .as("throwing = the container does not commit the batch")
                .isInstanceOf(KafkaException.class)
                .hasMessageContaining("Container stopped during retries");
        assertThat(calls).as("no attempt limit, no recoverer").hasValue(50);
    }

    @Test
    void invalidRecordStopsTheContainerWithoutRetryOrCommit() {
        AtomicInteger calls = new AtomicInteger();
        PoisonRecordException poison = new PoisonRecordException(TP.topic(), TP.partition(), 41,
                new IllegalArgumentException("not a valid IngestedEvent"));

        assertThatThrownBy(() -> handler.handleBatch(failure(poison), batch, consumer, container,
                () -> calls.incrementAndGet()))
                .isInstanceOf(KafkaException.class)
                .hasMessageContaining("Stopped container")
                .hasRootCauseMessage("not a valid IngestedEvent");
        verify(container).stopAbnormally(any());
        assertThat(calls).as("the listener is not invoked again").hasValue(0);
    }

    /** What the container passes to the error handler when the listener throws. */
    private static ListenerExecutionFailedException failure(RuntimeException cause) {
        return new ListenerExecutionFailedException("Listener failed", cause);
    }

    private static Runnable listenerFailingTimes(AtomicInteger calls, int failures, IntFunction<RuntimeException> error) {
        return () -> {
            int attempt = calls.incrementAndGet();
            if (attempt <= failures) {
                throw failure(error.apply(attempt));
            }
        };
    }
}
