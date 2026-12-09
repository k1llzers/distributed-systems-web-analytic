package com.example.webanalytics.processor.listener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.processor.TestEvents;
import com.example.webanalytics.processor.storage.EventRowWriter;
import com.example.webanalytics.processor.storage.EventWriteException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class EventBatchListenerTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final RecordingWriter writer = new RecordingWriter();
    private final EventBatchListener listener = new EventBatchListener(writer, new ProcessorMetrics(registry),
            Clock.offset(TestEvents.RECEIVED_CLOCK, Duration.ofMillis(250)));
    private final UUID site = UUID.randomUUID();

    @Test
    void wholePollBatchIsWrittenWithOneCallInPollOrder() {
        List<IngestedEvent> events = new ArrayList<>();
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            IngestedEvent ingested = TestEvents.ingested(TestEvents.event(site, i));
            events.add(ingested);
            records.add(record(i, KafkaEventRecords.key(ingested.getEvent()), ingested.toByteArray()));
        }

        listener.onBatch(records);

        assertThat(writer.calls).containsExactly(events);
        assertThat(registry.counter("processor.events.written").count()).isEqualTo(5);
        assertThat(registry.summary("processor.batch.size").max()).isEqualTo(5);
        assertThat(registry.timer("processor.end_to_end.duration").count()).isEqualTo(5);
        assertThat(registry.timer("processor.end_to_end.duration").max(java.util.concurrent.TimeUnit.MILLISECONDS))
                .isEqualTo(250);
    }

    @Test
    void invalidRecordStopsTheBatchBeforeAnythingIsWritten() {
        IngestedEvent valid = TestEvents.ingested(TestEvents.event(site, 1));
        String key = KafkaEventRecords.key(valid.getEvent());
        List<ConsumerRecord<String, byte[]>> records = List.of(
                record(10, key, valid.toByteArray()),
                record(11, key, "{\"not\":\"protobuf\"}".getBytes()),
                record(12, key, valid.toByteArray()));

        assertThatThrownBy(() -> listener.onBatch(records))
                .isInstanceOf(PoisonRecordException.class)
                .satisfies(e -> {
                    PoisonRecordException poison = (PoisonRecordException) e;
                    assertThat(poison.partition()).isEqualTo(3);
                    assertThat(poison.offset()).isEqualTo(11);
                    assertThat(poison.getMessage()).doesNotContain("protobuf");
                });
        assertThat(writer.calls).isEmpty();
        assertThat(registry.counter("processor.poison.records").count()).isEqualTo(1);
    }

    @Test
    void recordWithAWrongKeyIsPoison() {
        IngestedEvent valid = TestEvents.ingested(TestEvents.event(site, 1));
        assertThatThrownBy(() -> listener.onBatch(List.of(record(0, "wrong-key", valid.toByteArray()))))
                .isInstanceOf(PoisonRecordException.class);
        assertThat(writer.calls).isEmpty();
    }

    @Test
    void writeFailurePropagatesSoTheBatchIsNotCommitted() {
        writer.failure = new EventWriteException("down", new SQLException("connection refused"));
        IngestedEvent valid = TestEvents.ingested(TestEvents.event(site, 1));

        assertThatThrownBy(() -> listener.onBatch(
                List.of(record(0, KafkaEventRecords.key(valid.getEvent()), valid.toByteArray()))))
                .isSameAs(writer.failure);
        assertThat(registry.counter("processor.write.errors").count()).isEqualTo(1);
        assertThat(registry.counter("processor.events.written").count()).isZero();
    }

    private static ConsumerRecord<String, byte[]> record(long offset, String key, byte[] value) {
        return new ConsumerRecord<>("web-events.v1", 3, offset, key, value);
    }

    private static final class RecordingWriter implements EventRowWriter {
        final List<List<IngestedEvent>> calls = new ArrayList<>();
        EventWriteException failure;

        @Override
        public void write(List<IngestedEvent> batch) {
            if (failure != null) {
                throw failure;
            }
            calls.add(List.copyOf(batch));
        }
    }
}
