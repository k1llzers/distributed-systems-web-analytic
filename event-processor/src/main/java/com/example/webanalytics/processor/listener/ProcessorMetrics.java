package com.example.webanalytics.processor.listener;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import org.springframework.stereotype.Component;

/** Processor metrics (docs/03 §3); bounded tags only, the {@code instance} tag is global. */
@Component("eventProcessorMetrics") // "processorMetrics" is Micrometer's CPU metrics bean
public class ProcessorMetrics {

    private final Counter eventsWritten;
    private final DistributionSummary batchSize;
    private final Timer batchDuration;
    private final Counter writeErrors;
    private final Counter poisonRecords;
    private final Timer endToEnd;

    public ProcessorMetrics(MeterRegistry registry) {
        eventsWritten = Counter.builder("processor.events.written")
                .description("Rows in successfully stored batches (may include duplicates after retries)")
                .register(registry);
        batchSize = DistributionSummary.builder("processor.batch.size")
                .description("Records per successfully stored poll batch")
                .serviceLevelObjectives(1, 10, 50, 100, 250, 500, 750, 1000)
                .register(registry);
        batchDuration = Timer.builder("processor.batch.duration")
                .description("Batch INSERT duration (successful attempts)")
                .publishPercentileHistogram()
                .register(registry);
        writeErrors = Counter.builder("processor.write.errors")
                .description("Failed batch INSERT attempts")
                .register(registry);
        poisonRecords = Counter.builder("processor.poison.records")
                .description("Kafka records that violate the contract")
                .register(registry);
        endToEnd = Timer.builder("processor.end_to_end.duration")
                .description("receivedAt to successful storage acknowledgement")
                .publishPercentileHistogram()
                .register(registry);
    }

    void batchStored(int size, Duration insertDuration) {
        eventsWritten.increment(size);
        batchSize.record(size);
        batchDuration.record(insertDuration);
    }

    void writeFailed() {
        writeErrors.increment();
    }

    void poisonRecord() {
        poisonRecords.increment();
    }

    void endToEnd(Duration duration) {
        endToEnd.record(duration.isNegative() ? Duration.ZERO : duration);
    }
}
