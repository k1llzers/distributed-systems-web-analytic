package com.example.webanalytics.loadtest;

import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.WebEventCodec;
import com.example.webanalytics.contracts.WebEventJsonMapper;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.time.Clock;
import java.time.Instant;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.function.ToIntFunction;

/**
 * E3 supplement: single-thread JVM micro-benchmark of the per-event codec work, outside Docker and HTTP
 * (docs/04 E3 "за можливості окремий JVM encode/decode microbenchmark"). Same generated events as the load test.
 * <ul>
 *   <li>client encode: {@code WebEvent} → JSON bytes vs Protobuf bytes;</li>
 *   <li>Collector decode + validate: exactly {@link WebEventCodec#decodeJson} vs {@link WebEventCodec#decodeProtobuf};</li>
 *   <li>Kafka value: {@code IngestedEvent} bytes from the canonical event — identical work for both HTTP formats.</li>
 * </ul>
 * Simple harness (warm-up rounds, then measured rounds, median and range), not JMH: absolute numbers are
 * indicative; the JSON/Protobuf ratio on the same JVM is the result.
 *
 * <p>{@code ./gradlew :load-tests:codecBenchmark [-Ploadtest.events=10000 -Ploadtest.rounds=10]}
 */
public final class CodecBenchmark {

    private static volatile long sink;

    private CodecBenchmark() {
    }

    public static void main(String[] args) {
        Params params = Params.fromSystem();
        int count = params.getInt("events", 10_000);
        int rounds = params.getInt("rounds", 10);
        int opsPerRound = params.getInt("opsPerRound", 200_000);
        DatasetSpec spec = DatasetSpec.fromParams(Params.of(Map.of("runId", "codec-bench")), Instant.now());
        EventGenerator generator = new EventGenerator(spec, Sites.offline(spec));
        WebEvent[] events = new WebEvent[count];
        byte[][] json = new byte[count][];
        byte[][] proto = new byte[count][];
        for (int i = 0; i < count; i++) {
            events[i] = generator.event(i);
            json[i] = WebEventJsonMapper.encode(events[i]);
            proto[i] = events[i].toByteArray();
        }
        WebEventCodec codec = new WebEventCodec(Clock.systemUTC());
        Clock clock = Clock.systemUTC();

        System.out.printf(Locale.ROOT, "events=%d rounds=%d opsPerRound=%d java=%s%n", count, rounds, opsPerRound,
                Runtime.version());
        System.out.printf(Locale.ROOT, "body bytes avg: json %.1f, protobuf %.1f (ratio %.2f)%n",
                avg(json), avg(proto), avg(json) / avg(proto));
        System.out.println("| Operation | JSON ns/op | Protobuf ns/op | JSON / Protobuf |");
        System.out.println("|---|---:|---:|---:|");
        compare("client encode", rounds, opsPerRound,
                i -> WebEventJsonMapper.encode(events[i % count]).length,
                i -> events[i % count].toByteArray().length);
        compare("Collector decode + validate", rounds, opsPerRound,
                i -> codec.decodeJson(json[i % count]).getSerializedSize(),
                i -> codec.decodeProtobuf(proto[i % count]).getSerializedSize());
        double kafka = median(measure(rounds, opsPerRound,
                i -> KafkaEventRecords.value(KafkaEventRecords.ingest(events[i % count], clock)).length));
        System.out.printf(Locale.ROOT, "| Kafka value (IngestedEvent -> bytes), same for both | %.0f | %.0f | 1.00 |%n",
                kafka, kafka);
    }

    private static void compare(String name, int rounds, int ops, ToIntFunction<Integer> json, ToIntFunction<Integer> proto) {
        double[] j = measure(rounds, ops, json);
        double[] p = measure(rounds, ops, proto);
        System.out.printf(Locale.ROOT, "| %s | %.0f (%.0f-%.0f) | %.0f (%.0f-%.0f) | %.2f |%n", name,
                median(j), j[0], j[j.length - 1], median(p), p[0], p[p.length - 1], median(j) / median(p));
    }

    /** ns/op of each measured round (sorted), after as many warm-up rounds. */
    private static double[] measure(int rounds, int ops, ToIntFunction<Integer> op) {
        double[] result = new double[rounds];
        for (int round = -rounds; round < rounds; round++) {
            long acc = 0;
            long start = System.nanoTime();
            for (int i = 0; i < ops; i++) {
                acc += op.applyAsInt(i);
            }
            long elapsed = System.nanoTime() - start;
            sink += acc;
            if (round >= 0) {
                result[round] = (double) elapsed / ops;
            }
        }
        Arrays.sort(result);
        return result;
    }

    private static double median(double[] sorted) {
        int n = sorted.length;
        return n % 2 == 1 ? sorted[n / 2] : (sorted[n / 2 - 1] + sorted[n / 2]) / 2;
    }

    private static double avg(byte[][] bodies) {
        return Arrays.stream(bodies).mapToInt(b -> b.length).average().orElse(0);
    }
}
