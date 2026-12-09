package com.example.webanalytics.collector;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublisher;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

/**
 * Collector against a real broker (pinned image, topic created by infra/kafka/create-topic.sh):
 * T03 ingestion half, T04 (nothing published for invalid requests), T05 (broker outage → 503,
 * retry with the same eventId after recovery), readiness follows Kafka availability.
 */
@Tag("integration")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CollectorKafkaIT {

    private static final String TOPIC = "web-events.v1";
    private static final String SCRIPT = "/opt/webanalytics/create-topic.sh";
    private static final Duration DEADLINE = Duration.ofSeconds(30);

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(
            System.getProperty("webanalytics.kafkaImage", "apache/kafka:3.9.2"))
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .withCopyFileToContainer(MountableFile.forHostPath(
                    Path.of(System.getProperty("webanalytics.repoRoot", "..")).resolve("infra/kafka/create-topic.sh")),
                    SCRIPT);

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @BeforeAll
    static void createTopic() throws Exception {
        ExecResult result = KAFKA.execInContainer("env", "KAFKA_BOOTSTRAP_SERVERS=localhost:9093", "bash", SCRIPT);
        assertThat(result.getExitCode()).as(result.getStderr()).isZero();
    }

    @LocalServerPort
    int port;

    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(2))
            .build();

    @Test
    void jsonAndProtobufOfTheSameEventArePublishedAsTheSameProtobufRecord() throws Exception {
        UUID site = UUID.randomUUID();
        WebEvent event = TestPayloads.event(site, 1);
        Instant before = Instant.now();

        HttpResponse<String> fromJson = post(TestPayloads.JSON, TestPayloads.json(event));
        HttpResponse<String> fromProtobuf = post(TestPayloads.PROTOBUF, TestPayloads.protobuf(event));

        assertThat(fromJson.statusCode()).isEqualTo(202);
        assertThat(fromProtobuf.statusCode()).isEqualTo(202);
        assertThat(fromJson.body()).isEqualTo(fromProtobuf.body())
                .isEqualTo("{\"eventId\":\"" + event.getEventId() + "\",\"status\":\"ACCEPTED\"}");

        List<ConsumerRecord<String, byte[]>> records = consumeForSite(site, records1 -> records1.size() >= 2);
        assertThat(records).hasSize(2);
        for (ConsumerRecord<String, byte[]> record : records) {
            assertThat(record.key()).isEqualTo(site + ":" + event.getVisitorId());
            IngestedEvent ingested = KafkaEventRecords.decode(record.key(), record.value());
            assertThat(ingested.getEvent()).isEqualTo(event);
            assertThat(Instant.ofEpochMilli(ingested.getReceivedAtMs()))
                    .as("receivedAt is server time").isBetween(before.minusSeconds(1), Instant.now());
        }
        assertThat(records.get(0).partition()).isEqualTo(records.get(1).partition());
    }

    @Test
    void invalidRequestsPublishNothing() throws Exception {
        UUID site = UUID.randomUUID();
        WebEvent valid = TestPayloads.event(site, 1);

        assertCode(post(TestPayloads.PROTOBUF,
                valid.toBuilder().setEventId("00000000-0000-0000-0000-000000000000").build().toByteArray()),
                400, "VALIDATION_ERROR");
        assertCode(post(TestPayloads.PROTOBUF, valid.toBuilder().setEventTypeValue(42).build().toByteArray()),
                400, "VALIDATION_ERROR");
        assertCode(post(TestPayloads.PROTOBUF, valid.toBuilder().clearTimestampMs().build().toByteArray()),
                400, "VALIDATION_ERROR");
        assertCode(post(TestPayloads.JSON, new String(TestPayloads.json(valid)).replace("PAGE_VIEW", "VIEW").getBytes()),
                400, "VALIDATION_ERROR");
        assertCode(post(TestPayloads.JSON, "{\"eventId\":".getBytes()), 400, "MALFORMED_BODY");
        assertCode(post("text/plain", TestPayloads.json(valid)), 415, "UNSUPPORTED_MEDIA_TYPE");

        // Oversized: declared Content-Length, and chunked without Content-Length.
        byte[] oversized = padded(TestPayloads.json(valid), 20_000);
        assertCode(post(TestPayloads.JSON, HttpRequest.BodyPublishers.ofByteArray(oversized)), 413, "PAYLOAD_TOO_LARGE");
        assertCode(post(TestPayloads.JSON, chunked(oversized)), 413, "PAYLOAD_TOO_LARGE");

        // A chunked request within the limit is accepted: the limit is not just a Content-Length check.
        WebEvent marker = TestPayloads.event(site, 2);
        assertThat(post(TestPayloads.JSON, chunked(TestPayloads.json(marker))).statusCode()).isEqualTo(202);

        List<ConsumerRecord<String, byte[]>> records = consumeForSite(site, r -> !r.isEmpty());
        assertThat(records).hasSize(1);
        assertThat(KafkaEventRecords.decode(records.get(0).key(), records.get(0).value()).getEvent()).isEqualTo(marker);
    }

    @Test
    void brokerOutageGives503AndARetryWithTheSameEventIdSucceedsAfterRecovery() throws Exception {
        UUID site = UUID.randomUUID();
        WebEvent event = TestPayloads.event(site, 1);
        awaitReadiness(200);

        var docker = KAFKA.getDockerClient();
        docker.pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            long start = System.nanoTime();
            HttpResponse<String> during = post(TestPayloads.PROTOBUF, TestPayloads.protobuf(event));
            Duration took = Duration.ofNanos(System.nanoTime() - start);

            assertCode(during, 503, "KAFKA_UNAVAILABLE");
            assertThat(took).as("no request waits longer than the ~8 s budget").isLessThan(Duration.ofSeconds(9));
            awaitReadiness(503);
            assertThat(get("/actuator/health/liveness").statusCode()).as("outage does not fail liveness").isEqualTo(200);
        } finally {
            docker.unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }

        awaitReadiness(200);
        HttpResponse<String> retry = post(TestPayloads.PROTOBUF, TestPayloads.protobuf(event));
        assertThat(retry.statusCode()).isEqualTo(202);
        assertThat(retry.body()).contains(event.getEventId());

        // The first attempt had an unknown outcome: it may or may not be in Kafka. Every copy is the
        // same logical event with the same eventId; the retry is definitely there.
        List<ConsumerRecord<String, byte[]>> records = consumeForSite(site, r -> !r.isEmpty());
        assertThat(records).hasSizeBetween(1, 2);
        assertThat(records).allSatisfy(r ->
                assertThat(KafkaEventRecords.decode(r.key(), r.value()).getEvent()).isEqualTo(event));
    }

    @Test
    void readinessReportsTheTopic() throws Exception {
        HttpResponse<String> readiness = awaitReadiness(200);
        assertThat(readiness.body()).contains("\"status\":\"UP\"");
    }

    // --- helpers ---

    private static void assertCode(HttpResponse<String> response, int status, String code) {
        assertThat(response.statusCode()).as(response.body()).isEqualTo(status);
        assertThat(response.body()).contains("\"code\":\"" + code + "\"");
    }

    private HttpResponse<String> post(String contentType, byte[] body) throws Exception {
        return post(contentType, HttpRequest.BodyPublishers.ofByteArray(body));
    }

    private HttpResponse<String> post(String contentType, BodyPublisher body) throws Exception {
        return http.send(HttpRequest.newBuilder(uri("/api/v1/events"))
                        .header("Content-Type", contentType)
                        .POST(body)
                        .timeout(Duration.ofSeconds(20))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(10)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /** Polls readiness until it has the expected status (bounded, no fixed sleep). */
    private HttpResponse<String> awaitReadiness(int expectedStatus) throws Exception {
        Instant deadline = Instant.now().plus(DEADLINE);
        HttpResponse<String> last;
        do {
            last = get("/actuator/health/readiness");
            if (last.statusCode() == expectedStatus) {
                return last;
            }
            Thread.sleep(250);
        } while (Instant.now().isBefore(deadline));
        throw new AssertionError("readiness did not become " + expectedStatus + ", last: " + last.statusCode()
                + " " + last.body());
    }

    /** Unknown length → the JDK client sends Transfer-Encoding: chunked. */
    private static BodyPublisher chunked(byte[] body) {
        return HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(body));
    }

    /** Valid JSON made larger than {@code size} with whitespace. */
    private static byte[] padded(byte[] json, int size) {
        String text = new String(json);
        return (text.substring(0, text.length() - 1) + " ".repeat(size) + "}").getBytes();
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    /** Records of one website, read with a fresh group from the beginning until {@code done} or deadline. */
    private static List<ConsumerRecord<String, byte[]>> consumeForSite(
            UUID site, Predicate<List<ConsumerRecord<String, byte[]>>> done) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

        List<ConsumerRecord<String, byte[]>> result = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(TOPIC));
            Instant deadline = Instant.now().plus(DEADLINE);
            // Keep polling a little after `done` so that unexpected extra records would be seen.
            Instant settle = null;
            while (Instant.now().isBefore(deadline) && (settle == null || Instant.now().isBefore(settle))) {
                for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.key() != null && record.key().startsWith(site + ":")) {
                        result.add(record);
                    }
                }
                if (settle == null && done.test(result)) {
                    settle = Instant.now().plusSeconds(2);
                }
            }
        }
        return result;
    }
}
