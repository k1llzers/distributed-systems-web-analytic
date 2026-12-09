package com.example.webanalytics.collector;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Whole application with no reachable broker (T05, "Kafka absent"): the app starts, is live but not
 * ready, and answers 503 instead of a fake 202. Uses the real Kafka client against a closed port.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability // Spring Boot tests disable metrics export otherwise
class CollectorWithoutKafkaTest {

    @DynamicPropertySource
    static void noBroker(DynamicPropertyRegistry registry) throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        registry.add("spring.kafka.bootstrap-servers", () -> "127.0.0.1:" + closedPort);
        registry.add("webanalytics.instance-id", () -> "collector-test");
    }

    @LocalServerPort
    int port;

    @Autowired
    ProducerFactory<String, byte[]> producerFactory;

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    @Test
    void producerUsesTheContractSettings() {
        Map<String, Object> config = producerFactory.getConfigurationProperties();
        assertThat(config).containsEntry("acks", "all")
                .containsEntry("enable.idempotence", "true")
                .containsEntry("max.in.flight.requests.per.connection", "5")
                .containsEntry("delivery.timeout.ms", "5000")
                .containsEntry("request.timeout.ms", "3000")
                .containsEntry("max.block.ms", "2000")
                .containsEntry("linger.ms", "5")
                .containsEntry("compression.type", "lz4")
                .containsEntry("client.id", "collector-test");
    }

    @Test
    void eventIsNotAcceptedWithoutBroker() throws Exception {
        byte[] body = TestPayloads.protobuf(TestPayloads.event(UUID.randomUUID(), 1));
        long start = System.nanoTime();
        HttpResponse<String> response = http.send(HttpRequest.newBuilder(uri("/api/v1/events"))
                        .header("Content-Type", TestPayloads.PROTOBUF)
                        .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                        .timeout(Duration.ofSeconds(15))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        Duration took = Duration.ofNanos(System.nanoTime() - start);

        assertThat(response.statusCode()).isEqualTo(503);
        assertThat(response.body()).contains("\"code\":\"KAFKA_UNAVAILABLE\"");
        assertThat(took).as("bounded by max.block.ms + send timeout").isLessThan(Duration.ofSeconds(9));
    }

    @Test
    void liveButNotReady() throws Exception {
        assertThat(get("/actuator/health/liveness").statusCode()).isEqualTo(200);
        HttpResponse<String> readiness = get("/actuator/health/readiness");
        assertThat(readiness.statusCode()).isEqualTo(503);
        assertThat(readiness.body()).contains("\"status\":\"DOWN\"");
    }

    @Test
    void prometheusEndpointExposesCollectorMetrics() throws Exception {
        eventIsNotAcceptedWithoutBroker();
        HttpResponse<String> metrics = get("/actuator/prometheus");
        assertThat(metrics.statusCode()).isEqualTo(200);
        assertThat(metrics.body())
                .contains("collector_publish_errors_total{")
                .contains("instance=\"collector-test\"")
                .contains("http_server_requests_seconds_bucket");
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(10)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }
}
