package com.example.webanalytics.processor;

import static com.example.webanalytics.processor.ItSupport.CH_PASSWORD;
import static com.example.webanalytics.processor.ItSupport.CH_USER;
import static com.example.webanalytics.processor.ItSupport.count;
import static com.example.webanalytics.processor.ItSupport.execute;
import static com.example.webanalytics.processor.ItSupport.jdbcUrl;
import static com.example.webanalytics.processor.ItSupport.text;
import static org.assertj.core.api.Assertions.assertThat;

import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import com.example.webanalytics.processor.config.KafkaListenerConfiguration;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.actuate.health.HealthEndpoint;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * R05 against real infrastructure: pinned Kafka (topic from the real init script) and a 2-shard
 * ClickHouse cluster built from the docs/02 §4 DDL (test-only fixture, see resources/clickhouse/README.md).
 * Checks exact column mapping (UUID, strings, DateTime64 UTC), one INSERT per poll batch (≤ 1000 rows),
 * effective insert settings, rows on the shards before offsets are committed, committed offsets.
 */
@Tag("integration")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability(tracing = false) // tests disable metrics export by default; keep /actuator/prometheus
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class ProcessorClickHouseIT {

    static final Network NETWORK = Network.newNetwork();

    @Container
    static final KafkaContainer KAFKA = ItSupport.kafka(NETWORK);

    @Container
    static final GenericContainer<?> CH1 = ItSupport.clickhouse(NETWORK, "clickhouse-1");

    @Container
    static final GenericContainer<?> CH2 = ItSupport.clickhouse(NETWORK, "clickhouse-2");

    private static Admin admin;

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", () -> jdbcUrl(CH1, "analytics"));
        registry.add("spring.datasource.username", () -> CH_USER);
        registry.add("spring.datasource.password", () -> CH_PASSWORD);
        registry.add("webanalytics.processor.auto-startup", () -> "false");
    }

    @BeforeAll
    static void prepareTopicAndSchema() throws Exception {
        ItSupport.createTopicAndSchema(KAFKA, List.of(CH1, CH2));
        admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
    }

    @AfterAll
    static void close() {
        if (admin != null) {
            admin.close();
        }
    }

    @Autowired
    KafkaListenerEndpointRegistry listeners;

    @Autowired
    DataSource dataSource;

    @Autowired
    MeterRegistry meterRegistry;

    @Autowired
    HealthEndpoint healthEndpoint;

    @LocalServerPort
    int port;

    @Test
    void everyColumnIsStoredExactly() throws Exception {
        startListener();
        List<UUID> sites = List.of(
                UUID.fromString("a0000000-0000-4000-8000-000000000001"),
                UUID.fromString("a0000000-0000-4000-8000-000000000002"),
                UUID.fromString("a0000000-0000-4000-8000-000000000003"),
                UUID.fromString("a0000000-0000-4000-8000-000000000004"),
                UUID.fromString("a0000000-0000-4000-8000-000000000005"),
                UUID.fromString("a0000000-0000-4000-8000-000000000006"));
        Map<String, IngestedEvent> expected = new HashMap<>();
        List<IngestedEvent> toSend = new ArrayList<>();
        for (UUID site : sites) {
            for (int n = 0; n < 5; n++) {
                WebEvent event = TestEvents.event(site, n);
                if (n == 1) {
                    event = event.toBuilder().setPagePath("/it's a \"quoted\" \\ path/кошик/%20").build();
                }
                if (n == 2) {
                    event = event.toBuilder().setTimestampMs(0).build(); // epoch is a valid event time
                }
                IngestedEvent ingested = TestEvents.ingested(event);
                toSend.add(ingested);
                expected.put(event.getEventId(), ingested);
            }
        }
        produce(toSend);

        String siteList = sites.stream().map(s -> "'" + s + "'").reduce((a, b) -> a + "," + b).orElseThrow();
        await(() -> count(CH1, "SELECT count() FROM analytics.events WHERE website_id IN (" + siteList + ")")
                == toSend.size());

        try (Connection connection = DriverManager.getConnection(jdbcUrl(CH1, "analytics"), CH_USER, CH_PASSWORD);
             Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("""
                     SELECT toString(website_id), toString(event_id), toString(visitor_id), toString(session_id),
                            event_type, page_path, country, device_type,
                            toUnixTimestamp64Milli(event_time), toUnixTimestamp64Milli(received_at),
                            toString(event_time), timezoneOf(event_time)
                     FROM analytics.events WHERE website_id IN (%s)""".formatted(siteList))) {
            int seen = 0;
            while (rows.next()) {
                seen++;
                IngestedEvent ingested = expected.get(rows.getString(2));
                assertThat(ingested).as("unexpected event_id %s", rows.getString(2)).isNotNull();
                WebEvent event = ingested.getEvent();
                assertThat(rows.getString(1)).isEqualTo(event.getWebsiteId());
                assertThat(rows.getString(3)).isEqualTo(event.getVisitorId());
                assertThat(rows.getString(4)).isEqualTo(event.getSessionId());
                assertThat(rows.getString(5)).isEqualTo(event.getEventType().name());
                assertThat(rows.getString(6)).isEqualTo(event.getPagePath());
                assertThat(rows.getString(7)).isEqualTo(event.getCountry());
                assertThat(rows.getString(8)).isEqualTo(event.getDeviceType().name());
                assertThat(rows.getLong(9)).isEqualTo(event.getTimestampMs());
                assertThat(rows.getLong(10)).isEqualTo(ingested.getReceivedAtMs());
                assertThat(rows.getString(11)).isEqualTo(utcText(event.getTimestampMs()));
                assertThat(rows.getString(12)).isEqualTo("UTC");
            }
            assertThat(seen).isEqualTo(expected.size());
        }

        // Routing by websiteId (docs/02 §4): every site lives on exactly one shard.
        long shard1Sites = count(CH1, "SELECT uniqExact(website_id) FROM analytics.events_local WHERE website_id IN ("
                + siteList + ")");
        long shard2Sites = count(CH2, "SELECT uniqExact(website_id) FROM analytics.events_local WHERE website_id IN ("
                + siteList + ")");
        assertThat(shard1Sites + shard2Sites).isEqualTo(sites.size());

        awaitCommittedUpToEnd();
    }

    @Test
    void onePollBatchIsOneSynchronousInsertOfAtMost1000Rows() throws Exception {
        MessageListenerContainer container = stopListener();
        UUID site = UUID.fromString("b0000000-0000-4000-8000-000000000001");
        int total = 2500;
        String marker = text(CH1, "SELECT toString(now64(6))");
        DistributionSummary batchSize = meterRegistry.get("processor.batch.size").summary();
        long batchesBefore = batchSize.count();
        double rowsBefore = batchSize.totalAmount();

        List<IngestedEvent> toSend = new ArrayList<>();
        for (int n = 0; n < total; n++) {
            toSend.add(TestEvents.ingested(TestEvents.event(site, n)));
        }
        produce(toSend); // backlog exists before the listener starts → full polls

        container.start();
        awaitCommittedUpToEnd();

        // Offsets are committed only after the INSERT returned. With foreground distributed inserts the
        // rows are already in the shards' local tables at that moment: no waiting, no background queue.
        long local1 = count(CH1, "SELECT count() FROM analytics.events_local WHERE website_id = '" + site + "'");
        long local2 = count(CH2, "SELECT count() FROM analytics.events_local WHERE website_id = '" + site + "'");
        assertThat(local1 + local2).isEqualTo(total);
        assertThat(count(CH1, "SELECT count() FROM system.distribution_queue")).isZero();

        long batches = batchSize.count() - batchesBefore;
        assertThat(batchSize.totalAmount() - rowsBefore).isEqualTo(total);
        assertThat(batchSize.max()).isLessThanOrEqualTo(1000);
        assertThat(batches).as("rows are batched").isLessThan(total).isGreaterThanOrEqualTo(3);

        execute(CH1, "SYSTEM FLUSH LOGS");
        List<String> settings = new ArrayList<>();
        long inserts;
        try (Connection connection = DriverManager.getConnection(jdbcUrl(CH1, "default"), CH_USER, CH_PASSWORD);
             Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("""
                     SELECT Settings['async_insert'], Settings['distributed_foreground_insert'],
                            Settings['skip_unavailable_shards']
                     FROM system.query_log
                     WHERE type = 'QueryFinish' AND query_kind = 'Insert' AND is_initial_query
                       AND has(tables, 'analytics.events')
                       AND event_time_microseconds >= toDateTime64('%s', 6)""".formatted(marker))) {
            inserts = 0;
            while (rows.next()) {
                inserts++;
                settings.add(rows.getString(1) + "/" + rows.getString(2) + "/" + rows.getString(3));
            }
        }
        System.out.printf("[R05 evidence] rows=%d batches=%d maxBatch=%.0f inserts=%d local(ch1/ch2)=%d/%d%n",
                total, batches, batchSize.max(), inserts, local1, local2);
        assertThat(inserts).as("one INSERT statement per poll batch").isEqualTo(batches);
        // query_log keeps only settings that differ from the server default: distributed_foreground_insert=1
        // is always there; async_insert / skip_unavailable_shards are 0 = default (empty) or explicitly 0.
        assertThat(settings).allSatisfy(s -> assertThat(s).matches("(0|)/1/(0|)"));
    }

    @Test
    void effectiveSessionSettingsOfTheWriterConnection() throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT toString(getSetting('async_insert')), "
                     + "toString(getSetting('distributed_foreground_insert')), "
                     + "toString(getSetting('skip_unavailable_shards'))")) {
            assertThat(rs.next()).isTrue();
            // async_insert=false, distributed_foreground_insert=true, skip_unavailable_shards=false
            assertThat(List.of(rs.getString(1), rs.getString(2), rs.getString(3)))
                    .containsExactly("false", "true", "false");
        }
    }

    @Test
    void readyWhenClickHouseIsReachableAndTheListenerConsumes() throws Exception {
        startListener();
        ItSupport.await("readiness UP", () -> healthEndpoint.healthForPath("readiness").getStatus().equals(Status.UP));
        // Over real HTTP, as Compose healthchecks and Prometheus use it (Actuator on server.port).
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        HttpResponse<String> readiness = http.send(HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + port + "/actuator/health/readiness")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(readiness.statusCode()).isEqualTo(200);
        HttpResponse<String> metrics = http.send(HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + port + "/actuator/prometheus")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(metrics.statusCode()).isEqualTo(200);
        assertThat(metrics.body()).contains("processor_listener_running", "processor_batch_duration_seconds");
    }

    // --- helpers ---

    private void startListener() {
        MessageListenerContainer container = listeners.getListenerContainer(KafkaListenerConfiguration.LISTENER_ID);
        if (!container.isRunning()) {
            container.start();
        }
    }

    private MessageListenerContainer stopListener() {
        MessageListenerContainer container = listeners.getListenerContainer(KafkaListenerConfiguration.LISTENER_ID);
        if (container.isRunning()) {
            container.stop();
        }
        await(() -> !container.isRunning());
        return container;
    }

    private static void produce(List<IngestedEvent> events) throws Exception {
        ItSupport.produce(KAFKA, events);
    }

    private static void awaitCommittedUpToEnd() {
        ItSupport.awaitCommittedUpToEnd(admin);
    }

    private static void await(BooleanSupplier condition) {
        ItSupport.await("condition", condition);
    }

    private static String utcText(long epochMillis) {
        return java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
                .withZone(java.time.ZoneOffset.UTC).format(Instant.ofEpochMilli(epochMillis));
    }
}
