package com.example.webanalytics.processor;

import static com.example.webanalytics.processor.ItSupport.CH_PASSWORD;
import static com.example.webanalytics.processor.ItSupport.CH_USER;
import static com.example.webanalytics.processor.ItSupport.TOPIC;
import static com.example.webanalytics.processor.ItSupport.await;
import static com.example.webanalytics.processor.ItSupport.count;
import static com.example.webanalytics.processor.ItSupport.eventIds;
import static com.example.webanalytics.processor.ItSupport.jdbcUrl;
import static org.assertj.core.api.Assertions.assertThat;

import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import com.example.webanalytics.processor.config.KafkaListenerConfiguration;
import com.example.webanalytics.processor.fault.CrashAfterInsertProcessor;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.actuate.health.CompositeHealth;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthEndpoint;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * R06 failure semantics against real Kafka and a real 2-shard ClickHouse cluster (docs/04 §1):
 * <ul>
 *   <li>T11 — coordinator unavailable (frozen: every INSERT times out, outcome unknown) and one target shard
 *       unavailable: no offset passes the failed batch, the batch is retried whole, drain without loss.</li>
 *   <li>T12 — process killed after a successful INSERT and before the offset commit (test-only fixture in a
 *       separate JVM): another member of the group replays the batch; duplicates are physical only.</li>
 *   <li>T16 — invalid record written directly to Kafka: the listener stops without committing, readiness is
 *       DOWN, nothing is skipped automatically; the documented manual recovery drains everything else.</li>
 *   <li>T07 (storage half) — retries and client re-sends with the same eventId do not change exact logical
 *       counts (docs/02 summary template, test copy; the Analytics API itself is Sasha's).</li>
 * </ul>
 * Short timeouts (3 s INSERT) keep the outage tests fast; production uses 30 s.
 */
@Tag("integration")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestMethodOrder(MethodOrderer.MethodName.class)
class ProcessorFailureIT {

    private static final int INSERT_TIMEOUT_MS = 3000;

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
        registry.add("spring.datasource.hikari.data-source-properties.socket_timeout", () -> INSERT_TIMEOUT_MS);
        registry.add("webanalytics.clickhouse.insert-timeout", () -> INSERT_TIMEOUT_MS + "ms");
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
    MeterRegistry meters;

    @Autowired
    HealthEndpoint healthEndpoint;

    // ------------------------------------------------------------------------------------------------ T11

    @Test
    void t11a_coordinatorUnavailable_unknownOutcome_noCommitThenDrainWithoutLoss() throws Exception {
        drained();
        UUID site = UUID.randomUUID();
        List<IngestedEvent> events = events(site, 0, 300);
        // T07: 20 client re-sends of the same logical events through a Collector (same eventId, new receivedAt).
        List<IngestedEvent> resent = events.subList(0, 20).stream()
                .map(e -> e.toBuilder().setReceivedAtMs(e.getReceivedAtMs() + 1500).build()).toList();
        List<IngestedEvent> published = new ArrayList<>(events);
        published.addAll(resent);

        Map<TopicPartition, Long> before = ItSupport.committed(admin);
        double errorsBefore = writeErrors();
        docker("pause", CH1);
        try {
            ItSupport.produce(KAFKA, published);
            await("two failed INSERT attempts", () -> writeErrors() >= errorsBefore + 2);
            assertThat(ItSupport.committed(admin)).as("no offset passes the failed batch").isEqualTo(before);
        } finally {
            docker("unpause", CH1);
        }
        ItSupport.awaitCommittedUpToEnd(admin);

        Oracle oracle = oracle(site, events);
        oracle.print("T11a coordinator frozen", writeErrors() - errorsBefore);
        oracle.assertNoLossNoUnexpected();
        // Processor retries re-insert identical rows; the client re-sends differ only in received_at.
        assertThat(oracle.distinctRows).isEqualTo(published.size());
        assertThat(oracle.distinctRowsWithoutReceivedAt).isEqualTo(events.size());
        assertThat(oracle.summary).as("T07: exact logical counts unchanged").isEqualTo(expectedSummary(events));
    }

    @Test
    void t11b_oneTargetShardUnavailable_noCommit_retriedWithoutLoss() throws Exception {
        drained();
        // Enough websites to hit both shards (routing by cityHash64(website_id)).
        List<UUID> sites = new ArrayList<>();
        List<IngestedEvent> events = new ArrayList<>();
        for (int s = 0; s < 8; s++) {
            UUID site = UUID.randomUUID();
            sites.add(site);
            events.addAll(events(site, 0, 40));
        }

        Map<TopicPartition, Long> before = ItSupport.committed(admin);
        double errorsBefore = writeErrors();
        long shard1RowsDuringOutage;
        docker("pause", CH2);
        try {
            ItSupport.produce(KAFKA, events);
            await("two failed INSERT attempts", () -> writeErrors() >= errorsBefore + 2);
            assertThat(ItSupport.committed(admin)).as("no offset passes the failed batch").isEqualTo(before);
            shard1RowsDuringOutage = count(CH1, "SELECT count() FROM analytics.events_local WHERE website_id IN ("
                    + inList(sites) + ")");
        } finally {
            docker("unpause", CH2);
        }
        ItSupport.awaitCommittedUpToEnd(admin);

        Oracle oracle = oracle(sites, events);
        oracle.print("T11b shard 2 frozen", writeErrors() - errorsBefore);
        System.out.printf("[R06 evidence] T11b rows on the reachable shard 1 while shard 2 was down and nothing was"
                + " committed: %d (> 0 would be a partial physical write)%n", shard1RowsDuringOutage);
        oracle.assertNoLossNoUnexpected();
        assertThat(oracle.distinctRows).as("duplicates are identical rows").isEqualTo(events.size());
        long shard1Sites = count(CH1, "SELECT uniqExact(website_id) FROM analytics.events_local WHERE website_id IN ("
                + inList(sites) + ")");
        assertThat(shard1Sites).as("both shards are targets").isBetween(1L, (long) sites.size() - 1);
    }

    // ------------------------------------------------------------------------------------------------ T12

    @Test
    void t12_crashAfterInsertBeforeCommit_replayedByTheGroup_logicalCountsUnchanged() throws Exception {
        drained();
        stopListener();
        ItSupport.awaitGroupEmpty(admin);
        UUID site = UUID.randomUUID();
        List<IngestedEvent> events = events(site, 0, 1500);
        Map<TopicPartition, Long> before = ItSupport.committed(admin);
        ItSupport.produce(KAFKA, events);

        // Separate JVM, real Processor + test-only fault: halts right after its first successful INSERT.
        Path log = Files.createTempFile("t12-crashing-processor", ".log");
        Process crashing = launchCrashingProcessor(log);
        boolean exited = crashing.waitFor(120, TimeUnit.SECONDS);
        String output = Files.readString(log, StandardCharsets.UTF_8);
        if (!exited) {
            crashing.destroyForcibly();
        }
        assertThat(exited).as("crashing processor exits; output:%n%s", tail(output)).isTrue();
        assertThat(crashing.exitValue()).as(tail(output)).isEqualTo(CrashAfterInsertProcessor.EXIT_CODE);
        int insertedBeforeCrash = Integer.parseInt(output.substring(
                output.indexOf(CrashAfterInsertProcessor.MARKER) + CrashAfterInsertProcessor.MARKER.length()).trim()
                .split("\\s")[0]);

        assertThat(ItSupport.committed(admin)).as("crash before commit: offsets unchanged").isEqualTo(before);
        assertThat(count(CH1, rawCount(site))).as("the INSERT itself succeeded").isEqualTo(insertedBeforeCrash);

        // Restarted processor = another member of the same group, starts from the last committed offsets.
        startListener();
        ItSupport.awaitCommittedUpToEnd(admin);

        Oracle oracle = oracle(site, events);
        oracle.print("T12 crash after INSERT, before commit (rows inserted before crash=" + insertedBeforeCrash + ")",
                0);
        oracle.assertNoLossNoUnexpected();
        assertThat(oracle.raw).as("the crashed batch is stored twice").isEqualTo(events.size() + insertedBeforeCrash);
        assertThat(oracle.distinctRows).as("replayed rows are identical").isEqualTo(events.size());
        assertThat(oracle.summary).isEqualTo(expectedSummary(events));
    }

    // ------------------------------------------------------------------------------------------------ T16

    @Test
    void t16_invalidRecord_stopsWithoutCommitOrSkip_readinessDown_manualRecovery() throws Exception {
        drained();
        stopListener();
        ItSupport.awaitGroupEmpty(admin);
        UUID site = UUID.randomUUID();
        int partition = 4;
        TopicPartition poisonPartition = new TopicPartition(TOPIC, partition);

        List<IngestedEvent> beforePoison = events(site, 0, 30);
        ItSupport.produce(KAFKA, beforePoison);
        long poisonOffset = ItSupport.send(KAFKA, List.of(new ProducerRecord<>(TOPIC, partition, "not-a-valid-key",
                "{\"not\":\"protobuf\"}".getBytes(StandardCharsets.UTF_8)))).get(0).offset();
        List<IngestedEvent> afterPoison = events(site, 30, 35);
        List<ProducerRecord<String, byte[]>> afterRecords = afterPoison.stream()
                .map(e -> new ProducerRecord<>(TOPIC, partition, KafkaEventRecords.key(e.getEvent()),
                        KafkaEventRecords.value(e)))
                .toList();
        ItSupport.send(KAFKA, afterRecords);
        double poisonBefore = meters.get("processor.poison.records").counter().count();

        // 1. The listener meets the record, stops itself, commits nothing past it, readiness DOWN.
        startListener();
        await("listener stopped by the error handler", () -> !consuming());
        assertThat(meters.get("processor.poison.records").counter().count()).isGreaterThan(poisonBefore);
        assertThat(meters.get("processor.listener.running").gauge().value()).isZero();
        assertThat(ItSupport.committed(admin).getOrDefault(poisonPartition, 0L)).isLessThanOrEqualTo(poisonOffset);
        assertThat(count(CH1, "SELECT count() FROM analytics.events WHERE event_id IN ("
                + inList(eventIds(afterPoison)) + ")")).as("nothing behind the invalid record").isZero();
        Health listenerHealth = listenerHealth();
        assertThat(healthEndpoint.healthForPath("readiness").getStatus()).isEqualTo(Status.DOWN);
        assertThat(listenerHealth.getStatus()).isEqualTo(Status.DOWN);
        assertThat(listenerHealth.getDetails()).containsEntry("state", "FAILED");
        Thread.sleep(3000);
        assertThat(consuming()).as("no automatic restart / skip").isFalse();

        // 2. Manual recovery, step A: one record per poll, so everything before the invalid record is committed.
        ConcurrentMessageListenerContainer<?, ?> container = container();
        container.stop();
        container.getContainerProperties().getKafkaConsumerProperties().setProperty("max.poll.records", "1");
        container.start();
        await("committed offset reaches the invalid record",
                () -> ItSupport.committed(admin).getOrDefault(poisonPartition, 0L) == poisonOffset);
        await("listener stops again at the invalid record", () -> !consuming());
        assertThat(ItSupport.committed(admin).get(poisonPartition)).isEqualTo(poisonOffset);

        // Step B: the operator moves the group past exactly this record (group must be empty).
        container.stop();
        ItSupport.awaitGroupEmpty(admin);
        ItSupport.moveGroupOffset(admin, poisonPartition, poisonOffset + 1);

        // Step C: normal settings again.
        container.getContainerProperties().getKafkaConsumerProperties().remove("max.poll.records");
        container.start();
        ItSupport.awaitCommittedUpToEnd(admin);
        await("readiness UP again", () -> healthEndpoint.healthForPath("readiness").getStatus().equals(Status.UP));

        List<IngestedEvent> all = new ArrayList<>(beforePoison);
        all.addAll(afterPoison);
        Oracle oracle = oracle(site, all);
        oracle.print("T16 invalid record at " + TOPIC + "-" + partition + "@" + poisonOffset + ", manual recovery", 0);
        oracle.assertNoLossNoUnexpected();
    }

    // ------------------------------------------------------------------------------------------------ helpers

    private void drained() {
        startListener();
        ItSupport.awaitCommittedUpToEnd(admin);
    }

    private ConcurrentMessageListenerContainer<?, ?> container() {
        return (ConcurrentMessageListenerContainer<?, ?>) listeners.getListenerContainer(
                KafkaListenerConfiguration.LISTENER_ID);
    }

    private void startListener() {
        ConcurrentMessageListenerContainer<?, ?> container = container();
        if (container.isRunning() && !container.isChildRunning()) {
            container.stop(); // stopped abnormally earlier: the parent still reports running
        }
        if (!container.isRunning()) {
            container.start();
        }
        await("listener consuming", this::consuming);
    }

    private void stopListener() {
        ConcurrentMessageListenerContainer<?, ?> container = container();
        container.stop();
        await("listener stopped", () -> !container.isRunning() && !container.isChildRunning());
    }

    private boolean consuming() {
        ConcurrentMessageListenerContainer<?, ?> container = container();
        return container.isRunning() && container.isChildRunning();
    }

    private Health listenerHealth() {
        CompositeHealth readiness = (CompositeHealth) healthEndpoint.healthForPath("readiness");
        return (Health) readiness.getComponents().get("eventListener");
    }

    private double writeErrors() {
        return meters.get("processor.write.errors").counter().count();
    }

    private static List<IngestedEvent> events(UUID site, int from, int to) {
        List<IngestedEvent> events = new ArrayList<>();
        for (int n = from; n < to; n++) {
            events.add(TestEvents.ingested(TestEvents.event(site, n)));
        }
        return events;
    }

    /** docker pause/unpause: the process freezes, TCP connections hang → client timeouts with unknown outcome. */
    private static void docker(String action, GenericContainer<?> node) {
        var client = DockerClientFactory.instance().client();
        if (action.equals("pause")) {
            client.pauseContainerCmd(node.getContainerId()).exec();
        } else {
            client.unpauseContainerCmd(node.getContainerId()).exec();
        }
    }

    private static Process launchCrashingProcessor(Path log) throws Exception {
        String classpath = System.getProperty("java.class.path");
        assertThat(classpath).as("test runtime classpath").contains("event-processor");
        // Argument file: the Windows command line is too short for the full classpath.
        Path argFile = Files.createTempFile("t12-classpath", ".args");
        Files.writeString(argFile, "-cp \"" + classpath.replace('\\', '/') + "\"", StandardCharsets.UTF_8);
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        List<String> command = List.of(java, "@" + argFile, "-Duser.timezone=UTC",
                CrashAfterInsertProcessor.class.getName(),
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--spring.datasource.url=" + jdbcUrl(CH1, "analytics"),
                "--spring.datasource.username=" + CH_USER,
                "--spring.datasource.password=" + CH_PASSWORD,
                "--webanalytics.instance-id=processor-crashing",
                "--server.port=0", // Actuator HTTP server: any free port, never a fixed one on the test host
                // Lets the group evict the killed member quickly (broker minimum 6 s; default 45 s).
                "--spring.kafka.consumer.properties.session.timeout.ms=6000",
                "--spring.kafka.consumer.properties.heartbeat.interval.ms=1000");
        return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }

    private static String tail(String output) {
        String[] lines = output.split("\\R");
        return String.join(System.lineSeparator(), List.of(lines).subList(Math.max(0, lines.length - 40), lines.length));
    }

    // ------------------------------------------------------------------------------------------------ oracle

    /** docs/04 §3: missing = accepted − stored, unexpected = stored − submitted, raw vs logical separately. */
    private record Oracle(Set<String> missing, Set<String> unexpected, long raw, long logical, long distinctRows,
                          long distinctRowsWithoutReceivedAt, List<Long> summary) {

        void assertNoLossNoUnexpected() {
            assertThat(missing).as("accepted but not stored").isEmpty();
            assertThat(unexpected).as("stored but never submitted").isEmpty();
        }

        void print(String scenario, double failedAttempts) {
            System.out.printf("[R06 evidence] %s: failedInsertAttempts=%.0f raw=%d logical=%d physicalDuplicates=%d"
                            + " distinctRows=%d missing=%d unexpected=%d summary=%s%n",
                    scenario, failedAttempts, raw, logical, raw - logical, distinctRows, missing.size(),
                    unexpected.size(), summary);
        }
    }

    private static Oracle oracle(UUID site, List<IngestedEvent> accepted) throws SQLException {
        return oracle(List.of(site), accepted);
    }

    private static Oracle oracle(List<UUID> sites, List<IngestedEvent> accepted) throws SQLException {
        String where = " FROM analytics.events WHERE website_id IN (" + inList(sites) + ")";
        Set<String> stored = new HashSet<>(ItSupport.column(CH1, "SELECT DISTINCT toString(event_id)" + where));
        Set<String> expected = eventIds(accepted);
        Set<String> missing = new HashSet<>(expected);
        missing.removeAll(stored);
        Set<String> unexpected = new HashSet<>(stored);
        unexpected.removeAll(expected);
        String columnsWithoutReceivedAt = "website_id, event_id, visitor_id, session_id, event_type, page_path, country,"
                + " device_type, event_time";
        // docs/02 §5 summary template (test copy), exact distinct over all time.
        List<Long> summary = sites.size() != 1 ? List.of() : List.of(ItSupport.text(CH1, """
                SELECT concat(toString(uniqExact(event_id)), ',',
                              toString(uniqExactIf(event_id, event_type = 'PAGE_VIEW')), ',',
                              toString(uniqExact(visitor_id)), ',',
                              toString(uniqExact(tuple(visitor_id, session_id))), ',',
                              toString(uniqExactIf(event_id, event_type = 'PURCHASE')))
                """ + where).split(",")).stream().map(Long::parseLong).toList();
        return new Oracle(missing, unexpected,
                count(CH1, "SELECT count()" + where),
                count(CH1, "SELECT uniqExact(website_id, event_id)" + where),
                count(CH1, "SELECT uniqExact(" + columnsWithoutReceivedAt + ", received_at)" + where),
                count(CH1, "SELECT uniqExact(" + columnsWithoutReceivedAt + ")" + where),
                summary);
    }

    /** Summary metrics computed independently from the submitted events. */
    private static List<Long> expectedSummary(List<IngestedEvent> events) {
        List<WebEvent> unique = events.stream().map(IngestedEvent::getEvent)
                .collect(Collectors.toMap(WebEvent::getEventId, e -> e, (a, b) -> a)).values().stream().toList();
        return List.of(
                (long) unique.size(),
                unique.stream().filter(e -> e.getEventType() == EventType.PAGE_VIEW).count(),
                unique.stream().map(WebEvent::getVisitorId).distinct().count(),
                unique.stream().map(e -> e.getVisitorId() + "/" + e.getSessionId()).distinct().count(),
                unique.stream().filter(e -> e.getEventType() == EventType.PURCHASE).count());
    }

    private static String rawCount(UUID site) {
        return "SELECT count() FROM analytics.events WHERE website_id = '" + site + "'";
    }

    private static String inList(Collection<?> values) {
        return values.stream().map(v -> "'" + v + "'").collect(Collectors.joining(","));
    }
}
