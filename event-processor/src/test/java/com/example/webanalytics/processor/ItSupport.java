package com.example.webanalytics.processor;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.proto.IngestedEvent;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

/**
 * Shared real-infrastructure fixtures of the Processor integration tests: pinned Kafka with the topic from the
 * real init script, a 2-shard ClickHouse cluster with the test-only docs/02 DDL (see resources/clickhouse/README.md),
 * plus JDBC / Kafka admin helpers. Plain class: never picked up by component scanning.
 */
public final class ItSupport {

    public static final String TOPIC = "web-events.v1";
    public static final String GROUP = "web-event-processors-v1";
    public static final int PARTITIONS = 6;
    public static final String CH_USER = "it_user";
    public static final String CH_PASSWORD = "it_password";
    public static final Duration DEADLINE = Duration.ofSeconds(60);

    private static final String KAFKA_IMAGE = System.getProperty("webanalytics.kafkaImage", "apache/kafka:3.9.2");
    private static final String CH_IMAGE = System.getProperty("webanalytics.clickhouseImage",
            "clickhouse/clickhouse-server:25.8.33.6");
    private static final String TOPIC_SCRIPT = "/opt/webanalytics/create-topic.sh";

    private ItSupport() {
    }

    // --- containers ---

    public static KafkaContainer kafka(Network network) {
        return new KafkaContainer(KAFKA_IMAGE)
                .withNetwork(network)
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
                .withCopyFileToContainer(MountableFile.forHostPath(
                        repoRoot().resolve("infra/kafka/create-topic.sh")), TOPIC_SCRIPT);
    }

    public static GenericContainer<?> clickhouse(Network network, String alias) {
        return new GenericContainer<>(CH_IMAGE)
                .withNetwork(network)
                .withNetworkAliases(alias)
                .withEnv("CLICKHOUSE_USER", CH_USER)
                .withEnv("CLICKHOUSE_PASSWORD", CH_PASSWORD)
                .withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
                .withCopyFileToContainer(MountableFile.forClasspathResource("clickhouse/cluster.xml"),
                        "/etc/clickhouse-server/config.d/analytics-cluster.xml")
                .withExposedPorts(8123, 9000)
                .waitingFor(Wait.forHttp("/ping").forPort(8123).forStatusCode(200))
                .withStartupTimeout(Duration.ofMinutes(2));
    }

    /** Topic via the real init script; schema via the test-only docs/02 DDL on every node. */
    public static void createTopicAndSchema(KafkaContainer kafka, List<GenericContainer<?>> nodes) throws Exception {
        ExecResult topic = kafka.execInContainer("env", "KAFKA_BOOTSTRAP_SERVERS=localhost:9093", "bash", TOPIC_SCRIPT);
        assertThat(topic.getExitCode()).as(topic.getStderr()).isZero();

        String ddl = Files.readString(Path.of(ItSupport.class.getResource("/clickhouse/schema-docs-02.sql").toURI()),
                StandardCharsets.UTF_8);
        for (GenericContainer<?> node : nodes) {
            try (Connection connection = DriverManager.getConnection(jdbcUrl(node, "default"), CH_USER, CH_PASSWORD);
                 Statement statement = connection.createStatement()) {
                for (String sql : ddl.replaceAll("(?m)^--.*$", "").split(";")) {
                    if (!sql.isBlank()) {
                        statement.execute(sql);
                    }
                }
            }
        }
    }

    public static String jdbcUrl(GenericContainer<?> node, String database) {
        return "jdbc:clickhouse://" + node.getHost() + ":" + node.getMappedPort(8123) + "/" + database;
    }

    // --- ClickHouse ---

    public static long count(GenericContainer<?> node, String sql) {
        try {
            return Long.parseLong(text(node, sql));
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    public static String text(GenericContainer<?> node, String sql) throws SQLException {
        return column(node, sql).get(0);
    }

    public static List<String> column(GenericContainer<?> node, String sql) throws SQLException {
        try (Connection connection = DriverManager.getConnection(jdbcUrl(node, "default"), CH_USER, CH_PASSWORD);
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            List<String> values = new ArrayList<>();
            while (rs.next()) {
                values.add(rs.getString(1));
            }
            return values;
        }
    }

    public static void execute(GenericContainer<?> node, String sql) throws SQLException {
        try (Connection connection = DriverManager.getConnection(jdbcUrl(node, "default"), CH_USER, CH_PASSWORD);
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    // --- Kafka ---

    /** Publishes canonical events exactly as the Collector does (key, Protobuf value, acks=all, idempotence). */
    public static void produce(KafkaContainer kafka, List<IngestedEvent> events) throws Exception {
        List<ProducerRecord<String, byte[]>> records = new ArrayList<>();
        for (IngestedEvent event : events) {
            records.add(new ProducerRecord<>(TOPIC, KafkaEventRecords.key(event.getEvent()), KafkaEventRecords.value(event)));
        }
        send(kafka, records);
    }

    public static List<RecordMetadata> send(KafkaContainer kafka, List<ProducerRecord<String, byte[]>> records)
            throws Exception {
        Map<String, Object> props = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                ProducerConfig.LINGER_MS_CONFIG, 20,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props)) {
            List<Future<RecordMetadata>> sent = new ArrayList<>();
            for (ProducerRecord<String, byte[]> record : records) {
                sent.add(producer.send(record));
            }
            List<RecordMetadata> metadata = new ArrayList<>();
            for (Future<RecordMetadata> future : sent) {
                metadata.add(future.get());
            }
            return metadata;
        }
    }

    /** Committed offsets of the Processor group (partitions without a commit are absent). */
    public static Map<TopicPartition, Long> committed(Admin admin) {
        try {
            Map<TopicPartition, Long> offsets = new HashMap<>();
            admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get()
                    .forEach((tp, offset) -> {
                        if (offset != null) {
                            offsets.put(tp, offset.offset());
                        }
                    });
            return offsets;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static Map<TopicPartition, Long> endOffsets(Admin admin) {
        try {
            Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
            for (int p = 0; p < PARTITIONS; p++) {
                latest.put(new TopicPartition(TOPIC, p), OffsetSpec.latest());
            }
            Map<TopicPartition, Long> ends = new HashMap<>();
            admin.listOffsets(latest).all().get().forEach((tp, info) -> ends.put(tp, info.offset()));
            return ends;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Waits until the group's committed offsets reach the log end on every partition (committed lag = 0). */
    public static void awaitCommittedUpToEnd(Admin admin) {
        await("committed lag = 0", () -> {
            Map<TopicPartition, Long> committed = committed(admin);
            return endOffsets(admin).entrySet().stream()
                    .allMatch(e -> e.getValue().equals(committed.getOrDefault(e.getKey(), 0L)));
        });
    }

    public static void awaitGroupEmpty(Admin admin) {
        await("consumer group has no members", () -> {
            try {
                return admin.describeConsumerGroups(List.of(GROUP)).all().get().get(GROUP).members().isEmpty();
            } catch (Exception e) {
                return false;
            }
        });
    }

    public static void moveGroupOffset(Admin admin, TopicPartition partition, long offset) throws Exception {
        admin.alterConsumerGroupOffsets(GROUP, Map.of(partition, new OffsetAndMetadata(offset))).all().get();
    }

    // --- misc ---

    public static void await(String what, BooleanSupplier condition) {
        Instant deadline = Instant.now().plus(DEADLINE);
        while (Instant.now().isBefore(deadline)) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("Not met within " + DEADLINE + ": " + what);
    }

    public static Set<String> eventIds(List<IngestedEvent> events) {
        Set<String> ids = new HashSet<>();
        events.forEach(e -> ids.add(e.getEvent().getEventId()));
        return ids;
    }

    public static Path repoRoot() {
        return Path.of(System.getProperty("webanalytics.repoRoot", "..")).toAbsolutePath().normalize();
    }
}
