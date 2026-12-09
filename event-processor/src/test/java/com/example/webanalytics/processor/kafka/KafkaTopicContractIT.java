package com.example.webanalytics.processor.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.WebEventCodec;
import com.example.webanalytics.contracts.proto.DeviceType;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

/**
 * R03: the real broker image and the real init script (infra/kafka/create-topic.sh) give the topic
 * of docs/01 §4; Protobuf values, key routing and committed offsets behave as the pipeline expects.
 */
@Tag("integration")
@Testcontainers
class KafkaTopicContractIT {

    private static final String TOPIC = "web-events.v1";
    private static final int PARTITIONS = 6;
    private static final String SCRIPT = "/opt/webanalytics/create-topic.sh";
    /** Broker-internal listener of the Testcontainers Kafka image, usable from inside the container. */
    private static final String INTERNAL_BOOTSTRAP = "localhost:9093";
    private static final Duration DEADLINE = Duration.ofSeconds(30);

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(
            System.getProperty("webanalytics.kafkaImage", "apache/kafka:3.9.2"))
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .withCopyFileToContainer(MountableFile.forHostPath(repoRoot().resolve("infra/kafka/create-topic.sh")), SCRIPT);

    private static Admin admin;
    private static ExecResult initResult;

    @BeforeAll
    static void createTopicWithTheInitScript() throws Exception {
        initResult = runInitScript(Map.of());
        admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
    }

    @AfterAll
    static void closeAdmin() {
        if (admin != null) {
            admin.close();
        }
    }

    @Test
    void initScriptCreatesTheTopicAsSpecified() throws Exception {
        assertThat(initResult.getExitCode()).as(initResult.getStderr()).isZero();
        assertThat(initResult.getStdout()).contains("OK: " + TOPIC);

        TopicDescription description = admin.describeTopics(List.of(TOPIC)).allTopicNames().get().get(TOPIC);
        assertThat(description.partitions()).hasSize(PARTITIONS);
        assertThat(description.partitions()).allSatisfy(p -> assertThat(p.replicas()).hasSize(1));

        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, TOPIC);
        Config config = admin.describeConfigs(List.of(resource)).all().get().get(resource);
        assertThat(config.get("retention.ms").value()).isEqualTo("259200000");
        assertThat(config.get("cleanup.policy").value()).isEqualTo("delete");
    }

    @Test
    void initScriptIsIdempotentAndRefusesAMismatchingTopic() throws Exception {
        assertThat(runInitScript(Map.of()).getExitCode()).isZero();

        ExecResult mismatch = runInitScript(Map.of("KAFKA_TOPIC_PARTITIONS", "3"));
        assertThat(mismatch.getExitCode()).isNotZero();
        assertThat(mismatch.getStderr()).contains("partitions=6, expected 3");
        assertThat(admin.describeTopics(List.of(TOPIC)).allTopicNames().get().get(TOPIC).partitions())
                .as("existing topic is not modified").hasSize(PARTITIONS);
    }

    @Test
    void autoTopicCreationIsDisabled() throws Exception {
        try (KafkaProducer<String, byte[]> producer = producer(Map.of(ProducerConfig.MAX_BLOCK_MS_CONFIG, 3000))) {
            var future = producer.send(new ProducerRecord<>("auto-created-topic", "k", new byte[] {1}));
            assertThatThrownBy(future::get)
                    .hasCauseInstanceOf(TimeoutException.class)
                    .hasRootCauseInstanceOf(UnknownTopicOrPartitionException.class);
        }
        assertThat(admin.listTopics().names().get()).doesNotContain("auto-created-topic");
    }

    @Test
    void protobufValuesKeyRoutingAndCommittedOffsets() throws Exception {
        Clock clock = Clock.fixed(Instant.parse("2026-12-07T12:00:00Z"), ZoneOffset.UTC);
        WebEventCodec codec = new WebEventCodec(clock);
        String group = "it-" + UUID.randomUUID();

        // 2 websites x 10 visitors x 3 events, sent in order per visitor.
        List<IngestedEvent> sent = new ArrayList<>();
        Map<String, Integer> partitionByKey = new HashMap<>();
        try (KafkaProducer<String, byte[]> producer = producer(Map.of())) {
            for (int seq = 0; seq < 3; seq++) {
                for (int site = 0; site < 2; site++) {
                    for (int visitor = 0; visitor < 10; visitor++) {
                        WebEvent event = codec.decodeProtobuf(event(site, visitor, seq).toByteArray());
                        IngestedEvent ingested = KafkaEventRecords.ingest(event, clock);
                        String key = KafkaEventRecords.key(event);
                        RecordMetadata metadata = producer.send(
                                new ProducerRecord<>(TOPIC, key, KafkaEventRecords.value(ingested))).get();

                        assertThat(metadata.partition()).as("default partitioner: murmur2(key) mod partitions")
                                .isEqualTo(Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8)))
                                        % PARTITIONS);
                        Integer previous = partitionByKey.putIfAbsent(key, metadata.partition());
                        assertThat(previous == null || previous == metadata.partition())
                                .as("same key, same partition").isTrue();
                        sent.add(ingested);
                    }
                }
            }
        }
        assertThat(partitionByKey.values().stream().distinct().count()).as("keys spread over partitions")
                .isGreaterThan(1);

        // Consume without committing: a restarted consumer of the same group replays everything.
        assertThat(consume(group, sent.size(), false)).hasSize(sent.size());
        List<ConsumerRecord<String, byte[]>> records = consume(group, sent.size(), true);
        assertThat(records).hasSize(sent.size());

        for (ConsumerRecord<String, byte[]> record : records) {
            IngestedEvent decoded = KafkaEventRecords.decode(record.key(), record.value());
            assertThat(record.partition()).isEqualTo(partitionByKey.get(record.key()));
            assertThat(decoded.getReceivedAtMs()).isEqualTo(clock.millis());
        }
        assertThat(records.stream().map(r -> KafkaEventRecords.decode(r.key(), r.value())).toList())
                .containsExactlyInAnyOrderElementsOf(sent);

        // Within a key, partition order = send order.
        Map<String, List<String>> eventIdsByKey = records.stream().collect(Collectors.groupingBy(
                ConsumerRecord::key,
                Collectors.mapping(r -> KafkaEventRecords.decode(r.key(), r.value()).getEvent().getPagePath(),
                        Collectors.toList())));
        assertThat(eventIdsByKey.values()).allSatisfy(paths -> assertThat(paths).containsExactly("/0", "/1", "/2"));

        // Committed group offsets equal the log end offsets: nothing is redelivered to the group.
        Map<TopicPartition, OffsetAndMetadata> committed =
                admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        for (int p = 0; p < PARTITIONS; p++) {
            latest.put(new TopicPartition(TOPIC, p), OffsetSpec.latest());
        }
        var endOffsets = admin.listOffsets(latest).all().get();
        for (var entry : endOffsets.entrySet()) {
            long end = entry.getValue().offset();
            OffsetAndMetadata offset = committed.get(entry.getKey());
            assertThat(offset == null ? 0 : offset.offset()).as("committed offset of %s", entry.getKey())
                    .isEqualTo(end);
        }
        assertThat(consume(group, 0, true)).isEmpty();
    }

    private static List<ConsumerRecord<String, byte[]>> consume(String group, int expected, boolean commit) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(TOPIC));
            Instant deadline = Instant.now().plus(expected == 0 ? Duration.ofSeconds(5) : DEADLINE);
            while (Instant.now().isBefore(deadline) && (expected == 0 || records.size() < expected)) {
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
            }
            if (commit) {
                consumer.commitSync();
            }
        }
        return records;
    }

    private static KafkaProducer<String, byte[]> producer(Map<String, Object> overrides) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.putAll(overrides);
        return new KafkaProducer<>(props);
    }

    private static WebEvent event(int site, int visitor, int seq) {
        return WebEvent.newBuilder()
                .setEventId(uuid(1, site, visitor * 10 + seq))
                .setWebsiteId(uuid(2, site, 0))
                .setVisitorId(uuid(3, site, visitor))
                .setSessionId(uuid(4, site, visitor))
                .setEventType(EventType.PAGE_VIEW)
                .setPagePath("/" + seq)
                .setCountry("UA")
                .setDeviceType(DeviceType.DESKTOP)
                .setTimestampMs(Instant.parse("2026-12-07T11:00:00Z").toEpochMilli() + seq)
                .build();
    }

    private static String uuid(int kind, int site, int n) {
        return String.format("%08x-0000-4000-8000-%04x%08x", kind, site, n);
    }

    private static ExecResult runInitScript(Map<String, String> env) throws Exception {
        List<String> command = new ArrayList<>(List.of("env", "KAFKA_BOOTSTRAP_SERVERS=" + INTERNAL_BOOTSTRAP));
        env.forEach((k, v) -> command.add(k + "=" + v));
        command.addAll(List.of("bash", SCRIPT));
        return KAFKA.execInContainer(command.toArray(String[]::new));
    }

    private static Path repoRoot() {
        return Path.of(System.getProperty("webanalytics.repoRoot", "..")).toAbsolutePath().normalize();
    }
}
