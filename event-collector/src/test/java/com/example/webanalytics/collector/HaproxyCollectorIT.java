package com.example.webanalytics.collector;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

/**
 * R07 — T17/T18 with the real pieces: the pinned HAProxy OSS image running {@code infra/haproxy/haproxy.cfg},
 * two Collector containers built from {@code infra/docker/app.Dockerfile}, the pinned Kafka image. Every request
 * goes through HAProxy's published port; routing is read from HAProxy's own access log (a {@code ?probe=} marker
 * in the request line identifies each request) and per-server state from its Prometheus endpoint.
 *
 * <p>Tests run in order and share the topology: HAProxy starts before any Collector exists.
 */
@Tag("integration")
@TestMethodOrder(MethodOrderer.MethodName.class)
class HaproxyCollectorIT {

    private static final Path REPO = Path.of(System.getProperty("webanalytics.repoRoot", "..")).toAbsolutePath().normalize();
    private static final String TOPIC = "web-events.v1";
    private static final Duration CONVERGENCE = Duration.ofSeconds(30); // docs/04: bounded polling, 30 s locally
    private static final Pattern ACCESS_LOG = Pattern.compile(
            "ingest collectors/(\\S+) \\S+ (\\d{3}) .*\"POST /api/v1/events\\?probe=(\\S+) HTTP");

    static final Network NETWORK = Network.newNetwork();
    static final KafkaContainer KAFKA = new KafkaContainer(System.getProperty("webanalytics.kafkaImage", "apache/kafka:3.9.2"))
            .withNetwork(NETWORK)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092")
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .withCopyFileToContainer(MountableFile.forHostPath(REPO.resolve("infra/kafka/create-topic.sh")),
                    "/opt/webanalytics/create-topic.sh");
    static final GenericContainer<?> HAPROXY = new GenericContainer<>(
            System.getProperty("webanalytics.haproxyImage", "haproxy:3.2.28-alpine"))
            .withNetwork(NETWORK)
            .withCopyFileToContainer(MountableFile.forHostPath(REPO.resolve("infra/haproxy/haproxy.cfg")),
                    "/usr/local/etc/haproxy/haproxy.cfg")
            // The official image runs as user "haproxy"; allow it to bind :80 as specified (Compose does the same).
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                    .withSysctls(Map.of("net.ipv4.ip_unprivileged_port_start", "0")))
            .withExposedPorts(80, 8404)
            .waitingFor(Wait.forHttp("/metrics").forPort(8404).forStatusCode(200));
    static final ImageFromDockerfile COLLECTOR_IMAGE = new ImageFromDockerfile("webanalytics-collector-it", true)
            .withFileFromPath("Dockerfile", REPO.resolve("infra/docker/app.Dockerfile"))
            .withFileFromPath("event-collector.jar", REPO.resolve("event-collector/build/libs/event-collector.jar"))
            .withBuildArg("APP_JAR", "event-collector.jar");

    static GenericContainer<?> collector1;
    static GenericContainer<?> collector2;

    private final HttpClient http = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(2))
            .build();

    @BeforeAll
    static void startKafkaAndHaproxyWithoutCollectors() throws Exception {
        assertThat(REPO.resolve("event-collector/build/libs/event-collector.jar"))
                .as("run ./gradlew :event-collector:bootJar (integrationTest depends on it)").exists();
        KAFKA.start();
        ExecResult topic = KAFKA.execInContainer("env", "KAFKA_BOOTSTRAP_SERVERS=localhost:9093", "bash",
                "/opt/webanalytics/create-topic.sh");
        assertThat(topic.getExitCode()).as(topic.getStderr()).isZero();
        HAPROXY.start();
    }

    @AfterAll
    static void stopAll() {
        for (GenericContainer<?> container : new GenericContainer<?>[] {collector1, collector2, HAPROXY, KAFKA}) {
            if (container != null) {
                container.stop();
            }
        }
    }

    // ------------------------------------------------------------------------------------------------ config

    @Test
    void t00_effectiveConfigIsValidAndNeverRetriesPosts() throws Exception {
        ExecResult check = HAPROXY.execInContainer("haproxy", "-c", "-f", "/usr/local/etc/haproxy/haproxy.cfg");
        assertThat(check.getExitCode()).as(check.getStderr()).isZero();
        for (String file : List.of("haproxy.cfg", "haproxy-single.cfg")) {
            String config = Files.readString(REPO.resolve("infra/haproxy").resolve(file));
            assertThat(config).as(file).containsPattern("(?m)^\\s+retries 0$")
                    .doesNotContainPattern("(?m)^\\s+option redispatch")
                    .doesNotContainPattern("(?m)^\\s+retry-on")
                    .containsPattern("(?m)^\\s+balance roundrobin$")
                    .contains("http-check expect status 200");
        }
        assertThat(Files.readString(REPO.resolve("infra/haproxy/haproxy-single.cfg")))
                .as("single topology must not reference a missing host").doesNotContain("collector-2");
    }

    // ------------------------------------------------------------------------------------------------ T18 (a)

    @Test
    void t01_haproxyStartedBeforeAnyCollector_answersWithoutFake202() throws Exception {
        assertThat(HAPROXY.isRunning()).isTrue();
        String probe = probe("no-backend");
        assertThat(post(probe, TestPayloads.event(UUID.randomUUID(), 1))).as("no ready server").isEqualTo(503);
        assertThat(get("/actuator/health")).as("Actuator is not proxied").isEqualTo(404);
        await("access log of " + probe, () -> HAPROXY.getLogs().contains(probe));
        assertThat(HAPROXY.getLogs()).containsPattern("ingest collectors/<NOSRV> \\S+ 503 .*probe=" + probe);
    }

    // ------------------------------------------------------------------------------------------------ T17

    @Test
    void t02_bothCollectorsReady_roundRobinUsesBoth() throws Exception {
        collector1 = collector("collector-1");
        collector2 = collector("collector-2");
        collector1.start();
        collector2.start();
        Instant started = Instant.now();
        await("both servers UP in HAProxy", () -> up("collector-1") && up("collector-2"));
        System.out.printf("[R07 evidence] T17 both collectors ready → both UP in HAProxy after %d ms%n",
                Duration.between(started, Instant.now()).toMillis());

        Map<String, Integer> served = sendAndCount("both", 20);
        System.out.println("[R07 evidence] T17 20 requests, both ready: " + served);
        assertThat(served.get("202@collector-1")).isEqualTo(10);
        assertThat(served.get("202@collector-2")).isEqualTo(10);
        assertThat(acceptedByInstance(collector1)).isPositive();
        assertThat(acceptedByInstance(collector2)).isPositive();
    }

    @Test
    void t03_stoppedCollectorIsRemoved_recreatedOneReturnsWithoutProxyRestart() throws Exception {
        String haproxyId = HAPROXY.getContainerId();
        String oldIp = ip(collector2);

        // Stop collector-2 while traffic flows; in-flight errors during convergence are allowed and counted.
        collector2.stop();
        Instant stopped = Instant.now();
        // Occupy the freed address so the recreated container must get a different IP (proves DNS re-resolution).
        GenericContainer<?> ipPlaceholder = new GenericContainer<>(HAPROXY.getDockerImageName())
                .withNetwork(NETWORK).withCommand("sleep", "600");
        ipPlaceholder.start();
        List<Integer> duringConvergence = new ArrayList<>();
        List<String> convergingProbes = new ArrayList<>();
        int n = 0;
        while (up("collector-2")) {
            assertThat(Duration.between(stopped, Instant.now())).isLessThan(CONVERGENCE);
            String probe = probe("converging-" + n++);
            convergingProbes.add(probe);
            duringConvergence.add(post(probe, TestPayloads.event(UUID.randomUUID(), n)));
            Thread.sleep(100);
        }
        long convergenceMs = Duration.between(stopped, Instant.now()).toMillis();
        await("access logs during convergence", () -> HAPROXY.getLogs().lines()
                .filter(line -> convergingProbes.stream().anyMatch(line::contains)).count() == convergingProbes.size());
        HAPROXY.getLogs().lines().filter(line -> convergingProbes.stream().anyMatch(line::contains))
                .forEach(line -> System.out.println("[R07 evidence] T17 during convergence: "
                        + line.replaceAll("^\\S+ \\[[^]]+\\] ", "")));
        Map<String, Integer> afterStop = sendAndCount("after-stop", 10);
        System.out.printf("[R07 evidence] T17 collector-2 stopped → not UP after %d ms; statuses meanwhile=%s;"
                + " next 10 requests: %s%n", convergenceMs, duringConvergence, afterStop);
        assertThat(afterStop).containsEntry("202@collector-1", 10).hasSize(1);

        // Recreate: a new container with the same DNS name, typically a new IP. HAProxy is not restarted.
        collector2 = collector("collector-2");
        collector2.start();
        Instant recreated = Instant.now();
        await("recreated collector-2 UP in HAProxy", () -> up("collector-2"));
        long recoveryMs = Duration.between(recreated, Instant.now()).toMillis();
        Map<String, Integer> afterRecreate = sendAndCount("after-recreate", 10);
        System.out.printf("[R07 evidence] T17 collector-2 recreated (ip %s → %s) → UP after %d ms, same HAProxy"
                + " container; next 10 requests: %s%n", oldIp, ip(collector2), recoveryMs, afterRecreate);
        ipPlaceholder.stop();
        assertThat(ip(collector2)).as("new address, picked up via DNS").isNotEqualTo(oldIp);
        assertThat(HAPROXY.getContainerId()).isEqualTo(haproxyId);
        assertThat(afterRecreate).containsEntry("202@collector-1", 5).containsEntry("202@collector-2", 5);
    }

    // ------------------------------------------------------------------------------------------------ T18 (b, c)

    @Test
    void t04_allCollectorsNotReady_kafkaDown_noFake202_thenRecovery() throws Exception {
        docker("pause", KAFKA);
        try {
            Instant paused = Instant.now();
            await("both collectors not ready → DOWN in HAProxy", () -> !up("collector-1") && !up("collector-2"));
            long downMs = Duration.between(paused, Instant.now()).toMillis();
            List<Integer> statuses = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                statuses.add(post(probe("kafka-down-" + i), TestPayloads.event(UUID.randomUUID(), i)));
            }
            System.out.printf("[R07 evidence] T18 Kafka paused → both collectors DOWN after %d ms; statuses %s%n",
                    downMs, statuses);
            assertThat(statuses).containsOnly(503);
        } finally {
            docker("unpause", KAFKA);
        }
        await("both UP again", () -> up("collector-1") && up("collector-2"));
        assertThat(sendAndCount("kafka-back", 4)).containsEntry("202@collector-1", 2).containsEntry("202@collector-2", 2);
    }

    @Test
    void t05_backendFailsDuringPost_noRetryToOtherServer_clientRetrySameEventId() throws Exception {
        // Freeze collector-1 after HAProxy considers it UP: requests routed to it are already forwarded.
        WebEvent[] events = new WebEvent[4];
        String[] probes = new String[4];
        UUID site = UUID.randomUUID();
        for (int i = 0; i < 4; i++) {
            events[i] = TestPayloads.event(site, i);
            probes[i] = probe("frozen-" + i);
        }
        docker("pause", collector1);
        List<CompletableFuture<Integer>> responses = new ArrayList<>();
        try {
            for (int i = 0; i < 4; i++) {
                int index = i;
                responses.add(CompletableFuture.supplyAsync(() -> post(probes[index], events[index])));
                Thread.sleep(50); // keep the round-robin order deterministic
            }
            CompletableFuture.allOf(responses.toArray(CompletableFuture[]::new)).join();
        } finally {
            docker("unpause", collector1);
        }

        List<String> routes = new ArrayList<>();
        await("access logs of all 4 requests", () -> accessLog(probes).size() == 4);
        Map<String, String[]> log = accessLog(probes);
        int failedOnFrozen = 0;
        for (int i = 0; i < 4; i++) {
            String[] entry = log.get(probes[i]);
            routes.add(probes[i].replaceAll("-[0-9a-f]{8}$", "") + "→" + entry[0] + ":" + entry[1]
                    + "(client " + responses.get(i).join() + ")");
            if (entry[0].equals("collector-1")) {
                failedOnFrozen++;
                assertThat(responses.get(i).join()).as("no fake 202 from a frozen backend").isIn(502, 503, 504);
            } else {
                assertThat(responses.get(i).join()).isEqualTo(202);
            }
        }
        System.out.println("[R07 evidence] T18 collector-1 frozen during POST: " + routes);
        assertThat(failedOnFrozen).as("round robin sent some requests to the frozen server").isPositive();
        String logs = HAPROXY.getLogs();
        for (String probe : probes) {
            assertThat(Pattern.compile("probe=" + probe + " HTTP").matcher(logs).results().count())
                    .as("exactly one forwarded attempt (retries 0, no redispatch) for %s", probe).isEqualTo(1);
        }

        // Client retries the failed events with the same eventId once collector-1 is usable again.
        await("collector-1 UP again", () -> up("collector-1"));
        List<String> retried = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            if (log.get(probes[i])[0].equals("collector-1")) {
                assertThat(post(probe("retry-" + i), events[i])).isEqualTo(202);
                retried.add(events[i].getEventId());
            }
        }
        // Kafka may hold the event once or twice (the frozen attempt had an unknown outcome), never a different one.
        Map<String, List<IngestedEvent>> copies = recordsByEventId(retried);
        System.out.println("[R07 evidence] T18 Kafka copies per retried eventId: "
                + copies.entrySet().stream().map(e -> e.getKey().substring(0, 8) + "=" + e.getValue().size()).toList());
        for (int i = 0; i < 4; i++) {
            WebEvent expected = events[i];
            if (retried.contains(expected.getEventId())) {
                assertThat(copies.get(expected.getEventId())).hasSizeBetween(1, 2)
                        .allSatisfy(copy -> assertThat(copy.getEvent()).isEqualTo(expected));
            }
        }
    }

    // ------------------------------------------------------------------------------------------------ helpers

    private static GenericContainer<?> collector(String name) {
        return new GenericContainer<>(COLLECTOR_IMAGE)
                .withNetwork(NETWORK)
                .withNetworkAliases(name)
                .withEnv("APP_INSTANCE_ID", name)
                .withEnv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
                .withExposedPorts(8080)
                .waitingFor(Wait.forHttp("/actuator/health/readiness").forPort(8080).forStatusCode(200)
                        .withStartupTimeout(Duration.ofMinutes(2)));
    }

    private int post(String probe, WebEvent event) {
        HttpRequest request = HttpRequest.newBuilder(haproxy("/api/v1/events?probe=" + probe))
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", TestPayloads.JSON)
                .POST(HttpRequest.BodyPublishers.ofByteArray(TestPayloads.json(event)))
                .build();
        try {
            return http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        } catch (Exception e) {
            return -1; // network error: outcome unknown
        }
    }

    private int get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(haproxy(path)).GET().build(), HttpResponse.BodyHandlers.discarding())
                .statusCode();
    }

    /** Sends {@code count} valid events and returns "status@server" counts from HAProxy's access log. */
    private Map<String, Integer> sendAndCount(String label, int count) {
        String[] probes = new String[count];
        UUID site = UUID.randomUUID();
        for (int i = 0; i < count; i++) {
            probes[i] = probe(label + "-" + i);
            post(probes[i], TestPayloads.event(site, i));
        }
        await("access logs of " + label, () -> accessLog(probes).size() == count);
        Map<String, Integer> counts = new java.util.TreeMap<>();
        accessLog(probes).values().forEach(entry -> counts.merge(entry[1] + "@" + entry[0], 1, Integer::sum));
        return counts;
    }

    /** probe → {server, status} for the given probes. */
    private static Map<String, String[]> accessLog(String... probes) {
        List<String> wanted = List.of(probes);
        Map<String, String[]> entries = new java.util.HashMap<>();
        Matcher matcher = ACCESS_LOG.matcher(HAPROXY.getLogs());
        while (matcher.find()) {
            if (wanted.contains(matcher.group(3))) {
                entries.put(matcher.group(3), new String[] {matcher.group(1), matcher.group(2)});
            }
        }
        return entries;
    }

    /** Server state from HAProxy's Prometheus exporter (haproxy_server_status, one-hot by state). */
    private boolean up(String server) {
        try {
            String metrics = http.send(HttpRequest.newBuilder(URI.create("http://" + HAPROXY.getHost() + ":"
                    + HAPROXY.getMappedPort(8404) + "/metrics")).build(), HttpResponse.BodyHandlers.ofString()).body();
            return metrics.lines().anyMatch(line -> line.startsWith("haproxy_server_status{")
                    && line.contains("proxy=\"collectors\"") && line.contains("server=\"" + server + "\"")
                    && line.contains("state=\"UP\"") && line.endsWith(" 1"));
        } catch (Exception e) {
            return false;
        }
    }

    private double acceptedByInstance(GenericContainer<?> collector) throws Exception {
        String metrics = http.send(HttpRequest.newBuilder(URI.create("http://" + collector.getHost() + ":"
                + collector.getMappedPort(8080) + "/actuator/prometheus")).build(),
                HttpResponse.BodyHandlers.ofString()).body();
        return metrics.lines().filter(line -> line.startsWith("collector_events_accepted_total{"))
                .mapToDouble(line -> Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1))).sum();
    }

    private static Map<String, List<IngestedEvent>> recordsByEventId(List<String> eventIds) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        Map<String, List<IngestedEvent>> copies = new java.util.HashMap<>();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(TOPIC));
            Instant deadline = Instant.now().plusSeconds(10);
            while (Instant.now().isBefore(deadline)) {
                for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                    IngestedEvent event = KafkaEventRecords.decode(record.key(), record.value());
                    if (eventIds.contains(event.getEvent().getEventId())) {
                        copies.computeIfAbsent(event.getEvent().getEventId(), id -> new ArrayList<>()).add(event);
                    }
                }
            }
        }
        return copies;
    }

    private static URI haproxy(String path) {
        return URI.create("http://" + HAPROXY.getHost() + ":" + HAPROXY.getMappedPort(80) + path);
    }

    private static String ip(GenericContainer<?> container) {
        return container.getContainerInfo().getNetworkSettings().getNetworks().values().iterator().next().getIpAddress();
    }

    private static String probe(String label) {
        return label + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private static void docker(String action, GenericContainer<?> container) {
        var client = DockerClientFactory.instance().client();
        if (action.equals("pause")) {
            client.pauseContainerCmd(container.getContainerId()).exec();
        } else {
            client.unpauseContainerCmd(container.getContainerId()).exec();
        }
    }

    private static void await(String what, BooleanSupplier condition) {
        Instant deadline = Instant.now().plus(CONVERGENCE);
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
        throw new AssertionError("Not met within " + CONVERGENCE + ": " + what);
    }
}
