package com.example.webanalytics.analytics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Properties;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;

/** S03 only: real production assets and pinned JDBC, without Kafka or Analytics API. */
@Tag("integration")
@Testcontainers
class ClickHouseStorageIT {
    private static final String INIT_PASSWORD = "s03-test-init";
    private static final String SERVICE_PASSWORD = "s03-test-service";
    private static final Path ASSETS = Path.of(System.getProperty("webanalytics.repoRoot"), "infra/clickhouse");
    private static final Network NETWORK = Network.newNetwork();

    // Only this disposable Testcontainers fixture maps a random test port. Compose has no host ports.
    @Container
    static final GenericContainer<?> CH = new GenericContainer<>("clickhouse/clickhouse-server:25.8.33.6")
            .withNetwork(NETWORK).withNetworkAliases("clickhouse-1")
            .withEnv("CLICKHOUSE_USER", "analytics_bootstrap")
            .withEnv("CLICKHOUSE_PASSWORD", INIT_PASSWORD)
            .withEnv("CLICKHOUSE_INIT_PASSWORD", INIT_PASSWORD)
            .withEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
            .withEnv("CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS", "1")
            .withEnv("CLICKHOUSE_INIT_TIMEOUT", "30")
            .withEnv("CLICKHOUSE_CLUSTER_SECRET", "s03-test-cluster")
            .withEnv("CLICKHOUSE_WRITER_USER", "analytics_writer")
            .withEnv("CLICKHOUSE_WRITER_PASSWORD", SERVICE_PASSWORD)
            .withEnv("CLICKHOUSE_READER_USER", "analytics_reader")
            .withEnv("CLICKHOUSE_READER_PASSWORD", SERVICE_PASSWORD)
            .withCopyFileToContainer(MountableFile.forHostPath(ASSETS), "/opt/analytics")
            .withCopyFileToContainer(MountableFile.forHostPath(ASSETS.resolve("single/cluster.xml")),
                    "/etc/clickhouse-server/config.d/analytics-cluster.xml")
            .withCopyFileToContainer(MountableFile.forHostPath(ASSETS.resolve("single/bootstrap.xml")),
                    "/etc/clickhouse-server/users.d/zz-bootstrap.xml")
            .withCopyFileToContainer(MountableFile.forHostPath(ASSETS.resolve("bootstrap.sh")),
                    "/docker-entrypoint-initdb.d/00-access.sh")
            .withExposedPorts(8123)
            .waitingFor(Wait.forHttp("/ping").forPort(8123).forStatusCode(200));

    @BeforeAll
    static void initializeTwice() throws Exception {
        for (int i = 0; i < 2; i++) {
            var result = CH.execInContainer("bash", "/opt/analytics/init.sh");
            assertThat(result.getExitCode()).as(result.getStdout() + result.getStderr()).isZero();
        }
    }

    @Test
    void preparedBatchPreservesEveryColumnAndUtcMillisecondsWithEffectiveSettings() throws Exception {
        UUID site = UUID.randomUUID();
        UUID visitor = UUID.randomUUID();
        UUID session = UUID.randomUUID();
        UUID[] events = {UUID.randomUUID(), UUID.randomUUID()};
        long[] times = {0L, 1796119200123L};
        long received = 1796119200456L;
        String path = "/it's a quoted \\\"path/кошик";
        try (Connection writer = connect("analytics_writer");
             var settings = writer.createStatement();
             var insert = writer.prepareStatement("INSERT INTO analytics.events "
                     + "(website_id, event_id, visitor_id, session_id, event_type, page_path, country, device_type, event_time, received_at) "
                     + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
            try (var rs = settings.executeQuery("SELECT toUInt8(getSetting('async_insert')), "
                    + "toUInt8(getSetting('distributed_foreground_insert')), toUInt8(getSetting('skip_unavailable_shards'))")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isZero();
                assertThat(rs.getInt(2)).isEqualTo(1);
                assertThat(rs.getInt(3)).isZero();
            }
            insert.setQueryTimeout(30);
            for (int i = 0; i < events.length; i++) {
                insert.setObject(1, site);
                insert.setObject(2, events[i]);
                insert.setObject(3, visitor);
                insert.setObject(4, session);
                insert.setString(5, "PAGE_VIEW");
                insert.setString(6, path);
                insert.setString(7, "ZZ");
                insert.setString(8, "UNKNOWN");
                insert.setObject(9, Instant.ofEpochMilli(times[i]));
                insert.setObject(10, Instant.ofEpochMilli(received));
                insert.addBatch();
            }
            assertThat(insert.executeBatch()).hasSize(2);
        }
        // No polling: synchronous ACK must make both rows visible in events_local immediately.
        try (Connection reader = connect("analytics_reader"); var select = reader.prepareStatement("""
                SELECT website_id, event_id, visitor_id, session_id, event_type, page_path, country, device_type,
                       toUnixTimestamp64Milli(event_time), toUnixTimestamp64Milli(received_at), timezoneOf(event_time)
                FROM analytics.events_local WHERE website_id = ? ORDER BY event_time
                """)) {
            select.setObject(1, site);
            try (var rows = select.executeQuery()) {
                for (int i = 0; i < events.length; i++) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getObject(1, UUID.class)).isEqualTo(site);
                    assertThat(rows.getObject(2, UUID.class)).isEqualTo(events[i]);
                    assertThat(rows.getObject(3, UUID.class)).isEqualTo(visitor);
                    assertThat(rows.getObject(4, UUID.class)).isEqualTo(session);
                    assertThat(rows.getString(5)).isEqualTo("PAGE_VIEW");
                    assertThat(rows.getString(6)).isEqualTo(path);
                    assertThat(rows.getString(7)).isEqualTo("ZZ");
                    assertThat(rows.getString(8)).isEqualTo("UNKNOWN");
                    assertThat(rows.getLong(9)).isEqualTo(times[i]);
                    assertThat(rows.getLong(10)).isEqualTo(received);
                    assertThat(rows.getString(11)).isEqualTo("UTC");
                }
                assertThat(rows.next()).isFalse();
            }
        }
    }

    @Test
    void productionSmokeChecksDistributedAccessAndForbiddenPrivileges() throws Exception {
        var result = CH.execInContainer("bash", "/opt/analytics/smoke.sh");
        assertThat(result.getExitCode()).as(result.getStdout() + result.getStderr()).isZero();
        // Bootstrap XML identity cannot be reached from the external JDBC test connection.
        assertThatThrownBy(() -> {
            try (var connection = DriverManager.getConnection(url(), "analytics_bootstrap", INIT_PASSWORD);
                 var statement = connection.createStatement()) {
                statement.executeQuery("SELECT 1").close();
            }
        })
                .isInstanceOf(SQLException.class);
    }

    private static Connection connect(String user) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", user);
        properties.setProperty("password", SERVICE_PASSWORD);
        properties.setProperty("socket_timeout", "30000");
        properties.setProperty("connection_timeout", "5000");
        properties.setProperty("retry", "0");
        properties.setProperty("clickhouse_setting_async_insert", "0");
        properties.setProperty("clickhouse_setting_distributed_foreground_insert", "1");
        properties.setProperty("clickhouse_setting_skip_unavailable_shards", "0");
        return DriverManager.getConnection(url(), properties);
    }

    private static String url() {
        return "jdbc:clickhouse://" + CH.getHost() + ":" + CH.getMappedPort(8123) + "/analytics";
    }
}
