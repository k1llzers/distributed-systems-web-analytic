package com.example.webanalytics.processor;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.webanalytics.processor.config.KafkaListenerConfiguration;
import com.zaxxer.hikari.HikariDataSource;
import java.net.ServerSocket;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.boot.actuate.health.HealthEndpointGroups;
import org.springframework.kafka.listener.CommonDelegatingErrorHandler;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** The application context wires the listener and storage exactly as docs/02 §2 requires (no Docker). */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class ProcessorWiringTest {

    @DynamicPropertySource
    static void nothingReachable(DynamicPropertyRegistry registry) throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        registry.add("spring.kafka.bootstrap-servers", () -> "127.0.0.1:" + closedPort);
        registry.add("spring.datasource.url", () -> "jdbc:clickhouse://127.0.0.1:" + closedPort + "/analytics");
        registry.add("webanalytics.processor.auto-startup", () -> "false");
    }

    @Autowired
    KafkaListenerEndpointRegistry listeners;

    @Autowired
    ConsumerFactory<?, ?> consumerFactory;

    @Autowired
    DataSource dataSource;

    @Autowired
    HealthEndpointGroups healthGroups;

    @Test
    void oneBatchListenerThreadWithBatchAckModeAndSyncCommits() {
        var container = (ConcurrentMessageListenerContainer<?, ?>) listeners.getListenerContainer(
                KafkaListenerConfiguration.LISTENER_ID);
        assertThat(container).isNotNull();
        assertThat(container.isRunning()).isFalse();
        assertThat(container.getConcurrency()).isEqualTo(1);
        assertThat(container.getGroupId()).isEqualTo("web-event-processors-v1");
        assertThat(container.getContainerProperties().getTopics()).containsExactly("web-events.v1");
        assertThat(container.getContainerProperties().getAckMode()).isEqualTo(AckMode.BATCH);
        assertThat(container.getContainerProperties().isSyncCommits()).isTrue();
        assertThat(container.getContainerProperties().getPollTimeout()).isEqualTo(1000);
        assertThat(container.getContainerProperties().getShutdownTimeout()).isEqualTo(50_000);
        assertThat(container.getCommonErrorHandler()).isInstanceOf(CommonDelegatingErrorHandler.class);
    }

    @Test
    void readinessNeedsClickHouseAndAConsumingListenerLivenessNeither() {
        var readiness = healthGroups.get("readiness");
        assertThat(readiness.isMember("db")).isTrue();
        assertThat(readiness.isMember("eventListener")).isTrue();
        var liveness = healthGroups.get("liveness");
        assertThat(liveness.isMember("db")).isFalse();
        assertThat(liveness.isMember("eventListener")).isFalse();
    }

    @Test
    void consumerSettings() {
        Map<String, Object> config = consumerFactory.getConfigurationProperties();
        assertThat(config)
                .containsEntry("max.poll.records", 1000)
                .containsEntry("enable.auto.commit", false)
                .containsEntry("auto.offset.reset", "earliest")
                .containsEntry("fetch.min.bytes", 1)
                .containsEntry("fetch.max.wait.ms", 500)
                .containsEntry("max.poll.interval.ms", "300000")
                .containsEntry("group.id", "web-event-processors-v1");
    }

    @Test
    void clickHouseConnectionSettings() {
        HikariDataSource hikari = (HikariDataSource) dataSource;
        assertThat(hikari.getDriverClassName()).isEqualTo("com.clickhouse.jdbc.Driver");
        assertThat(hikari.getMaximumPoolSize()).isEqualTo(2);
        assertThat(hikari.getDataSourceProperties())
                .containsEntry("clickhouse_setting_async_insert", "0")
                .containsEntry("clickhouse_setting_distributed_foreground_insert", "1")
                .containsEntry("clickhouse_setting_skip_unavailable_shards", "0")
                .containsEntry("socket_timeout", "30000")
                .containsEntry("retry", "0");
    }
}
