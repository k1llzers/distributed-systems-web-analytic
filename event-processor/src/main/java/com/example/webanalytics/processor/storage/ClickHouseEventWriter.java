package com.example.webanalytics.processor.storage;

import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import com.example.webanalytics.processor.config.ProcessorProperties;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.springframework.stereotype.Component;

/**
 * One poll batch → one synchronous JDBC batch INSERT into the Distributed table {@code analytics.events}
 * with the explicit column list of the integration contract. The ClickHouse JDBC driver (jdbc-v2) sends
 * an {@code executeBatch()} of a VALUES insert as a single INSERT statement.
 *
 * <p>Server settings {@code async_insert=0}, {@code distributed_foreground_insert=1},
 * {@code skip_unavailable_shards=0} are connection properties (application.yaml), so a successful
 * response means every target shard stored its rows. The table is never created here.
 */
@Component
public class ClickHouseEventWriter implements EventRowWriter {

    static final String COLUMNS = "website_id, event_id, visitor_id, session_id, event_type, page_path, "
            + "country, device_type, event_time, received_at";
    private static final Pattern TABLE_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?");

    private final DataSource dataSource;
    private final String insertSql;
    private final int timeoutSeconds;

    public ClickHouseEventWriter(DataSource dataSource, ProcessorProperties properties) {
        String table = properties.clickhouse().table();
        if (!TABLE_NAME.matcher(table).matches()) {
            throw new IllegalArgumentException("Invalid ClickHouse table name: " + table);
        }
        this.dataSource = dataSource;
        this.insertSql = "INSERT INTO " + table + " (" + COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        this.timeoutSeconds = (int) Math.max(1, properties.clickhouse().insertTimeout().toSeconds());
    }

    @Override
    public void write(List<IngestedEvent> batch) {
        if (batch.isEmpty()) {
            return;
        }
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(insertSql)) {
            statement.setQueryTimeout(timeoutSeconds);
            for (IngestedEvent ingested : batch) {
                bind(statement, ingested);
                statement.addBatch();
            }
            statement.executeBatch();
        } catch (SQLException | RuntimeException e) {
            // Includes timeouts: the INSERT may or may not have been applied → retry the whole batch.
            throw new EventWriteException("Batch INSERT of " + batch.size() + " rows failed", e);
        }
    }

    private static void bind(PreparedStatement statement, IngestedEvent ingested) throws SQLException {
        WebEvent event = ingested.getEvent();
        statement.setObject(1, UUID.fromString(event.getWebsiteId()));
        statement.setObject(2, UUID.fromString(event.getEventId()));
        statement.setObject(3, UUID.fromString(event.getVisitorId()));
        statement.setObject(4, UUID.fromString(event.getSessionId()));
        statement.setString(5, event.getEventType().name());
        statement.setString(6, event.getPagePath());
        statement.setString(7, event.getCountry());
        statement.setString(8, event.getDeviceType().name());
        // Instants are sent as epoch-based values (UTC), never as locale-dependent strings.
        statement.setObject(9, Instant.ofEpochMilli(event.getTimestampMs()));
        statement.setObject(10, Instant.ofEpochMilli(ingested.getReceivedAtMs()));
    }
}
