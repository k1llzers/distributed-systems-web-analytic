package com.example.webanalytics.analytics

import org.assertj.core.api.Assertions.*
import org.junit.jupiter.api.Test
import org.mockito.Mockito.*
import java.sql.*
import java.time.Instant
import java.util.UUID

class AnalyticsRepositoryTest {
    private val reader = mock(ClickHouseReader::class.java)
    private val connection = mock(Connection::class.java)
    private val statement = mock(PreparedStatement::class.java)
    private val rows = mock(ResultSet::class.java)
    private val window = AnalyticsWindow(UUID.randomUUID(), Instant.EPOCH, Instant.EPOCH.plusSeconds(3600))
    private val repository = AnalyticsRepository(reader)

    private fun prepare(sql: String) {
        `when`(reader.connection()).thenReturn(connection)
        `when`(reader.timeoutMs).thenReturn(10000)
        `when`(connection.prepareStatement(sql)).thenReturn(statement)
        `when`(statement.executeQuery()).thenReturn(rows)
    }

    @Test fun `summary uses exact template binds UUID instants keeps Long and closes resources`() {
        prepare(AnalyticsRepository.SUMMARY)
        `when`(rows.next()).thenReturn(true, false)
        listOf("total_events", "page_views", "unique_visitors", "sessions", "purchase_events").forEach {
            `when`(rows.getLong(it)).thenReturn(5000000000)
        }
        assertThat(repository.summary(window)).isEqualTo(Summary(5000000000, 5000000000, 5000000000, 5000000000, 5000000000))
        verify(statement).setObject(1, window.websiteId)
        verify(statement).setObject(2, window.from)
        verify(statement).setObject(3, window.to)
        verify(statement).setQueryTimeout(10)
        verify(rows).close(); verify(statement).close(); verify(connection).close()
        assertThat(AnalyticsRepository.SUMMARY).contains("uniqExact(tuple(visitor_id, session_id))", "event_time >= ? AND event_time < ?")
            .doesNotContain("count(*)", window.websiteId.toString())
    }

    @Test fun `top pages binds limit and preserves SQL order`() {
        prepare(AnalyticsRepository.TOP_PAGES)
        `when`(rows.next()).thenReturn(true, true, false)
        `when`(rows.getString("page_path")).thenReturn("/a", "/b")
        `when`(rows.getLong("views")).thenReturn(5000000000)
        assertThat(repository.topPages(window, 100)).containsExactly(TopPage("/a", 5000000000), TopPage("/b", 5000000000))
        verify(statement).setInt(4, 100)
        assertThat(AnalyticsRepository.TOP_PAGES).endsWith("ORDER BY views DESC, page_path ASC LIMIT ?")
        assertThat(AnalyticsRepository.COUNTRIES).endsWith("ORDER BY views DESC, country ASC")
        Granularity.entries.forEach {
            assertThat(AnalyticsRepository.trafficSql(it)).contains(it.expression, "uniqExact(visitor_id)").endsWith("ORDER BY bucket_start ASC")
        }
    }

    @Test fun `late result error never returns partial list and closes resources`() {
        prepare(AnalyticsRepository.COUNTRIES)
        `when`(rows.next()).thenReturn(true).thenThrow(SQLTimeoutException("secret SQL"))
        `when`(rows.getString("country")).thenReturn("UA")
        assertThatThrownBy { repository.countries(window) }.isInstanceOf(AnalyticsStorageException::class.java)
        verify(rows).close(); verify(statement).close(); verify(connection).close()
    }

    @Test fun `reader enforces bounded settings without exporting a second Spring datasource`() {
        val configured = ClickHouseReader("jdbc:clickhouse://localhost:8123/analytics", "analytics_reader", "test", 10000)
        val properties = configured.properties
        mapOf("socket_timeout" to "15000", "connection_timeout" to "2000", "retry" to "0",
            "clickhouse_setting_skip_unavailable_shards" to "0", "clickhouse_setting_max_execution_time" to "10",
            "clickhouse_setting_result_overflow_mode" to "throw", "clickhouse_setting_group_by_overflow_mode" to "throw",
            "clickhouse_setting_max_result_rows" to "1000").forEach { (key, value) ->
            assertThat(properties.getProperty(key)).isEqualTo(value)
        }
        listOf(0, -1, 10001).forEach {
            assertThatThrownBy { ClickHouseReader("jdbc:clickhouse://localhost:8123/analytics", "reader", "test", it) }
                .isInstanceOf(IllegalArgumentException::class.java)
        }
    }
}
