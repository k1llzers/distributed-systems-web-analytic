package com.example.webanalytics.analytics

import com.clickhouse.jdbc.ClickHouseDataSource
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import java.sql.Connection
import java.util.Properties

class AnalyticsStorageException(cause: Throwable) : RuntimeException(cause)

// Deliberately not a Spring DataSource bean: Boot still owns the primary PG datasource,
// JdbcTemplate, Flyway and SQL initialization. This lazy reader never creates tables.
@Component
class ClickHouseReader(
    @Value("\${webanalytics.clickhouse.url}") url: String,
    @Value("\${webanalytics.clickhouse.user}") user: String,
    @Value("\${webanalytics.clickhouse.password}") password: String,
    @param:Value("\${webanalytics.clickhouse.query-timeout-ms}") val timeoutMs: Int
) {
    init { require(timeoutMs in 1..10000) { "ClickHouse query timeout must be 1..10000 ms" } }

    val properties = Properties().apply {
        setProperty("user", user)
        setProperty("password", password)
        setProperty("connection_timeout", "2000")
        setProperty("socket_timeout", "15000")
        setProperty("retry", "0")
        // jdbc-v2 0.11.3 parses this setting as Integer, even though the server accepts
        // fractions. Round up to JDBC's whole seconds, never above the normative 10s cap.
        setProperty("clickhouse_setting_max_execution_time", ((timeoutMs + 999) / 1000).toString())
        setProperty("clickhouse_setting_timeout_overflow_mode", "throw")
        setProperty("clickhouse_setting_skip_unavailable_shards", "0")
        setProperty("clickhouse_setting_group_by_overflow_mode", "throw")
        setProperty("clickhouse_setting_max_rows_to_group_by", "100000")
        // 31 days can overlap 745 UTC hourly buckets; countries have at most 676 codes.
        setProperty("clickhouse_setting_max_result_rows", "1000")
        setProperty("clickhouse_setting_result_overflow_mode", "throw")
    }
    private val dataSource = ClickHouseDataSource(url, properties)
    fun connection(): Connection = dataSource.connection
}
