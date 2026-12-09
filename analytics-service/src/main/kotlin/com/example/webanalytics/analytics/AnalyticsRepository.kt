package com.example.webanalytics.analytics

import org.springframework.stereotype.Repository
import java.sql.ResultSet
import java.time.ZoneOffset

@Repository
class AnalyticsRepository(private val reader: ClickHouseReader) {
    companion object {
        const val FILTER = "FROM analytics.events WHERE website_id = ? AND event_time >= ? AND event_time < ?"
        const val SUMMARY = """SELECT uniqExact(event_id) AS total_events,
            uniqExactIf(event_id, event_type = 'PAGE_VIEW') AS page_views,
            uniqExact(visitor_id) AS unique_visitors,
            uniqExact(tuple(visitor_id, session_id)) AS sessions,
            uniqExactIf(event_id, event_type = 'PURCHASE') AS purchase_events """ + FILTER
        const val TOP_PAGES = "SELECT page_path, uniqExact(event_id) AS views " + FILTER +
            " AND event_type = 'PAGE_VIEW' GROUP BY page_path ORDER BY views DESC, page_path ASC LIMIT ?"
        const val COUNTRIES = "SELECT country, uniqExact(event_id) AS views " + FILTER +
            " AND event_type = 'PAGE_VIEW' GROUP BY country ORDER BY views DESC, country ASC"
        fun trafficSql(granularity: Granularity) = "SELECT ${granularity.expression} AS bucket_start, " +
            "uniqExactIf(event_id, event_type = 'PAGE_VIEW') AS page_views, uniqExact(visitor_id) AS unique_visitors " +
            FILTER + " GROUP BY bucket_start ORDER BY bucket_start ASC"
    }

    fun summary(window: AnalyticsWindow): Summary = query(SUMMARY, window) {
        Summary(it.getLong("total_events"), it.getLong("page_views"), it.getLong("unique_visitors"),
            it.getLong("sessions"), it.getLong("purchase_events"))
    }.single()
    fun topPages(window: AnalyticsWindow, limit: Int): List<TopPage> = query(TOP_PAGES, window, limit) {
        TopPage(it.getString("page_path"), it.getLong("views"))
    }
    fun traffic(window: AnalyticsWindow, granularity: Granularity): List<TrafficBucket> = query(trafficSql(granularity), window) {
        TrafficBucket(it.getObject("bucket_start", java.time.LocalDateTime::class.java).toInstant(ZoneOffset.UTC),
            it.getLong("page_views"), it.getLong("unique_visitors"))
    }
    fun countries(window: AnalyticsWindow): List<CountryViews> = query(COUNTRIES, window) {
        CountryViews(it.getString("country"), it.getLong("views"))
    }

    private fun <T> query(sql: String, window: AnalyticsWindow, limit: Int? = null, map: (ResultSet) -> T): List<T> {
        try {
            reader.connection().use { connection ->
                connection.prepareStatement(sql).use { statement ->
                    statement.queryTimeout = (reader.timeoutMs + 999) / 1000
                    statement.setObject(1, window.websiteId)
                    statement.setObject(2, window.from)
                    statement.setObject(3, window.to)
                    if (limit != null) statement.setInt(4, limit)
                    statement.executeQuery().use { rows ->
                        // Fully consume before returning; a late shard/overflow/timeout error cannot
                        // escape after HTTP success has been committed.
                        return buildList { while (rows.next()) add(map(rows)) }
                    }
                }
            }
        } catch (error: java.sql.SQLException) {
            throw AnalyticsStorageException(error)
        } catch (error: RuntimeException) {
            throw AnalyticsStorageException(error)
        }
    }
}
