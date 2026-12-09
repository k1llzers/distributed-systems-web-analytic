package com.example.webanalytics.analytics

import org.springframework.web.bind.annotation.*
import java.time.Clock
import java.time.Instant

data class Summary(val totalEvents: Long, val pageViews: Long, val uniqueVisitors: Long, val sessions: Long, val purchaseEvents: Long)
data class Items<T>(val items: List<T>)
data class TopPage(val pagePath: String, val views: Long)
data class TrafficBucket(val bucketStart: Instant, val pageViews: Long, val uniqueVisitors: Long)
data class CountryViews(val country: String, val views: Long)

@RestController
@RequestMapping("/api/v1/analytics/{websiteId}", produces = ["application/json"])
class AnalyticsController(private val websites: WebsiteRepository, private val analytics: AnalyticsRepository, private val clock: Clock) {
    private fun window(id: String, from: String?, to: String?) = AnalyticsValidation.window(id, from, to, clock)
    private fun registered(window: AnalyticsWindow): AnalyticsWindow {
        try {
            websites.find(window.websiteId)
        } catch (error: org.springframework.dao.DataAccessException) {
            throw AnalyticsStorageException(error)
        }
        return window
    }

    @GetMapping("/summary")
    fun summary(@PathVariable websiteId: String, @RequestParam(required = false) from: String?,
                @RequestParam(required = false) to: String?): Summary = analytics.summary(registered(window(websiteId, from, to)))

    @GetMapping("/top-pages")
    fun topPages(@PathVariable websiteId: String, @RequestParam(required = false) from: String?,
                 @RequestParam(required = false) to: String?, @RequestParam(required = false) limit: String?): Items<TopPage> {
        val window = window(websiteId, from, to)
        val count = AnalyticsValidation.limit(limit)
        return Items(analytics.topPages(registered(window), count))
    }

    @GetMapping("/traffic")
    fun traffic(@PathVariable websiteId: String, @RequestParam(required = false) from: String?,
                @RequestParam(required = false) to: String?, @RequestParam(required = false) granularity: String?): Items<TrafficBucket> {
        val window = window(websiteId, from, to)
        val grouping = AnalyticsValidation.granularity(granularity)
        return Items(analytics.traffic(registered(window), grouping))
    }

    @GetMapping("/countries")
    fun countries(@PathVariable websiteId: String, @RequestParam(required = false) from: String?,
                  @RequestParam(required = false) to: String?): Items<CountryViews> = Items(analytics.countries(registered(window(websiteId, from, to))))
}
