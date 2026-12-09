package com.example.webanalytics.analytics

import org.junit.jupiter.api.Test
import org.mockito.Mockito.*
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest
import org.springframework.context.annotation.Import
import org.springframework.dao.*
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.*
import java.time.Instant
import java.util.UUID

@WebMvcTest(AnalyticsController::class)
@Import(WebsiteConfiguration::class)
class AnalyticsHttpTest {
    @Autowired lateinit var mvc: MockMvc
    @MockitoBean lateinit var websites: WebsiteRepository
    @MockitoBean lateinit var analytics: AnalyticsRepository
    private val id = UUID.fromString("aabbccdd-1111-4111-8111-111111111111")
    private val window = AnalyticsWindow(id, Instant.parse("2026-12-01T10:00:00Z"), Instant.parse("2026-12-01T11:00:00Z"))
    private fun request(endpoint: String, site: String = id.toString()) = get("/api/v1/analytics/$site/$endpoint")
        .param("from", window.from.toString()).param("to", window.to.toString())

    @Test fun `all endpoints return exact DTO shapes defaults order and 64 bit counts after PG lookup`() {
        `when`(analytics.summary(window)).thenReturn(Summary(5000000000, 4000000000, 3000000000, 3000000001, 2000000000))
        `when`(analytics.topPages(window, 10)).thenReturn(listOf(TopPage("/a", 5000000000), TopPage("/b", 5000000000)))
        `when`(analytics.traffic(window, Granularity.HOUR)).thenReturn(listOf(TrafficBucket(window.from, 4000000000, 3000000000)))
        `when`(analytics.countries(window)).thenReturn(listOf(CountryViews("UA", 5000000000)))
        mvc.perform(request("summary", id.toString().uppercase())).andExpect(status().isOk)
            .andExpect(content().json("""{"totalEvents":5000000000,"pageViews":4000000000,"uniqueVisitors":3000000000,"sessions":3000000001,"purchaseEvents":2000000000}""", true))
        mvc.perform(request("top-pages")).andExpect(status().isOk)
            .andExpect(content().json("""{"items":[{"pagePath":"/a","views":5000000000},{"pagePath":"/b","views":5000000000}]}""", true))
        mvc.perform(request("traffic")).andExpect(status().isOk)
            .andExpect(content().json("""{"items":[{"bucketStart":"2026-12-01T10:00:00Z","pageViews":4000000000,"uniqueVisitors":3000000000}]}""", true))
        mvc.perform(request("countries")).andExpect(status().isOk)
            .andExpect(content().json("""{"items":[{"country":"UA","views":5000000000}]}""", true))
        val order = inOrder(websites, analytics)
        order.verify(websites).find(id); order.verify(analytics).summary(window)
        order.verify(websites).find(id); order.verify(analytics).topPages(window, 10)
        order.verify(websites).find(id); order.verify(analytics).traffic(window, Granularity.HOUR)
        order.verify(websites).find(id); order.verify(analytics).countries(window)
    }

    @Test fun `validation stops before either storage and always has named details`() {
        listOf(
            get("/api/v1/analytics/$id/summary"), request("summary", "1-1-1-1-1"),
            request("summary").param("from", "bad"),
            request("top-pages").param("limit", "101"), request("traffic").param("granularity", "week")
        ).forEach {
            mvc.perform(it).andExpect(status().isBadRequest).andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Request validation failed")).andExpect(jsonPath("$.details[0].field").isString)
        }
        verifyNoInteractions(websites, analytics)
    }

    @Test fun `unknown sites and PG failures never query ClickHouse for any endpoint`() {
        listOf("summary", "top-pages", "traffic", "countries").forEach { endpoint ->
            doThrow(WebsiteNotFoundException()).`when`(websites).find(id)
            mvc.perform(request(endpoint)).andExpect(status().isNotFound).andExpect(jsonPath("$.code").value("WEBSITE_NOT_FOUND"))
            doThrow(DataAccessResourceFailureException("secret SQL")).`when`(websites).find(id)
            mvc.perform(request(endpoint)).andExpect(status().isServiceUnavailable)
                .andExpect(content().json("""{"code":"STORAGE_UNAVAILABLE","message":"Storage unavailable","details":[]}""", true))
            doThrow(UncategorizedDataAccessExceptionForTest()).`when`(websites).find(id)
            mvc.perform(request(endpoint)).andExpect(status().isServiceUnavailable)
                .andExpect(jsonPath("$.code").value("STORAGE_UNAVAILABLE"))
        }
        verifyNoInteractions(analytics)
    }

    private class UncategorizedDataAccessExceptionForTest : UncategorizedDataAccessException("secret SQL", null)

    @Test fun `ClickHouse failures and timeouts are sanitized 503`() {
        listOf(java.sql.SQLException("secret SQL"), java.sql.SQLTimeoutException("secret password")).forEach {
            doThrow(AnalyticsStorageException(it)).`when`(analytics).summary(window)
            mvc.perform(request("summary")).andExpect(status().isServiceUnavailable)
                .andExpect(content().json("""{"code":"STORAGE_UNAVAILABLE","message":"Storage unavailable","details":[]}""", true))
        }
    }
}
