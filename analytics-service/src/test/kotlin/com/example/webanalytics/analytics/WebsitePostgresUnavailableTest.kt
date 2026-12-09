package com.example.webanalytics.analytics

import com.zaxxer.hikari.HikariDataSource
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.*
import org.springframework.http.MediaType
import java.net.ServerSocket
import java.time.Duration

// Real Hikari + PostgreSQL driver against an unavailable endpoint; no mock storage or Docker.
// Flyway is disabled ONLY here to allow the HTTP context to start without a database.
@SpringBootTest(properties = ["spring.flyway.enabled=false", "spring.datasource.hikari.initialization-fail-timeout=-1",
    "spring.datasource.hikari.minimum-idle=0"])
@AutoConfigureMockMvc
class WebsitePostgresUnavailableTest {
    @Autowired lateinit var mvc: MockMvc
    @Autowired lateinit var dataSource: HikariDataSource
    @Autowired lateinit var jdbc: JdbcTemplate

    companion object {
        private val port = ServerSocket(0).use { it.localPort }
        @JvmStatic
        @DynamicPropertySource
        fun postgres(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url") { "jdbc:postgresql://127.0.0.1:$port/webanalytics" }
        }
    }

    @Test
    fun `real connection failures give bounded 503 and readiness down while liveness stays up`() {
        val start = System.nanoTime()
        mvc.perform(get("/api/v1/websites/11111111-1111-4111-8111-111111111111"))
            .andExpect(status().isServiceUnavailable)
            .andExpect(content().json("""{"code":"STORAGE_UNAVAILABLE","message":"Storage unavailable","details":[]}"""))
        mvc.perform(post("/api/v1/websites").contentType(MediaType.APPLICATION_JSON)
            .content("""{"name":"Demo","domain":"example.com"}"""))
            .andExpect(status().isServiceUnavailable).andExpect(jsonPath("$.code").value("STORAGE_UNAVAILABLE"))
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(15))
        mvc.perform(get("/actuator/health/readiness")).andExpect(status().isServiceUnavailable)
        mvc.perform(get("/actuator/health/liveness")).andExpect(status().isOk)
        assertThat(dataSource.maximumPoolSize).isEqualTo(10)
        assertThat(dataSource.connectionTimeout).isEqualTo(2000)
        assertThat(dataSource.validationTimeout).isEqualTo(1000)
        assertThat(dataSource.dataSourceProperties.getProperty("connectTimeout")).isEqualTo("2")
        assertThat(dataSource.dataSourceProperties.getProperty("socketTimeout")).isEqualTo("5")
        assertThat(dataSource.dataSourceProperties.getProperty("options"))
            .contains("timezone=UTC", "statement_timeout=3000", "lock_timeout=3000")
        assertThat(jdbc.queryTimeout).isEqualTo(3)
    }
}
