package com.example.webanalytics.analytics

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import org.assertj.core.api.Assertions.assertThat
import org.awaitility.Awaitility.await
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.*
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import java.net.URI
import java.net.http.*
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.*

class WebsitePostgresContainer : PostgreSQLContainer<WebsitePostgresContainer>("postgres:17.12-alpine")

@Tag("integration")
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class WebsitePostgresIT {
    @LocalServerPort var port: Int = 0
    @Autowired lateinit var jdbc: JdbcTemplate
    @Autowired lateinit var flyway: Flyway
    @Autowired lateinit var mapper: ObjectMapper
    private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()

    companion object {
        @Container
        @JvmField
        val postgres = WebsitePostgresContainer().withDatabaseName("webanalytics")
            .withUsername("webanalytics").withPassword("test-only-password")

        @JvmStatic
        @DynamicPropertySource
        fun database(registry: DynamicPropertyRegistry) {
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
        }
    }

    private fun request(path: String, body: String? = null): HttpResponse<String> {
        val builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:$port$path"))
            .timeout(Duration.ofSeconds(12))
        if (body == null) builder.GET() else builder.header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString())
    }

    private fun create(domain: String) = request("/api/v1/websites", mapper.writeValueAsString(
        mapOf("name" to " Demo ", "domain" to domain)
    ))

    @Test
    fun `T01 real migration register get UUID UTC and persistence`() {
        flyway.validate()
        assertThat(flyway.migrate().migrationsExecuted).isZero()
        assertThat(flyway.info().current().version.version).isEqualTo("1")
        assertThat(jdbc.queryForObject("SHOW timezone", String::class.java)).isEqualTo("UTC")
        assertThat(jdbc.queryForObject("SHOW statement_timeout", String::class.java)).isEqualTo("3s")
        val before = Instant.now().minusMillis(1)
        val response = create(" T01.EXAMPLE.COM ")
        val after = Instant.now()
        assertThat(response.statusCode()).isEqualTo(201)
        val website = mapper.readTree(response.body())
        val id = website["websiteId"].asText()
        assertThat(UUID.fromString(id).toString()).isEqualTo(id)
        assertThat(response.headers().firstValue("Location").orElseThrow()).isEqualTo("/api/v1/websites/$id")
        assertThat(website["name"].asText()).isEqualTo("Demo")
        assertThat(website["domain"].asText()).isEqualTo("t01.example.com")
        assertThat(website["createdAt"].asText()).matches(".*T[0-9:]+(\\.[0-9]{1,3})?Z")
        assertThat(Instant.parse(website["createdAt"].asText())).isBetween(before, after)
        val get = request("/api/v1/websites/" + id.uppercase())
        assertThat(get.statusCode()).isEqualTo(200)
        assertThat(mapper.readTree(get.body())).isEqualTo(website)
        assertThat(jdbc.queryForObject("SELECT count(*) FROM websites WHERE website_id = ?",
            Long::class.java, UUID.fromString(id))).isEqualTo(1L)
        assertError(request("/api/v1/websites/" + UUID.randomUUID()), 404, "WEBSITE_NOT_FOUND")
        assertError(create("t01.example.com"), 409, "WEBSITE_ALREADY_EXISTS")
    }

    @Test
    fun `domain constraint independently rejects duplicate direct SQL with SQLSTATE 23505`() {
        assertThat(create("constraint.example.com").statusCode()).isEqualTo(201)
        val error = org.junit.jupiter.api.Assertions.assertThrows(org.springframework.dao.DuplicateKeyException::class.java) {
            jdbc.update("INSERT INTO websites (website_id, name, domain, created_at) VALUES (?, ?, ?, ?)",
                UUID.randomUUID(), "Direct SQL", "constraint.example.com", java.time.OffsetDateTime.now())
        }
        val sqlError = generateSequence<Throwable>(error) { it.cause }.filterIsInstance<java.sql.SQLException>().first()
        assertThat(sqlError.sqlState).isEqualTo("23505")
        assertThat(jdbc.queryForObject("SELECT count(*) FROM websites WHERE domain = ?",
            Long::class.java, "constraint.example.com")).isEqualTo(1L)
    }

    @Test
    fun `T02 concurrent normalized domains yield one 201 other 409 and one row`() {
        val workers = 12
        val pool = Executors.newFixedThreadPool(workers)
        val ready = CountDownLatch(workers)
        val release = CountDownLatch(1)
        try {
            val futures = (0 until workers).map { index ->
                pool.submit(Callable {
                    ready.countDown()
                    check(release.await(5, TimeUnit.SECONDS))
                    create(if (index % 2 == 0) " RACE.EXAMPLE.COM " else "race.example.com")
                })
            }
            check(ready.await(5, TimeUnit.SECONDS))
            release.countDown()
            val responses = futures.map { it.get(20, TimeUnit.SECONDS) }
            assertThat(responses.count { it.statusCode() == 201 }).isEqualTo(1)
            assertThat(responses.count { it.statusCode() == 409 }).isEqualTo(workers - 1)
            responses.filter { it.statusCode() != 201 }.forEach { assertError(it, 409, "WEBSITE_ALREADY_EXISTS") }
            val id = mapper.readTree(responses.single { it.statusCode() == 201 }.body())["websiteId"].asText()
            assertThat(jdbc.queryForObject("SELECT count(*) FROM websites WHERE domain = ?",
                Long::class.java, "race.example.com")).isEqualTo(1L)
            assertThat(jdbc.queryForObject("SELECT website_id FROM websites WHERE domain = ?",
                UUID::class.java, "race.example.com").toString()).isEqualTo(id)
        } finally {
            release.countDown()
            pool.shutdownNow()
            check(pool.awaitTermination(5, TimeUnit.SECONDS))
        }
    }

    @Test
    fun `T10 PostgreSQL outage after migrated startup returns 503 and recovers`() {
        val created = create("outage.example.com")
        assertThat(created.statusCode()).isEqualTo(201)
        val path = created.headers().firstValue("Location").orElseThrow()
        assertThat(request("/actuator/health/readiness").statusCode()).isEqualTo(200)
        postgres.dockerClient.pauseContainerCmd(postgres.containerId).exec()
        try {
            val start = System.nanoTime()
            assertError(request(path), 503, "STORAGE_UNAVAILABLE")
            assertError(create("during-outage.example.com"), 503, "STORAGE_UNAVAILABLE")
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(20))
            assertThat(request("/actuator/health/readiness").statusCode()).isEqualTo(503)
            assertThat(request("/actuator/health/liveness").statusCode()).isEqualTo(200)
        } finally {
            postgres.dockerClient.unpauseContainerCmd(postgres.containerId).exec()
        }
        await().atMost(Duration.ofSeconds(30)).untilAsserted {
            assertThat(request("/actuator/health/readiness").statusCode()).isEqualTo(200)
            assertThat(request(path).statusCode()).isEqualTo(200)
        }
    }

    private fun assertError(response: HttpResponse<String>, status: Int, code: String) {
        assertThat(response.statusCode()).isEqualTo(status)
        assertThat(response.headers().firstValue("Content-Type").orElseThrow()).startsWith("application/json")
        val error: JsonNode = mapper.readTree(response.body())
        assertThat(error["code"].asText()).isEqualTo(code)
        assertThat(error["message"].asText()).isNotBlank()
        assertThat(error["details"].isArray).isTrue()
        assertThat(error.fieldNames().asSequence().toSet()).containsExactlyInAnyOrder("code", "message", "details")
        assertThat(response.body()).doesNotContain("SELECT ", "INSERT ", "password", "org.postgresql", "stackTrace")
    }
}
