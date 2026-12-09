package com.example.webanalytics.analytics

import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.Mockito.*
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest
import org.springframework.context.annotation.Import
import org.springframework.dao.*
import org.springframework.http.MediaType
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.*
import java.time.Instant
import java.util.UUID

@WebMvcTest(WebsiteController::class)
@Import(WebsiteConfiguration::class)
class WebsiteHttpTest {
    private fun <T> anyValue(): T = org.mockito.ArgumentMatchers.any<T>()
    @Autowired lateinit var mvc: MockMvc
    @MockitoBean lateinit var repository: WebsiteRepository
    private val id = UUID.fromString("aabbccdd-1111-4111-8111-111111111111")
    private val website = Website(id, "Demo", "example.com", Instant.parse("2026-12-07T12:00:00.123Z"))

    @BeforeEach
    fun setup() {
        doAnswer { it.getArgument<Website>(0) }.`when`(repository).insert(anyValue())
    }

    @Test
    fun `POST returns normalized metadata canonical UUID UTC milliseconds and relative Location`() {
        val result = mvc.perform(post("/api/v1/websites").contentType(MediaType.APPLICATION_JSON)
            .content("""{"name":" Demo ","domain":" EXAMPLE.COM "}"""))
            .andExpect(status().isCreated)
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
            .andExpect(jsonPath("$.name").value("Demo")).andExpect(jsonPath("$.domain").value("example.com"))
            .andExpect(jsonPath("$.websiteId").value(org.hamcrest.Matchers.matchesPattern("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")))
            .andExpect(jsonPath("$.createdAt").value(org.hamcrest.Matchers.matchesPattern(".*T[0-9:]+(\\.[0-9]{1,3})?Z")))
            .andReturn()
        val json = com.fasterxml.jackson.databind.ObjectMapper().readTree(result.response.contentAsString)
        org.assertj.core.api.Assertions.assertThat(result.response.getHeader("Location"))
            .isEqualTo("/api/v1/websites/" + json["websiteId"].asText())
    }

    @Test
    fun `GET accepts uppercase UUID and returns canonical object`() {
        `when`(repository.find(id)).thenReturn(website)
        mvc.perform(get("/api/v1/websites/" + id.toString().uppercase()))
            .andExpect(status().isOk).andExpect(jsonPath("$.websiteId").value(id.toString()))
            .andExpect(jsonPath("$.createdAt").value("2026-12-07T12:00:00.123Z"))
            .andExpect(jsonPath("$.name").value("Demo")).andExpect(jsonPath("$.domain").value("example.com"))
    }

    @Test
    fun `validation errors do not reach persistence or echo input`() {
        listOf(
            """{"name":"","domain":"https://secret.example"}""",
            """{"name":true,"domain":123}""", "{}", "[]",
            """{"name":"Demo","domain":"example.com","unknown":"secret"}"""
        ).forEach {
            mvc.perform(post("/api/v1/websites").contentType(MediaType.APPLICATION_JSON).content(it))
                .andExpect(status().isBadRequest).andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Request validation failed"))
                .andExpect(jsonPath("$.details").isArray)
                .andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("secret"))))
        }
        mvc.perform(get("/api/v1/websites/1-1-1-1-1")).andExpect(status().isBadRequest)
            .andExpect(jsonPath("$.details[0].field").value("websiteId"))
        verifyNoInteractions(repository)
    }

    @Test
    fun `malformed JSON duplicate keys trailing content and missing body use JSON envelope`() {
        listOf("{", "", """{"name":"a","name":"b","domain":"example.com"}""",
            """{"name":"Demo","domain":"example.com"} {}""").forEach {
            mvc.perform(post("/api/v1/websites").contentType(MediaType.APPLICATION_JSON).content(it))
                .andExpect(status().isBadRequest).andExpect(jsonPath("$.code").value("MALFORMED_BODY"))
                .andExpect(jsonPath("$.details").isArray)
        }
        verifyNoInteractions(repository)
    }

    @Test
    fun `missing duplicate and storage errors are sanitized`() {
        doThrow(WebsiteNotFoundException()).`when`(repository).find(id)
        mvc.perform(get("/api/v1/websites/$id")).andExpect(status().isNotFound)
            .andExpect(jsonPath("$.code").value("WEBSITE_NOT_FOUND"))
        doThrow(WebsiteAlreadyExistsException()).`when`(repository).insert(anyValue())
        mvc.perform(post("/api/v1/websites").contentType(MediaType.APPLICATION_JSON)
            .content("""{"name":"Demo","domain":"example.com"}"""))
            .andExpect(status().isConflict).andExpect(jsonPath("$.code").value("WEBSITE_ALREADY_EXISTS"))
        listOf(
            DataAccessResourceFailureException("secret SQL"),
            QueryTimeoutException("secret SQL"), TransientDataAccessResourceException("secret SQL")
        ).forEach {
            doThrow(it).`when`(repository).find(id)
            mvc.perform(get("/api/v1/websites/$id")).andExpect(status().isServiceUnavailable)
                .andExpect(content().json("""{"code":"STORAGE_UNAVAILABLE","message":"Storage unavailable","details":[]}"""))
        }
        doThrow(IllegalStateException("secret SQL")).`when`(repository).find(id)
        mvc.perform(get("/api/v1/websites/$id")).andExpect(status().isInternalServerError)
            .andExpect(content().json("""{"code":"INTERNAL_ERROR","message":"Internal server error","details":[]}"""))
    }

    @Test
    fun `framework errors retain status and JSON format`() {
        mvc.perform(post("/api/v1/websites").contentType(MediaType.TEXT_PLAIN).content("secret"))
            .andExpect(status().isUnsupportedMediaType).andExpect(jsonPath("$.code").value("UNSUPPORTED_MEDIA_TYPE"))
        mvc.perform(put("/api/v1/websites")).andExpect(status().isMethodNotAllowed)
            .andExpect(jsonPath("$.details").isArray)
        mvc.perform(get("/missing")).andExpect(status().isNotFound).andExpect(jsonPath("$.details").isArray)
    }
}
