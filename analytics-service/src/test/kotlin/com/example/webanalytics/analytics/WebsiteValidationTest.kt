package com.example.webanalytics.analytics

import com.fasterxml.jackson.databind.ObjectMapper
import org.assertj.core.api.Assertions.*
import org.junit.jupiter.api.Test

class WebsiteValidationTest {
    private val mapper = ObjectMapper()
    private fun input(name: Any? = "Demo", domain: Any? = "example.com") =
        mapper.valueToTree<com.fasterxml.jackson.databind.JsonNode>(mapOf("name" to name, "domain" to domain))

    @Test
    fun `normalizes trim and ASCII case independently of default locale`() {
        val before = java.util.Locale.getDefault()
        try {
            java.util.Locale.setDefault(java.util.Locale.forLanguageTag("tr-TR"))
            assertThat(WebsiteValidation.create(input(" Demo ", " I.EXAMPLE ")))
                .isEqualTo(NewWebsite("Demo", "i.example"))
        } finally {
            java.util.Locale.setDefault(before)
        }
    }

    @Test
    fun `accepts exact name hostname and DNS label boundaries`() {
        val domain = listOf("a".repeat(63), "b".repeat(63), "c".repeat(63), "d".repeat(61)).joinToString(".")
        assertThat(domain).hasSize(253)
        assertThat(WebsiteValidation.create(input("x".repeat(120), domain)).domain).isEqualTo(domain)
        assertThat(WebsiteValidation.create(input("😀".repeat(120), "a")).name).isEqualTo("😀".repeat(120))
        assertThat(WebsiteValidation.create(input("x", "xn--bcher-kva.example")).domain).startsWith("xn--")
    }

    @Test
    fun `rejects invalid hostnames without network lookups`() {
        val invalid = listOf(
            "", " ", "https://example.com", "example.com:80", "example.com/path",
            "example.com?q=1", "example.com#x", "127.0.0.1", "001.002.003.004", "::1", "[::1]",
            "a..com", ".example.com", "example.com.", "-a.com", "a-.com", "a_b.com",
            "bücher.example", "K.example", "a b.com", "a\n.com", "a".repeat(64) + ".com",
            listOf("a".repeat(63), "b".repeat(63), "c".repeat(63), "d".repeat(62)).joinToString(".")
        )
        invalid.forEach { domain ->
            assertThatThrownBy { WebsiteValidation.create(input(domain = domain)) }
                .isInstanceOf(RequestValidationException::class.java)
        }
    }

    @Test
    fun `rejects absent null non-string empty and oversized names or domains`() {
        listOf(null, 42, true, "", "  ", "x".repeat(121), "a\u0000b", "\uD800").forEach {
            assertThatThrownBy { WebsiteValidation.create(input(name = it)) }
                .isInstanceOf(RequestValidationException::class.java)
        }
        listOf(null, 42, true).forEach {
            assertThatThrownBy { WebsiteValidation.create(input(domain = it)) }
                .isInstanceOf(RequestValidationException::class.java)
        }
        listOf("{}", "[]", "null", """{"name":"Demo","domain":"example.com","extra":true}""").forEach {
            assertThatThrownBy { WebsiteValidation.create(mapper.readTree(it)) }
                .isInstanceOf(RequestValidationException::class.java)
        }
    }

    @Test
    fun `requires full UUID notation and canonicalizes uppercase`() {
        val id = "AABBCCDD-1111-4111-8111-111111111111"
        assertThat(WebsiteValidation.websiteId(id).toString()).isEqualTo(id.lowercase())
        listOf("1-1-1-1-1", "bad", "aabbccdd111141118111111111111111").forEach {
            assertThatThrownBy { WebsiteValidation.websiteId(it) }.isInstanceOf(RequestValidationException::class.java)
        }
    }
}
