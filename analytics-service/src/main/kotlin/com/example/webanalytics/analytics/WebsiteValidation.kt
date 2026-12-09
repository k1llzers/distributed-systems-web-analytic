package com.example.webanalytics.analytics

import com.fasterxml.jackson.databind.JsonNode
import java.util.Locale
import java.util.UUID

data class FieldError(val field: String, val message: String)
class RequestValidationException(val errors: List<FieldError>) : RuntimeException()
data class NewWebsite(val name: String, val domain: String)

object WebsiteValidation {
    private val label = Regex("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
    private val uuid = Regex("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")

    fun create(body: JsonNode): NewWebsite {
        if (!body.isObject) throw RequestValidationException(listOf(FieldError("body", "Must be an object")))
        val errors = mutableListOf<FieldError>()
        body.fieldNames().forEachRemaining {
            if (it !in setOf("name", "domain")) errors.add(FieldError("body", "Unknown field"))
        }
        val name = body.get("name")?.takeIf { it.isTextual }?.textValue()?.trim()
        val rawDomain = body.get("domain")?.takeIf { it.isTextual }?.textValue()?.trim()
        val domain = rawDomain?.lowercase(Locale.ROOT)
        if (name == null || name.codePointCount(0, name.length) !in 1..120 || !storableText(name)) {
            errors.add(FieldError("name", "Must be a valid Unicode string of 1 to 120 characters after trim without NUL"))
        }
        if (rawDomain == null || domain == null || rawDomain.any { it.code > 127 } || !hostname(domain)) {
            errors.add(FieldError("domain", "Must be an ASCII hostname of 1 to 253 characters without an IP, scheme, port or path"))
        }
        if (errors.isNotEmpty()) throw RequestValidationException(errors)
        return NewWebsite(name!!, domain!!)
    }

    private fun storableText(value: String): Boolean {
        var index = 0
        while (index < value.length) {
            val char = value[index]
            if (char == '\u0000' || char.isLowSurrogate()) return false
            if (char.isHighSurrogate()) {
                if (index + 1 >= value.length || !value[index + 1].isLowSurrogate()) return false
                index++
            }
            index++
        }
        return true
    }

    private fun hostname(value: String): Boolean {
        if (value.length !in 1..253 || value.any { it.code > 127 }) return false
        val labels = value.split('.')
        if (labels.any { !label.matches(it) }) return false
        // Reject dotted IPv4 literals without DNS lookups (including leading zero forms).
        return !(labels.size == 4 && labels.all { part ->
            part.all { it in '0'..'9' } && part.toIntOrNull()?.let { it in 0..255 } == true
        })
    }

    fun websiteId(value: String): UUID {
        if (!uuid.matches(value)) throw RequestValidationException(listOf(FieldError("websiteId", "Must be a UUID")))
        return UUID.fromString(value)
    }
}
