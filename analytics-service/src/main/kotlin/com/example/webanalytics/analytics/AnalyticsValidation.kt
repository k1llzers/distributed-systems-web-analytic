package com.example.webanalytics.analytics

import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.format.DateTimeParseException
import java.util.UUID

enum class Granularity(val expression: String) {
    HOUR("toStartOfHour(event_time, 'UTC')"), DAY("toStartOfDay(event_time, 'UTC')")
}

data class AnalyticsWindow(val websiteId: UUID, val from: Instant, val to: Instant)

object AnalyticsValidation {
    private val timestamp = Regex("[0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](?:\\.[0-9]{1,3})?Z")

    fun window(id: String, from: String?, to: String?, clock: Clock): AnalyticsWindow {
        val websiteId = WebsiteValidation.websiteId(id)
        val errors = mutableListOf<FieldError>()
        fun parse(field: String, value: String?): Instant? {
            val instant = try {
                if (value != null && timestamp.matches(value)) Instant.parse(value) else null
            } catch (_: DateTimeParseException) { null }
            if (instant == null) errors.add(FieldError(field, "Must be an ISO-8601 UTC timestamp with at most 3 fractional digits"))
            return instant
        }
        val start = parse("from", from)
        val end = parse("to", to)
        if (start != null && start < Instant.EPOCH) errors.add(FieldError("from", "Must be at or after epoch"))
        if (end != null && end > clock.instant().plusSeconds(300)) errors.add(FieldError("to", "Must be at or before now plus 5 minutes"))
        if (start != null && end != null) {
            if (start >= end) errors.add(FieldError("to", "Must be after from"))
            else if (Duration.between(start, end) > Duration.ofDays(31)) errors.add(FieldError("to", "Range must not exceed 31 days"))
        }
        if (errors.isNotEmpty()) throw RequestValidationException(errors)
        return AnalyticsWindow(websiteId, start!!, end!!)
    }

    fun limit(value: String?): Int {
        if (value == null) return 10
        val limit = value.takeIf { it.matches(Regex("[0-9]{1,3}")) }?.toIntOrNull()
        if (limit == null || limit !in 1..100) throw RequestValidationException(listOf(FieldError("limit", "Must be an integer from 1 to 100")))
        return limit
    }

    fun granularity(value: String?): Granularity = when (value) {
        null, "hour" -> Granularity.HOUR
        "day" -> Granularity.DAY
        else -> throw RequestValidationException(listOf(FieldError("granularity", "Must be hour or day")))
    }
}
