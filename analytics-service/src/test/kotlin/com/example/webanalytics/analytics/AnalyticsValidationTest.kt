package com.example.webanalytics.analytics

import org.assertj.core.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.*

class AnalyticsValidationTest {
    private val clock = Clock.fixed(Instant.parse("2026-12-10T12:00:00Z"), ZoneOffset.UTC)
    private val id = "AABBCCDD-1111-4111-8111-111111111111"
    private fun window(from: String? = "2026-12-01T10:00:00Z", to: String? = "2026-12-01T11:00:00Z") =
        AnalyticsValidation.window(id, from, to, clock)

    @Test fun `accepts UTC milliseconds uppercase UUID epoch exact range and future boundary`() {
        assertThat(window().websiteId.toString()).isEqualTo(id.lowercase())
        assertThat(window("1970-01-01T00:00:00Z", "1970-02-01T00:00:00Z").from).isEqualTo(Instant.EPOCH)
        assertThat(window("2026-12-10T12:00:00.123Z", "2026-12-10T12:05:00Z").from.nano).isEqualTo(123000000)
        assertThat(AnalyticsValidation.limit(null)).isEqualTo(10)
        listOf("1", "100").forEach { assertThat(AnalyticsValidation.limit(it)).isEqualTo(it.toInt()) }
        assertThat(AnalyticsValidation.granularity(null)).isEqualTo(Granularity.HOUR)
        assertThat(AnalyticsValidation.granularity("day")).isEqualTo(Granularity.DAY)
    }

    @Test fun `invalid timestamps intervals and bounds have stable fields and messages`() {
        listOf(null, "", "2026-12-01", "2026-12-01T10:00:00+00:00", "2026-12-01T10:00:00.1234Z",
            "2026-12-01T24:00:00Z", "2026-12-01T10:00:60Z", "2026-02-30T10:00:00Z", " 2026-12-01T10:00:00Z").forEach {
            val error = catchThrowable { window(from = it) } as RequestValidationException
            assertThat(error.errors).contains(FieldError("from", "Must be an ISO-8601 UTC timestamp with at most 3 fractional digits"))
            val endError = catchThrowable { window(to = it) } as RequestValidationException
            assertThat(endError.errors.first().field).isEqualTo("to")
        }
        listOf(
            Triple("1969-12-31T23:59:59Z", "1970-01-01T00:00:00Z", FieldError("from", "Must be at or after epoch")),
            Triple("2026-12-01T10:00:00Z", "2026-12-01T10:00:00Z", FieldError("to", "Must be after from")),
            Triple("2026-12-01T11:00:00Z", "2026-12-01T10:00:00Z", FieldError("to", "Must be after from")),
            Triple("1970-01-01T00:00:00Z", "1970-02-01T00:00:00.001Z", FieldError("to", "Range must not exceed 31 days")),
            Triple("2026-12-10T12:00:00Z", "2026-12-10T12:05:00.001Z", FieldError("to", "Must be at or before now plus 5 minutes"))
        ).forEach { (from, to, expected) ->
            assertThat((catchThrowable { window(from, to) } as RequestValidationException).errors).contains(expected)
        }
    }

    @Test fun `rejects invalid UUID limit and granularity`() {
        listOf("bad", "1-1-1-1-1", "aabbccdd111141118111111111111111").forEach {
            assertThat((catchThrowable { AnalyticsValidation.window(it, null, null, clock) } as RequestValidationException).errors)
                .containsExactly(FieldError("websiteId", "Must be a UUID"))
        }
        listOf("", "0", "101", "-1", "1.0", "2147483648", "1 OR 1=1").forEach {
            assertThat((catchThrowable { AnalyticsValidation.limit(it) } as RequestValidationException).errors)
                .containsExactly(FieldError("limit", "Must be an integer from 1 to 100"))
        }
        listOf("", "HOUR", "week", "hour); DROP TABLE x").forEach {
            assertThat((catchThrowable { AnalyticsValidation.granularity(it) } as RequestValidationException).errors)
                .containsExactly(FieldError("granularity", "Must be hour or day"))
        }
    }
}
