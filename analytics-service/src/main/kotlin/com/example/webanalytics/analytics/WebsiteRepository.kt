package com.example.webanalytics.analytics

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Repository
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID

data class Website(val websiteId: UUID, val name: String, val domain: String, val createdAt: Instant)
class WebsiteNotFoundException : RuntimeException()
class WebsiteAlreadyExistsException : RuntimeException()

@Repository
class WebsiteRepository(private val jdbc: JdbcTemplate) {
    fun insert(website: Website): Website {
        // The named UNIQUE constraint arbitrates concurrent inserts. No check-then-insert.
        // Target only the domain constraint: a PK collision is an unexpected error, not 409.
        val inserted = jdbc.update(
            """INSERT INTO websites (website_id, name, domain, created_at) VALUES (?, ?, ?, ?)
               ON CONFLICT ON CONSTRAINT websites_domain_key DO NOTHING""",
            website.websiteId, website.name, website.domain, website.createdAt.atOffset(ZoneOffset.UTC)
        )
        if (inserted == 0) throw WebsiteAlreadyExistsException()
        return website
    }

    fun find(id: UUID): Website = jdbc.query(
        "SELECT website_id, name, domain, created_at FROM websites WHERE website_id = ?",
        { rs, _ -> Website(
            rs.getObject("website_id", UUID::class.java), rs.getString("name"),
            rs.getString("domain"), rs.getObject("created_at", OffsetDateTime::class.java).toInstant()
        ) }, id
    ).singleOrNull() ?: throw WebsiteNotFoundException()
}
