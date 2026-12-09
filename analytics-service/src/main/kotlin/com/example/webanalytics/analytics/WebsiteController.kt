package com.example.webanalytics.analytics

import com.fasterxml.jackson.databind.JsonNode
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import java.net.URI
import java.time.Clock
import java.time.temporal.ChronoUnit
import java.util.UUID

@Configuration
class WebsiteConfiguration {
    @Bean
    fun websiteClock(): Clock = Clock.systemUTC()
}

@RestController
@RequestMapping("/api/v1/websites")
class WebsiteController(private val repository: WebsiteRepository, private val clock: Clock) {
    @PostMapping(consumes = ["application/json"], produces = ["application/json"])
    fun create(@RequestBody body: JsonNode): ResponseEntity<Website> {
        val input = WebsiteValidation.create(body)
        val website = repository.insert(Website(
            UUID.randomUUID(), input.name, input.domain, clock.instant().truncatedTo(ChronoUnit.MILLIS)
        ))
        return ResponseEntity.created(URI.create("/api/v1/websites/${website.websiteId}")).body(website)
    }

    @GetMapping("/{websiteId}", produces = ["application/json"])
    fun get(@PathVariable websiteId: String): Website = repository.find(WebsiteValidation.websiteId(websiteId))
}
