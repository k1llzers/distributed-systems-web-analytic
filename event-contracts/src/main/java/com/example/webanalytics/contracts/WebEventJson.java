package com.example.webanalytics.contracts;

/**
 * Explicit JSON DTO of the HTTP event contract (docs/01 §2), camelCase field names.
 * All values are kept as strings; types and formats are checked by {@link WebEventJsonMapper}
 * and {@link WebEventValidator}. Not to be confused with Protobuf JSON format, which is not used.
 */
public record WebEventJson(
        String eventId,
        String websiteId,
        String visitorId,
        String sessionId,
        String eventType,
        String pagePath,
        String country,
        String deviceType,
        String timestamp) {
}
