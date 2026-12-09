package com.example.webanalytics.contracts;

/**
 * Format-independent, not yet validated event fields, as decoded from JSON or Protobuf.
 * {@code null} means "absent". Enum fields carry the wire name; an unknown wire value is
 * represented by a name that is not a valid constant, so the validator rejects it.
 */
public record RawWebEvent(
        String eventId,
        String websiteId,
        String visitorId,
        String sessionId,
        String eventType,
        String pagePath,
        String country,
        String deviceType,
        Long timestampMs) {
}
