package com.example.webanalytics.contracts;

import com.example.webanalytics.contracts.proto.DeviceType;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.regex.Matcher;

/** Synthetic test data (docs/01 example values). */
final class TestEvents {

    static final Instant NOW = Instant.parse("2026-12-07T12:00:00Z");
    static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    static final String EVENT_ID = "22222222-2222-4222-8222-222222222222";
    static final String WEBSITE_ID = "11111111-1111-4111-8111-111111111111";
    static final String VISITOR_ID = "33333333-3333-4333-8333-333333333333";
    static final String SESSION_ID = "44444444-4444-4444-8444-444444444444";
    static final long TIMESTAMP_MS = Instant.parse("2026-12-07T12:00:01.123Z").toEpochMilli();

    static final String JSON = """
            {
              "eventId":"22222222-2222-4222-8222-222222222222",
              "websiteId":"11111111-1111-4111-8111-111111111111",
              "visitorId":"33333333-3333-4333-8333-333333333333",
              "sessionId":"44444444-4444-4444-8444-444444444444",
              "eventType":"PAGE_VIEW",
              "pagePath":"/products/phone",
              "country":"UA",
              "deviceType":"MOBILE",
              "timestamp":"2026-12-07T12:00:01.123Z"
            }""";

    private TestEvents() {
    }

    static WebEvent.Builder protoEvent() {
        return WebEvent.newBuilder()
                .setEventId(EVENT_ID)
                .setWebsiteId(WEBSITE_ID)
                .setVisitorId(VISITOR_ID)
                .setSessionId(SESSION_ID)
                .setEventType(EventType.PAGE_VIEW)
                .setPagePath("/products/phone")
                .setCountry("UA")
                .setDeviceType(DeviceType.MOBILE)
                .setTimestampMs(TIMESTAMP_MS);
    }

    static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** The reference JSON with one field replaced by a raw JSON value, or removed if value is null. */
    static byte[] jsonWith(String field, String rawJsonValue) {
        String json = JSON.replaceAll("\\s*\"" + field + "\":(\"[^\"]*\"|[^,}\\n]*),?", "");
        json = json.replaceAll(",\\s*}$", "\n}");
        if (rawJsonValue != null) {
            json = json.replaceFirst("\\{",
                    Matcher.quoteReplacement("{\"" + field + "\":" + rawJsonValue + ","));
        }
        return utf8(json);
    }
}
