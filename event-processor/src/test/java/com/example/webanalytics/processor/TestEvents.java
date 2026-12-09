package com.example.webanalytics.processor;

import com.example.webanalytics.contracts.KafkaEventRecords;
import com.example.webanalytics.contracts.proto.DeviceType;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

/** Canonical synthetic events as the Collector would publish them. */
public final class TestEvents {

    public static final Instant RECEIVED_AT = Instant.parse("2026-12-07T12:00:05.678Z");
    public static final Clock RECEIVED_CLOCK = Clock.fixed(RECEIVED_AT, ZoneOffset.UTC);

    private static final EventType[] TYPES = EventType.values();

    private TestEvents() {
    }

    public static WebEvent event(UUID websiteId, int n) {
        return WebEvent.newBuilder()
                .setEventId(uuid(0x2222, websiteId, n))
                .setWebsiteId(websiteId.toString())
                .setVisitorId(uuid(0x3333, websiteId, n % 7))
                .setSessionId(uuid(0x4444, websiteId, n % 11))
                .setEventType(TYPES[1 + n % 5]) // PAGE_VIEW..PURCHASE, never UNSPECIFIED
                .setPagePath("/p/" + n)
                .setCountry(n % 4 == 0 ? "ZZ" : "UA")
                .setDeviceType(n % 3 == 0 ? DeviceType.UNKNOWN : DeviceType.DESKTOP)
                .setTimestampMs(Instant.parse("2026-12-07T11:00:00Z").toEpochMilli() + n * 1001L)
                .build();
    }

    public static IngestedEvent ingested(WebEvent event) {
        return KafkaEventRecords.ingest(event, RECEIVED_CLOCK);
    }

    /** Deterministic, unique per (kind, site, n): name-based UUID (version 3). */
    private static String uuid(int kind, UUID site, int n) {
        return UUID.nameUUIDFromBytes((kind + ":" + site + ":" + n).getBytes(StandardCharsets.UTF_8)).toString();
    }
}
