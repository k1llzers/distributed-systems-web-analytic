package com.example.webanalytics.collector;

import com.example.webanalytics.contracts.WebEventJsonMapper;
import com.example.webanalytics.contracts.proto.DeviceType;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.time.Instant;
import java.util.UUID;

/** Synthetic events for Collector tests. */
public final class TestPayloads {

    public static final String JSON = "application/json";
    public static final String PROTOBUF = "application/x-protobuf";

    private TestPayloads() {
    }

    /** A canonical event (lowercase UUIDs, explicit country/device) for the given website. */
    public static WebEvent event(UUID websiteId, int n) {
        return WebEvent.newBuilder()
                .setEventId(new UUID(0x2222_0000_0000_4000L, 0x8000_0000_0000_0000L | (websiteId.hashCode() & 0xffffffffL) << 16 | n).toString())
                .setWebsiteId(websiteId.toString())
                .setVisitorId(new UUID(0x3333_0000_0000_4000L, 0x8000_0000_0000_0000L | n % 3).toString())
                .setSessionId(new UUID(0x4444_0000_0000_4000L, 0x8000_0000_0000_0000L | n % 5).toString())
                .setEventType(EventType.PAGE_VIEW)
                .setPagePath("/products/" + n)
                .setCountry("UA")
                .setDeviceType(DeviceType.MOBILE)
                .setTimestampMs(Instant.parse("2026-12-07T12:00:00Z").toEpochMilli() + n)
                .build();
    }

    public static byte[] json(WebEvent event) {
        return WebEventJsonMapper.encode(event);
    }

    public static byte[] protobuf(WebEvent event) {
        return event.toByteArray();
    }
}
