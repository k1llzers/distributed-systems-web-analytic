package com.example.webanalytics.contracts;

import com.example.webanalytics.contracts.proto.DeviceType;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.WebEvent;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;

/**
 * Maps a serialized Protobuf {@link WebEvent} (no length prefix, no envelope) to raw fields.
 * Unknown Protobuf fields are ignored (forward compatibility) and dropped by canonicalization;
 * unknown enum numbers are rejected by the validator.
 */
public final class WebEventProtobufMapper {

    private WebEventProtobufMapper() {
    }

    /** @throws MalformedEventException if the bytes are not a valid serialized {@code WebEvent} */
    public static RawWebEvent decode(byte[] body) {
        WebEvent event;
        try {
            event = WebEvent.parseFrom(body);
        } catch (InvalidProtocolBufferException e) {
            throw new MalformedEventException("Body is not a valid Protobuf WebEvent", e);
        }
        return toRaw(event);
    }

    /** Raw view of a parsed message; also used to re-validate events read from Kafka. */
    public static RawWebEvent toRaw(WebEvent event) {
        return new RawWebEvent(
                string(event.getEventIdBytes()),
                string(event.getWebsiteIdBytes()),
                string(event.getVisitorIdBytes()),
                string(event.getSessionIdBytes()),
                eventType(event),
                string(event.getPagePathBytes()),
                string(event.getCountryBytes()),
                deviceType(event),
                event.hasTimestampMs() ? event.getTimestampMs() : null);
    }

    /** proto3 strings have no presence: the empty string means absent. */
    private static String string(ByteString bytes) {
        if (!bytes.isValidUtf8()) {
            throw new MalformedEventException("Protobuf string field is not valid UTF-8");
        }
        return bytes.isEmpty() ? null : bytes.toStringUtf8();
    }

    private static String eventType(WebEvent event) {
        EventType type = event.getEventType();
        if (type == EventType.UNRECOGNIZED) {
            return WebEventValidator.unknownEnumName(event.getEventTypeValue());
        }
        // EVENT_TYPE_UNSPECIFIED (0) is the proto3 default, i.e. the field was not set.
        return type == EventType.EVENT_TYPE_UNSPECIFIED ? null : type.name();
    }

    private static String deviceType(WebEvent event) {
        DeviceType type = event.getDeviceType();
        if (type == DeviceType.UNRECOGNIZED) {
            return WebEventValidator.unknownEnumName(event.getDeviceTypeValue());
        }
        return type.name(); // UNKNOWN (0) is both the default and a valid value
    }
}
