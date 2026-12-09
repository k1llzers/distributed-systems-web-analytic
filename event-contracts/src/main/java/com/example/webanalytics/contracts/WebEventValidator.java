package com.example.webanalytics.contracts;

import com.example.webanalytics.contracts.proto.DeviceType;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Pure validation and canonicalization of an event (docs/01 §2). Produces the canonical
 * {@link WebEvent}: lowercase UUIDs, country/device defaults applied, unknown fields dropped.
 * Both input formats go through this class, so equal logical events give equal canonical events.
 */
public final class WebEventValidator {

    public static final int PAGE_PATH_MAX_BYTES = 512;
    public static final String UNKNOWN_COUNTRY = "ZZ";
    /** Events may be at most this far ahead of the reference time (server now, or receivedAt). */
    public static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);

    private static final Pattern UUID_PATTERN =
            Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");
    private static final String NIL_UUID = "00000000-0000-0000-0000-000000000000";
    private static final Pattern COUNTRY_PATTERN = Pattern.compile("[A-Z]{2}");

    private static final Map<String, EventType> EVENT_TYPES = Map.of(
            "PAGE_VIEW", EventType.PAGE_VIEW,
            "CLICK", EventType.CLICK,
            "SESSION_START", EventType.SESSION_START,
            "SESSION_END", EventType.SESSION_END,
            "PURCHASE", EventType.PURCHASE);

    private static final Map<String, DeviceType> DEVICE_TYPES = Map.of(
            "DESKTOP", DeviceType.DESKTOP,
            "MOBILE", DeviceType.MOBILE,
            "TABLET", DeviceType.TABLET,
            "UNKNOWN", DeviceType.UNKNOWN);

    private WebEventValidator() {
    }

    /**
     * Validates {@code raw} and returns the canonical event.
     *
     * @param referenceTime upper bound reference for the event timestamp: server "now" in the
     *                      Collector, the record's receivedAt in the Processor
     * @param priorErrors   errors already found while decoding the format (e.g. wrong JSON types);
     *                      reported together with the validation errors
     * @throws EventValidationException if there is at least one error
     */
    public static WebEvent validate(RawWebEvent raw, Instant referenceTime, List<FieldError> priorErrors) {
        List<FieldError> errors = new ArrayList<>(priorErrors);
        // A field that already failed while decoding is not reported again (e.g. as "Is required").
        Set<String> decodingFailed = new HashSet<>();
        priorErrors.forEach(error -> decodingFailed.add(error.field()));
        List<FieldError> sink = new ArrayList<>();

        String eventId = uuid("eventId", raw.eventId(), sink);
        String websiteId = uuid("websiteId", raw.websiteId(), sink);
        String visitorId = uuid("visitorId", raw.visitorId(), sink);
        String sessionId = uuid("sessionId", raw.sessionId(), sink);
        EventType eventType = eventType(raw.eventType(), sink);
        String pagePath = pagePath(raw.pagePath(), sink);
        String country = country(raw.country(), sink);
        DeviceType deviceType = deviceType(raw.deviceType(), sink);
        Long timestampMs = timestamp(raw.timestampMs(), referenceTime, sink);
        sink.stream().filter(error -> !decodingFailed.contains(error.field())).forEach(errors::add);

        if (!errors.isEmpty()) {
            throw new EventValidationException(errors);
        }
        return WebEvent.newBuilder()
                .setEventId(eventId)
                .setWebsiteId(websiteId)
                .setVisitorId(visitorId)
                .setSessionId(sessionId)
                .setEventType(eventType)
                .setPagePath(pagePath)
                .setCountry(country)
                .setDeviceType(deviceType)
                .setTimestampMs(timestampMs)
                .build();
    }

    public static WebEvent validate(RawWebEvent raw, Instant referenceTime) {
        return validate(raw, referenceTime, List.of());
    }

    private static String uuid(String field, String value, List<FieldError> errors) {
        if (value == null || value.isEmpty()) {
            errors.add(new FieldError(field, "Is required"));
            return null;
        }
        if (!UUID_PATTERN.matcher(value).matches()) {
            errors.add(new FieldError(field, "Must be a non-nil UUID"));
            return null;
        }
        String canonical = UUID.fromString(value).toString(); // lowercase, same digits
        if (canonical.equals(NIL_UUID)) {
            errors.add(new FieldError(field, "Must be a non-nil UUID"));
            return null;
        }
        return canonical;
    }

    private static EventType eventType(String value, List<FieldError> errors) {
        if (value == null || value.isEmpty()) {
            errors.add(new FieldError("eventType", "Is required"));
            return null;
        }
        EventType type = EVENT_TYPES.get(value);
        if (type == null) {
            errors.add(new FieldError("eventType",
                    "Must be one of PAGE_VIEW, CLICK, SESSION_START, SESSION_END, PURCHASE"));
        }
        return type;
    }

    private static String pagePath(String value, List<FieldError> errors) {
        if (value == null || value.isEmpty()) {
            errors.add(new FieldError("pagePath", "Is required"));
            return null;
        }
        if (!StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            errors.add(new FieldError("pagePath", "Must be valid UTF-8 text"));
            return null;
        }
        int before = errors.size();
        if (value.getBytes(StandardCharsets.UTF_8).length > PAGE_PATH_MAX_BYTES) {
            errors.add(new FieldError("pagePath", "Must be at most " + PAGE_PATH_MAX_BYTES + " UTF-8 bytes"));
        }
        if (value.charAt(0) != '/') {
            errors.add(new FieldError("pagePath", "Must start with '/'"));
        }
        if (value.indexOf('?') >= 0 || value.indexOf('#') >= 0) {
            errors.add(new FieldError("pagePath", "Must not contain a query or fragment"));
        }
        if (value.chars().anyMatch(Character::isISOControl)) {
            errors.add(new FieldError("pagePath", "Must not contain control characters"));
        }
        return errors.size() == before ? value : null;
    }

    private static String country(String value, List<FieldError> errors) {
        if (value == null || value.isEmpty()) {
            return UNKNOWN_COUNTRY;
        }
        if (!COUNTRY_PATTERN.matcher(value).matches()) {
            errors.add(new FieldError("country", "Must be an uppercase ISO 3166-1 alpha-2 code or ZZ"));
            return null;
        }
        return value;
    }

    private static DeviceType deviceType(String value, List<FieldError> errors) {
        if (value == null) {
            return DeviceType.UNKNOWN;
        }
        DeviceType type = DEVICE_TYPES.get(value);
        if (type == null) {
            errors.add(new FieldError("deviceType", "Must be one of DESKTOP, MOBILE, TABLET, UNKNOWN"));
        }
        return type;
    }

    private static Long timestamp(Long value, Instant referenceTime, List<FieldError> errors) {
        if (value == null) {
            errors.add(new FieldError("timestamp", "Is required"));
            return null;
        }
        long max = referenceTime.plus(MAX_CLOCK_SKEW).toEpochMilli();
        if (value < 0 || value > max) {
            errors.add(new FieldError("timestamp",
                    "Must be between 1970-01-01T00:00:00Z and server time + 5 minutes"));
            return null;
        }
        return value;
    }

    /** Wire name of an enum value that is not defined in v1, guaranteed to fail validation. */
    static String unknownEnumName(int number) {
        return String.format(Locale.ROOT, "<unknown:%d>", number);
    }
}
