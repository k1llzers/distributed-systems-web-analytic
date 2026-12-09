package com.example.webanalytics.contracts;

import com.example.webanalytics.contracts.proto.WebEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Explicit mapping between the HTTP JSON body (docs/01 §2) and {@link WebEventJson} /
 * {@link RawWebEvent}. Deliberately not Protobuf JSON format: field names and the
 * timestamp representation differ. Unknown fields and non-string values are rejected.
 */
public final class WebEventJsonMapper {

    static final Set<String> FIELDS = Set.of(
            "eventId", "websiteId", "visitorId", "sessionId", "eventType",
            "pagePath", "country", "deviceType", "timestamp");

    /**
     * ISO 8601 UTC with 'Z' and at most millisecond precision. Hours 00-23 and seconds 00-59 only:
     * {@link Instant#parse} would otherwise accept "24:00:00" (next day) and leap second ":60".
     */
    private static final Pattern TIMESTAMP_PATTERN = Pattern.compile(
            "\\d{4}-\\d{2}-\\d{2}T([01]\\d|2[0-3]):[0-5]\\d:[0-5]\\d(\\.\\d{1,3})?Z");
    private static final DateTimeFormatter TIMESTAMP_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private static final int MAX_REPORTED_FIELD_NAME = 64;

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private WebEventJsonMapper() {
    }

    /** Decoded JSON fields plus type/format errors found while decoding. */
    public record Decoded(RawWebEvent raw, List<FieldError> errors) {
    }

    /**
     * Parses a UTF-8 JSON object into raw fields.
     *
     * @throws MalformedEventException if the body is not a single syntactically valid JSON object
     */
    public static Decoded decode(byte[] body) {
        JsonNode root;
        try {
            root = MAPPER.readTree(decodeUtf8(body));
        } catch (IOException e) {
            throw new MalformedEventException("Body is not valid JSON", e);
        }
        if (root == null || !root.isObject()) {
            throw new MalformedEventException("Body must be a JSON object");
        }

        List<FieldError> errors = new ArrayList<>();
        for (Iterator<String> names = root.fieldNames(); names.hasNext(); ) {
            String name = names.next();
            if (!FIELDS.contains(name)) {
                errors.add(new FieldError(truncate(name), "Unknown field"));
            }
        }
        WebEventJson dto = new WebEventJson(
                text(root, "eventId", errors),
                text(root, "websiteId", errors),
                text(root, "visitorId", errors),
                text(root, "sessionId", errors),
                text(root, "eventType", errors),
                text(root, "pagePath", errors),
                text(root, "country", errors),
                text(root, "deviceType", errors),
                text(root, "timestamp", errors));
        return new Decoded(toRaw(dto, errors), errors);
    }

    /** Converts the DTO to raw fields; timestamp format errors are added to {@code errors}. */
    static RawWebEvent toRaw(WebEventJson dto, List<FieldError> errors) {
        return new RawWebEvent(
                dto.eventId(),
                dto.websiteId(),
                dto.visitorId(),
                dto.sessionId(),
                dto.eventType(),
                dto.pagePath(),
                dto.country(),
                dto.deviceType(),
                parseTimestamp(dto.timestamp(), errors));
    }

    /** DTO view of a canonical event (used by the load generator and tests). */
    public static WebEventJson toDto(WebEvent event) {
        return new WebEventJson(
                event.getEventId(),
                event.getWebsiteId(),
                event.getVisitorId(),
                event.getSessionId(),
                event.getEventType().name(),
                event.getPagePath(),
                event.getCountry(),
                event.getDeviceType().name(),
                TIMESTAMP_FORMAT.format(Instant.ofEpochMilli(event.getTimestampMs())));
    }

    /** Serializes a canonical event as the HTTP JSON body (UTF-8). */
    public static byte[] encode(WebEvent event) {
        WebEventJson dto = toDto(event);
        ObjectNode node = MAPPER.createObjectNode();
        for (Map.Entry<String, String> field : List.of(
                Map.entry("eventId", dto.eventId()),
                Map.entry("websiteId", dto.websiteId()),
                Map.entry("visitorId", dto.visitorId()),
                Map.entry("sessionId", dto.sessionId()),
                Map.entry("eventType", dto.eventType()),
                Map.entry("pagePath", dto.pagePath()),
                Map.entry("country", dto.country()),
                Map.entry("deviceType", dto.deviceType()),
                Map.entry("timestamp", dto.timestamp()))) {
            node.put(field.getKey(), field.getValue());
        }
        try {
            return MAPPER.writeValueAsBytes(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize event JSON", e);
        }
    }

    /**
     * The body must be UTF-8 (docs/01). Decoding strictly here stops Jackson from auto-detecting
     * UTF-16/UTF-32; their bytes are either invalid UTF-8 or contain NULs that are not valid JSON.
     */
    private static String decodeUtf8(byte[] body) {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(body))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new MalformedEventException("Body is not valid UTF-8", e);
        }
    }

    private static String text(JsonNode root, String field, List<FieldError> errors) {
        JsonNode value = root.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.isTextual()) {
            errors.add(new FieldError(field, "Must be a string"));
            return null;
        }
        return value.textValue();
    }

    private static Long parseTimestamp(String value, List<FieldError> errors) {
        if (value == null) {
            return null; // reported as required by the validator
        }
        if (TIMESTAMP_PATTERN.matcher(value).matches()) {
            try {
                return Instant.parse(value).toEpochMilli();
            } catch (DateTimeParseException | ArithmeticException ignored) {
                // falls through to the format error
            }
        }
        errors.add(new FieldError("timestamp",
                "Must be an ISO 8601 UTC instant with 'Z' and at most 3 fractional digits"));
        return null;
    }

    private static String truncate(String name) {
        return name.length() <= MAX_REPORTED_FIELD_NAME ? name : name.substring(0, MAX_REPORTED_FIELD_NAME);
    }
}
