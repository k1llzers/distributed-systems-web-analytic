package com.example.webanalytics.contracts;

import static com.example.webanalytics.contracts.TestEvents.CLOCK;
import static com.example.webanalytics.contracts.TestEvents.JSON;
import static com.example.webanalytics.contracts.TestEvents.NOW;
import static com.example.webanalytics.contracts.TestEvents.TIMESTAMP_MS;
import static com.example.webanalytics.contracts.TestEvents.jsonWith;
import static com.example.webanalytics.contracts.TestEvents.protoEvent;
import static com.example.webanalytics.contracts.TestEvents.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.webanalytics.contracts.proto.DeviceType;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.WebEvent;
import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class WebEventCodecTest {

    private final WebEventCodec codec = new WebEventCodec(CLOCK);

    private static void assertInvalid(ThrowingCallable call, String field) {
        assertThatThrownBy(call)
                .isInstanceOf(EventValidationException.class)
                .satisfies(e -> assertThat(((EventValidationException) e).errors())
                        .extracting(FieldError::field)
                        .containsExactly(field));
    }

    @Nested
    class Equivalence {

        @Test
        void jsonAndProtobufOfTheSameLogicalEventGiveTheSameCanonicalEvent() {
            WebEvent fromJson = codec.decodeJson(utf8(JSON));
            WebEvent fromProtobuf = codec.decodeProtobuf(protoEvent().build().toByteArray());

            assertThat(fromJson).isEqualTo(fromProtobuf);
            assertThat(fromJson.toByteArray()).isEqualTo(fromProtobuf.toByteArray());
            assertThat(fromJson).isEqualTo(protoEvent().build());
        }

        @Test
        void jsonRoundTrip() {
            WebEvent event = codec.decodeJson(utf8(JSON));
            assertThat(codec.decodeJson(WebEventJsonMapper.encode(event))).isEqualTo(event);
        }

        @Test
        void protobufRoundTrip() {
            WebEvent event = codec.decodeProtobuf(protoEvent().build().toByteArray());
            assertThat(codec.decodeProtobuf(event.toByteArray())).isEqualTo(event);
        }

        @Test
        void jsonEncodingUsesContractFieldNamesAndMillisecondTimestamp() {
            WebEventJson dto = WebEventJsonMapper.toDto(protoEvent().setTimestampMs(0).build());
            assertThat(dto.timestamp()).isEqualTo("1970-01-01T00:00:00.000Z");
            assertThat(new String(WebEventJsonMapper.encode(protoEvent().build())))
                    .contains("\"eventId\":", "\"timestamp\":\"2026-12-07T12:00:01.123Z\"")
                    .doesNotContain("timestampMs", "event_id");
        }

        @Test
        void uuidsAreCanonicalizedToLowercaseInBothFormats() {
            String upper = "AAAAAAAA-BBBB-4CCC-8DDD-EEEEEEEEEEEE";
            WebEvent fromJson = codec.decodeJson(jsonWith("eventId", "\"" + upper + "\""));
            WebEvent fromProtobuf = codec.decodeProtobuf(protoEvent().setEventId(upper).build().toByteArray());

            assertThat(fromJson.getEventId()).isEqualTo(upper.toLowerCase());
            assertThat(fromProtobuf).isEqualTo(fromJson);
        }

        @Test
        void eventIdIsTakenFromTheClientAndStableAcrossDecodes() {
            WebEvent first = codec.decodeJson(utf8(JSON));
            WebEvent retry = new WebEventCodec(java.time.Clock.offset(CLOCK, java.time.Duration.ofMinutes(1)))
                    .decodeJson(utf8(JSON));
            assertThat(first.getEventId()).isEqualTo(TestEvents.EVENT_ID).isEqualTo(retry.getEventId());
            assertThat(retry).isEqualTo(first);
        }
    }

    @Nested
    class Defaults {

        @ParameterizedTest
        @ValueSource(strings = {"null", "\"\""})
        void nullOrEmptyCountryBecomesZz(String value) {
            assertThat(codec.decodeJson(jsonWith("country", value)).getCountry()).isEqualTo("ZZ");
        }

        @Test
        void absentCountryAndDeviceTypeGetDefaults() {
            assertThat(codec.decodeJson(jsonWith("country", null)).getCountry()).isEqualTo("ZZ");
            assertThat(codec.decodeJson(jsonWith("deviceType", null)).getDeviceType()).isEqualTo(DeviceType.UNKNOWN);
        }

        @Test
        void nullDeviceTypeBecomesUnknown() {
            assertThat(codec.decodeJson(jsonWith("deviceType", "null")).getDeviceType())
                    .isEqualTo(DeviceType.UNKNOWN);
        }

        @Test
        void protobufDefaultsMatchJsonDefaults() {
            WebEvent fromProtobuf = codec.decodeProtobuf(
                    protoEvent().clearCountry().clearDeviceType().build().toByteArray());
            WebEvent fromJson = codec.decodeJson(utf8(new String(jsonWith("country", null))
                    .replaceAll("\\s*\"deviceType\":\"MOBILE\",?", "")));

            assertThat(fromProtobuf.getCountry()).isEqualTo("ZZ");
            assertThat(fromProtobuf.getDeviceType()).isEqualTo(DeviceType.UNKNOWN);
            assertThat(fromProtobuf).isEqualTo(fromJson);
        }
    }

    @Nested
    class JsonValidation {

        @ParameterizedTest
        @ValueSource(strings = {"eventId", "websiteId", "visitorId", "sessionId"})
        void nilUuidIsRejected(String field) {
            assertInvalid(() -> codec.decodeJson(jsonWith(field, "\"00000000-0000-0000-0000-000000000000\"")), field);
        }

        @ParameterizedTest
        @ValueSource(strings = {"\"not-a-uuid\"", "\"22222222222242228222222222222222\"",
                "\"{22222222-2222-4222-8222-222222222222}\"", "\"22222222-2222-4222-8222-22222222222\""})
        void malformedUuidIsRejected(String value) {
            assertInvalid(() -> codec.decodeJson(jsonWith("eventId", value)), "eventId");
        }

        @ParameterizedTest
        @ValueSource(strings = {"eventId", "websiteId", "visitorId", "sessionId", "eventType", "pagePath", "timestamp"})
        void missingRequiredFieldIsRejected(String field) {
            assertInvalid(() -> codec.decodeJson(jsonWith(field, null)), field);
            assertInvalid(() -> codec.decodeJson(jsonWith(field, "null")), field);
        }

        @Test
        void unknownFieldIsRejected() {
            assertInvalid(() -> codec.decodeJson(jsonWith("receivedAt", "\"2026-12-07T12:00:00Z\"")), "receivedAt");
        }

        @ParameterizedTest
        @ValueSource(strings = {"\"page_view\"", "\"VIEW\"", "\"EVENT_TYPE_UNSPECIFIED\"", "\"\""})
        void unknownEventTypeIsRejected(String value) {
            assertInvalid(() -> codec.decodeJson(jsonWith("eventType", value)), "eventType");
        }

        @ParameterizedTest
        @ValueSource(strings = {"\"PHONE\"", "\"mobile\"", "\"\""})
        void unknownDeviceTypeIsRejected(String value) {
            assertInvalid(() -> codec.decodeJson(jsonWith("deviceType", value)), "deviceType");
        }

        @ParameterizedTest
        @ValueSource(strings = {"\"ua\"", "\"UKR\"", "\"U1\"", "\"U\""})
        void invalidCountryIsRejected(String value) {
            assertInvalid(() -> codec.decodeJson(jsonWith("country", value)), "country");
        }

        @ParameterizedTest
        @ValueSource(strings = {"123", "true", "{}", "[]"})
        void nonStringValueIsRejected(String value) {
            assertInvalid(() -> codec.decodeJson(jsonWith("eventId", value)), "eventId");
        }

        @ParameterizedTest
        @ValueSource(strings = {
                "\"2026-12-07T12:00:01.1234Z\"",      // more than millisecond precision
                "\"2026-12-07T14:00:01.123+02:00\"",  // not UTC 'Z'
                "\"2026-12-07T12:00:01\"",            // no zone
                "\"2026-12-07 12:00:01Z\"",
                "\"2026-13-07T12:00:01Z\"",           // invalid month
                "\"2026-02-30T12:00:01Z\"",           // invalid day
                "\"2026-12-06T24:00:00Z\"",           // hour 24 (would mean the next day)
                "\"2016-12-31T23:59:60Z\"",           // leap second
                "\"2026-12-07T12:60:00Z\"",           // minute 60
                "\"1765108801123\""})
        void invalidTimestampFormatIsRejected(String value) {
            assertInvalid(() -> codec.decodeJson(jsonWith("timestamp", value)), "timestamp");
        }

        @Test
        void timestampAsNumberIsRejected() {
            assertInvalid(() -> codec.decodeJson(jsonWith("timestamp", Long.toString(TIMESTAMP_MS))), "timestamp");
        }

        @Test
        void allErrorsAreReportedTogether() {
            String json = JSON.replace("\"PAGE_VIEW\"", "\"NOPE\"").replace("\"UA\"", "\"ua\"");
            assertThatThrownBy(() -> codec.decodeJson(utf8(json)))
                    .isInstanceOf(EventValidationException.class)
                    .satisfies(e -> assertThat(((EventValidationException) e).errors())
                            .extracting(FieldError::field)
                            .containsExactlyInAnyOrder("eventType", "country"));
        }

        @Test
        void errorMessagesDoNotEchoSubmittedValues() {
            assertThatThrownBy(() -> codec.decodeJson(jsonWith("pagePath", "\"secret-path\"")))
                    .isInstanceOf(EventValidationException.class)
                    .satisfies(e -> assertThat(((EventValidationException) e).errors().toString())
                            .doesNotContain("secret-path"));
        }
    }

    @Nested
    class PagePath {

        @ParameterizedTest
        @ValueSource(strings = {"/", "/products/phone", "/a b", "/Products/Phone/", "/кошик", "/%20encoded"})
        void validPathsAreKeptUnchanged(String path) {
            assertThat(codec.decodeProtobuf(protoEvent().setPagePath(path).build().toByteArray()).getPagePath())
                    .isEqualTo(path);
        }

        @ParameterizedTest
        @ValueSource(strings = {"products", "/search?q=x", "/page#top", "/a\tb", "/a\nb", "/a\u0000b", "/a\u007Fb",
                "https://example.com/"})
        void invalidPathsAreRejected(String path) {
            assertInvalid(() -> codec.decodeProtobuf(protoEvent().setPagePath(path).build().toByteArray()), "pagePath");
        }

        @Test
        void lengthIsCountedInUtf8Bytes() {
            String max = "/" + "я".repeat(255) + "a";          // 1 + 510 + 1 = 512 bytes
            String tooLong = "/" + "я".repeat(256);            // 1 + 512 = 513 bytes, only 257 chars
            assertThat(codec.decodeProtobuf(protoEvent().setPagePath(max).build().toByteArray()).getPagePath())
                    .isEqualTo(max);
            assertInvalid(() -> codec.decodeProtobuf(protoEvent().setPagePath(tooLong).build().toByteArray()),
                    "pagePath");
        }

        @Test
        void loneSurrogateFromJsonEscapeIsRejected() {
            assertInvalid(() -> codec.decodeJson(jsonWith("pagePath", "\"/a\\ud800b\"")), "pagePath");
        }
    }

    @Nested
    class Timestamps {

        @Test
        void missingProtobufTimestampIsRejectedButEpochZeroIsValid() {
            assertInvalid(() -> codec.decodeProtobuf(protoEvent().clearTimestampMs().build().toByteArray()),
                    "timestamp");
            assertThat(codec.decodeProtobuf(protoEvent().setTimestampMs(0).build().toByteArray()).getTimestampMs())
                    .isZero();
            assertThat(codec.decodeJson(jsonWith("timestamp", "\"1970-01-01T00:00:00Z\"")).getTimestampMs())
                    .isZero();
        }

        @Test
        void timestampBeforeEpochIsRejected() {
            assertInvalid(() -> codec.decodeProtobuf(protoEvent().setTimestampMs(-1).build().toByteArray()),
                    "timestamp");
            assertInvalid(() -> codec.decodeJson(jsonWith("timestamp", "\"1969-12-31T23:59:59.999Z\"")),
                    "timestamp");
        }

        @Test
        void upperBoundIsServerNowPlusFiveMinutesInclusive() {
            long limit = NOW.plus(WebEventValidator.MAX_CLOCK_SKEW).toEpochMilli();
            assertThat(codec.decodeProtobuf(protoEvent().setTimestampMs(limit).build().toByteArray()).getTimestampMs())
                    .isEqualTo(limit);
            assertInvalid(() -> codec.decodeProtobuf(protoEvent().setTimestampMs(limit + 1).build().toByteArray()),
                    "timestamp");
        }

        @Test
        void jsonTimestampWithoutFractionOrWithFewerDigitsIsAccepted() {
            assertThat(codec.decodeJson(jsonWith("timestamp", "\"2026-12-07T12:00:01Z\"")).getTimestampMs())
                    .isEqualTo(TIMESTAMP_MS - 123);
            assertThat(codec.decodeJson(jsonWith("timestamp", "\"2026-12-07T12:00:01.1Z\"")).getTimestampMs())
                    .isEqualTo(TIMESTAMP_MS - 23);
        }
    }

    @Nested
    class ProtobufSpecifics {

        @Test
        void unknownProtobufFieldsAreIgnoredAndDropped() {
            WebEvent withUnknown = protoEvent()
                    .setUnknownFields(UnknownFieldSet.newBuilder()
                            .addField(100, UnknownFieldSet.Field.newBuilder().addVarint(42).build())
                            .build())
                    .build();
            WebEvent canonical = codec.decodeProtobuf(withUnknown.toByteArray());

            assertThat(canonical.getUnknownFields().asMap()).isEmpty();
            assertThat(canonical).isEqualTo(protoEvent().build());
        }

        @Test
        void unspecifiedEventTypeIsTreatedAsMissing() {
            assertInvalid(() -> codec.decodeProtobuf(
                    protoEvent().setEventType(EventType.EVENT_TYPE_UNSPECIFIED).build().toByteArray()), "eventType");
        }

        @Test
        void unknownEnumNumbersAreRejected() {
            assertInvalid(() -> codec.decodeProtobuf(protoEvent().setEventTypeValue(42).build().toByteArray()),
                    "eventType");
            assertInvalid(() -> codec.decodeProtobuf(protoEvent().setDeviceTypeValue(9).build().toByteArray()),
                    "deviceType");
        }

        @Test
        void emptyBodyIsAnEventWithAllRequiredFieldsMissing() {
            assertThatThrownBy(() -> codec.decodeProtobuf(new byte[0]))
                    .isInstanceOf(EventValidationException.class)
                    .satisfies(e -> assertThat(((EventValidationException) e).errors())
                            .extracting(FieldError::field)
                            .containsExactlyInAnyOrder("eventId", "websiteId", "visitorId", "sessionId",
                                    "eventType", "pagePath", "timestamp"));
        }

        @Test
        void invalidUtf8InStringFieldIsMalformed() {
            // field 6 (page_path), wire type 2, length 3: '/', then an invalid UTF-8 sequence
            byte[] body = ByteString.copyFrom(protoEvent().clearPagePath().build().toByteArray())
                    .concat(ByteString.copyFrom(new byte[] {0x32, 0x03, '/', (byte) 0xC3, (byte) 0x28}))
                    .toByteArray();
            assertThatThrownBy(() -> codec.decodeProtobuf(body)).isInstanceOf(MalformedEventException.class);
        }
    }

    @Nested
    class MalformedBodies {

        @ParameterizedTest
        @ValueSource(strings = {"", "{", "not json", "[]", "\"text\"", "42", "null",
                "{\"eventId\":\"a\"} {}", "{'eventId':'a'}", "{\"eventId\":\"a\",}"})
        void invalidJsonIsMalformed(String body) {
            assertThatThrownBy(() -> codec.decodeJson(utf8(body))).isInstanceOf(MalformedEventException.class);
        }

        @Test
        void duplicateJsonKeysAreMalformed() {
            byte[] body = utf8(JSON.replaceFirst("\\{", "{\"eventId\":\"" + TestEvents.EVENT_ID + "\","));
            assertThatThrownBy(() -> codec.decodeJson(body)).isInstanceOf(MalformedEventException.class);
        }

        @Test
        void invalidUtf8JsonIsMalformed() {
            byte[] body = utf8(JSON.replace("/products/phone", "/products/XX"));
            int i = new String(body).indexOf("XX");
            body[i] = (byte) 0xC3;
            body[i + 1] = (byte) 0x28;
            byte[] finalBody = body;
            assertThatThrownBy(() -> codec.decodeJson(finalBody)).isInstanceOf(MalformedEventException.class);
        }

        @Test
        void nonUtf8JsonEncodingsAreMalformed() {
            assertThat(codec.decodeJson(utf8(JSON))).isNotNull();
            byte[] utf16le = JSON.getBytes(StandardCharsets.UTF_16LE);
            byte[] utf16WithBom = JSON.getBytes(StandardCharsets.UTF_16);
            byte[] latin1 = JSON.replace("/products/phone", "/café").getBytes(StandardCharsets.ISO_8859_1);
            for (byte[] body : List.of(utf16le, utf16WithBom, latin1)) {
                assertThatThrownBy(() -> codec.decodeJson(body)).isInstanceOf(MalformedEventException.class);
            }
        }

        @Test
        void invalidProtobufBytesAreMalformed() {
            List<byte[]> bodies = List.of(
                    new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF},  // invalid tag / truncated varint
                    new byte[] {0x0A, 0x10, 'a'},                         // length-delimited field truncated
                    utf8(JSON));
            for (byte[] body : bodies) {
                assertThatThrownBy(() -> codec.decodeProtobuf(body))
                        .isInstanceOfAny(MalformedEventException.class, EventValidationException.class);
            }
            assertThatThrownBy(() -> codec.decodeProtobuf(bodies.get(0))).isInstanceOf(MalformedEventException.class);
            assertThatThrownBy(() -> codec.decodeProtobuf(bodies.get(1))).isInstanceOf(MalformedEventException.class);
        }
    }
}
