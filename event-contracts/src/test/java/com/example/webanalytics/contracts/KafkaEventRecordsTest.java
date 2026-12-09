package com.example.webanalytics.contracts;

import static com.example.webanalytics.contracts.TestEvents.CLOCK;
import static com.example.webanalytics.contracts.TestEvents.NOW;
import static com.example.webanalytics.contracts.TestEvents.VISITOR_ID;
import static com.example.webanalytics.contracts.TestEvents.WEBSITE_ID;
import static com.example.webanalytics.contracts.TestEvents.protoEvent;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import java.time.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class KafkaEventRecordsTest {

    private final WebEvent canonical = new WebEventCodec(CLOCK).decodeProtobuf(protoEvent().build().toByteArray());

    @Test
    void keyIsWebsiteIdColonVisitorIdInLowercase() {
        WebEvent upper = new WebEventCodec(CLOCK).decodeProtobuf(protoEvent()
                .setWebsiteId(WEBSITE_ID.toUpperCase())
                .setVisitorId(VISITOR_ID.toUpperCase())
                .build().toByteArray());
        assertThat(KafkaEventRecords.key(canonical)).isEqualTo(WEBSITE_ID + ":" + VISITOR_ID);
        assertThat(KafkaEventRecords.key(upper)).isEqualTo(KafkaEventRecords.key(canonical));
    }

    @Test
    void receivedAtComesFromTheServerClock() {
        IngestedEvent ingested = KafkaEventRecords.ingest(canonical, CLOCK);
        assertThat(ingested.getReceivedAtMs()).isEqualTo(NOW.toEpochMilli());
        assertThat(ingested.getEvent()).isEqualTo(canonical);
    }

    @Test
    void retryKeepsTheLogicalEventButMayHaveANewReceivedAt() {
        IngestedEvent first = KafkaEventRecords.ingest(canonical, CLOCK);
        IngestedEvent retry = KafkaEventRecords.ingest(canonical, Clock.offset(CLOCK, Duration.ofSeconds(3)));
        assertThat(retry.getEvent()).isEqualTo(first.getEvent());
        assertThat(retry.getReceivedAtMs()).isEqualTo(first.getReceivedAtMs() + 3000);
    }

    @Test
    void valueBytesRoundTrip() {
        IngestedEvent ingested = KafkaEventRecords.ingest(canonical, CLOCK);
        byte[] value = KafkaEventRecords.value(ingested);
        assertThat(KafkaEventRecords.decode(KafkaEventRecords.key(canonical), value)).isEqualTo(ingested);
    }

    @Test
    void timestampIsCheckedAgainstReceivedAtNotTheCurrentTime() {
        // Event 4 minutes ahead of the server clock at ingestion: valid then, and still valid
        // when the record is replayed much later.
        WebEvent ahead = new WebEventCodec(CLOCK).decodeProtobuf(
                protoEvent().setTimestampMs(NOW.plus(Duration.ofMinutes(4)).toEpochMilli()).build().toByteArray());
        IngestedEvent ingested = KafkaEventRecords.ingest(ahead, CLOCK);
        assertThat(KafkaEventRecords.decode(KafkaEventRecords.key(ahead), ingested.toByteArray()))
                .isEqualTo(ingested);

        // Same event but receivedAt 2 minutes earlier: now more than 5 minutes ahead -> invalid.
        IngestedEvent tooEarly = ingested.toBuilder()
                .setReceivedAtMs(NOW.minus(Duration.ofMinutes(2)).toEpochMilli()).build();
        assertThatThrownBy(() -> KafkaEventRecords.decode(KafkaEventRecords.key(ahead), tooEarly.toByteArray()))
                .isInstanceOf(InvalidKafkaRecordException.class);
    }

    @Test
    void rejectsRecordsTheCollectorCannotProduce() {
        String key = KafkaEventRecords.key(canonical);
        IngestedEvent valid = KafkaEventRecords.ingest(canonical, CLOCK);

        assertInvalidRecord(key, null);
        assertInvalidRecord(key, new byte[] {(byte) 0xFF, (byte) 0xFF});
        assertInvalidRecord(key, "{\"json\":true}".getBytes());
        assertInvalidRecord(key, valid.toBuilder().clearEvent().build().toByteArray());
        assertInvalidRecord(key, valid.toBuilder().clearReceivedAtMs().build().toByteArray());
        assertInvalidRecord(key, valid.toBuilder().setReceivedAtMs(-1).build().toByteArray());
        assertInvalidRecord(key, valid.toBuilder()
                .setEvent(canonical.toBuilder().setEventId("not-a-uuid")).build().toByteArray());
        // valid but not canonical: uppercase UUID, missing country default
        assertInvalidRecord(key, valid.toBuilder()
                .setEvent(canonical.toBuilder().setEventId("AAAAAAAA-BBBB-4CCC-8DDD-EEEEEEEEEEEE")).build().toByteArray());
        assertInvalidRecord(key, valid.toBuilder()
                .setEvent(canonical.toBuilder().clearCountry()).build().toByteArray());
        // wrong or missing key
        assertInvalidRecord(WEBSITE_ID, valid.toByteArray());
        assertInvalidRecord(null, valid.toByteArray());
    }

    private static void assertInvalidRecord(String key, byte[] value) {
        assertThatThrownBy(() -> KafkaEventRecords.decode(key, value))
                .isInstanceOf(InvalidKafkaRecordException.class);
    }
}
