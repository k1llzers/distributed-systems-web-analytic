package com.example.webanalytics.contracts;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.webanalytics.contracts.proto.DeviceType;
import com.example.webanalytics.contracts.proto.EventType;
import com.example.webanalytics.contracts.proto.IngestedEvent;
import com.example.webanalytics.contracts.proto.WebEvent;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Guards the wire contract of docs/01 §3: names, field numbers, enum numbers, presence. */
class ProtoContractTest {

    @Test
    void webEventFieldNumbers() {
        assertThat(fields(WebEvent.getDescriptor())).containsExactly(
                Map.entry("event_id", 1), Map.entry("website_id", 2), Map.entry("visitor_id", 3),
                Map.entry("session_id", 4), Map.entry("event_type", 5), Map.entry("page_path", 6),
                Map.entry("country", 7), Map.entry("device_type", 8), Map.entry("timestamp_ms", 9));
        assertThat(WebEvent.getDescriptor().findFieldByName("timestamp_ms").hasPresence()).isTrue();
        assertThat(WebEvent.getDescriptor().getFile().getPackage()).isEqualTo("webanalytics.v1");
    }

    @Test
    void ingestedEventFieldNumbers() {
        assertThat(fields(IngestedEvent.getDescriptor()))
                .containsExactly(Map.entry("event", 1), Map.entry("received_at_ms", 2));
        assertThat(IngestedEvent.getDescriptor().findFieldByName("received_at_ms").hasPresence()).isTrue();
    }

    @Test
    void enumNumbers() {
        assertThat(values(EventType.getDescriptor())).containsExactly(
                Map.entry("EVENT_TYPE_UNSPECIFIED", 0), Map.entry("PAGE_VIEW", 1), Map.entry("CLICK", 2),
                Map.entry("SESSION_START", 3), Map.entry("SESSION_END", 4), Map.entry("PURCHASE", 5));
        assertThat(values(DeviceType.getDescriptor())).containsExactly(
                Map.entry("UNKNOWN", 0), Map.entry("DESKTOP", 1), Map.entry("MOBILE", 2), Map.entry("TABLET", 3));
    }

    private static Map<String, Integer> fields(Descriptor descriptor) {
        Map<String, Integer> result = new LinkedHashMap<>();
        descriptor.getFields().forEach(f -> result.put(f.getName(), f.getNumber()));
        return result;
    }

    private static Map<String, Integer> values(EnumDescriptor descriptor) {
        Map<String, Integer> result = new LinkedHashMap<>();
        descriptor.getValues().forEach(v -> result.put(v.getName(), v.getNumber()));
        return result;
    }
}
