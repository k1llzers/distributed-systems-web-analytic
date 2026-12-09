package com.example.webanalytics.collector.transport;

import static com.example.webanalytics.collector.TestPayloads.JSON;
import static com.example.webanalytics.collector.TestPayloads.PROTOBUF;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.webanalytics.collector.TestPayloads;
import com.example.webanalytics.collector.application.CollectorMetrics;
import com.example.webanalytics.collector.application.EventIngestionService;
import com.example.webanalytics.collector.application.EventPublisher;
import com.example.webanalytics.collector.application.PublishFailedException;
import com.example.webanalytics.collector.application.PublishFailedException.Outcome;
import com.example.webanalytics.collector.config.CollectorConfiguration;
import com.example.webanalytics.contracts.proto.WebEvent;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

/** HTTP contract of the Collector with a stub publisher (no Kafka): docs/01 §2 and §6, T04. */
@WebMvcTest(EventController.class)
@Import({CollectorConfiguration.class, EventIngestionService.class, CollectorMetrics.class,
        EventControllerTest.Metrics.class})
class EventControllerTest {

    @TestConfiguration
    static class Metrics {
        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    @Autowired
    MockMvc mvc;

    @Autowired
    MeterRegistry registry;

    @MockitoBean
    EventPublisher publisher;

    private final WebEvent event = TestPayloads.event(UUID.fromString("11111111-1111-4111-8111-111111111111"), 1);

    @BeforeEach
    void clearMetrics() {
        registry.clear();
    }

    private ResultActions send(String contentType, byte[] body) throws Exception {
        return mvc.perform(post("/api/v1/events").contentType(contentType).content(body));
    }

    @Test
    void validJsonIsAcceptedAfterPublishing() throws Exception {
        send(JSON, TestPayloads.json(event))
                .andExpect(status().isAccepted())
                .andExpect(content().contentTypeCompatibleWith(JSON))
                .andExpect(content().json("{\"eventId\":\"" + event.getEventId() + "\",\"status\":\"ACCEPTED\"}", true));

        ArgumentCaptor<WebEvent> published = ArgumentCaptor.forClass(WebEvent.class);
        verify(publisher).publish(published.capture());
        assertThat(published.getValue()).isEqualTo(event);
        assertThat(registry.counter("collector.events.accepted", "format", "json").count()).isEqualTo(1);
        assertThat(registry.summary("collector.payload.bytes", "format", "json").count()).isEqualTo(1);
    }

    @Test
    void protobufOfTheSameEventPublishesTheSameCanonicalEvent() throws Exception {
        send(PROTOBUF, TestPayloads.protobuf(event))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").value(event.getEventId()));
        ArgumentCaptor<WebEvent> published = ArgumentCaptor.forClass(WebEvent.class);
        verify(publisher).publish(published.capture());
        assertThat(published.getValue()).isEqualTo(event);
    }

    @Test
    void responseEventIdIsCanonicalLowercase() throws Exception {
        WebEvent upper = event.toBuilder().setEventId("AAAAAAAA-BBBB-4CCC-8DDD-EEEEEEEEEEEE").build();
        send(PROTOBUF, upper.toByteArray())
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").value("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"));
    }

    @Test
    void invalidEventIsRejectedWithFieldDetailsAndNotPublished() throws Exception {
        WebEvent invalid = event.toBuilder().setEventId("00000000-0000-0000-0000-000000000000").clearTimestampMs().build();
        send(PROTOBUF, invalid.toByteArray())
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Request validation failed"))
                .andExpect(jsonPath("$.details[*].field").value(org.hamcrest.Matchers.containsInAnyOrder(
                        "eventId", "timestamp")));
        verify(publisher, never()).publish(any());
        assertThat(registry.counter("collector.events.rejected", "format", "protobuf", "reason", "validation").count())
                .isEqualTo(1);
    }

    @Test
    void unknownJsonFieldAndReceivedAtFromClientAreRejected() throws Exception {
        String json = new String(TestPayloads.json(event)).replace("{", "{\"receivedAt\":\"2026-12-07T12:00:00Z\",");
        send(JSON, json.getBytes())
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.details[0].field").value("receivedAt"));
        verify(publisher, never()).publish(any());
    }

    @Test
    void malformedBodiesAreRejected() throws Exception {
        send(JSON, "{not json".getBytes())
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MALFORMED_BODY"))
                .andExpect(jsonPath("$.details").isArray());
        send(PROTOBUF, new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF})
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MALFORMED_BODY"));
        verify(publisher, never()).publish(any());
    }

    @Test
    void oversizedBodyIsRejectedWith413() throws Exception {
        byte[] body = new byte[16385];
        send(PROTOBUF, body)
                .andExpect(status().isPayloadTooLarge())
                .andExpect(jsonPath("$.code").value("PAYLOAD_TOO_LARGE"));
        verify(publisher, never()).publish(any());
    }

    @Test
    void unsupportedOrMissingContentTypeIsRejectedWith415() throws Exception {
        send("text/plain", TestPayloads.json(event))
                .andExpect(status().isUnsupportedMediaType())
                .andExpect(jsonPath("$.code").value("UNSUPPORTED_MEDIA_TYPE"));
        mvc.perform(post("/api/v1/events").content(TestPayloads.json(event)))
                .andExpect(status().isUnsupportedMediaType())
                .andExpect(jsonPath("$.code").value("UNSUPPORTED_MEDIA_TYPE"));
        verify(publisher, never()).publish(any());
    }

    @Test
    void missingKafkaAckGives503() throws Exception {
        doThrow(new PublishFailedException(Outcome.TIMEOUT, new TimeoutException())).when(publisher).publish(any());
        send(JSON, TestPayloads.json(event))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("KAFKA_UNAVAILABLE"));
        assertThat(registry.counter("collector.publish.errors", "format", "json", "outcome", "timeout").count())
                .isEqualTo(1);
        assertThat(registry.find("collector.events.accepted").counters()).isEmpty();
    }

    @Test
    void unexpectedErrorGives500WithoutInternals() throws Exception {
        doThrow(new IllegalStateException("secret internal detail")).when(publisher).publish(any());
        send(JSON, TestPayloads.json(event))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value("INTERNAL_ERROR"))
                .andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("secret"))));
    }

    @Test
    void errorResponsesDoNotEchoThePayload() throws Exception {
        WebEvent invalid = event.toBuilder().setPagePath("no-leading-slash-secret").build();
        send(PROTOBUF, invalid.toByteArray())
                .andExpect(status().isBadRequest())
                .andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("secret"))));
    }

    @Test
    void otherMethodsAndPathsUseTheErrorFormat() throws Exception {
        mvc.perform(get("/api/v1/events"))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(jsonPath("$.code").value("METHOD_NOT_ALLOWED"));
        mvc.perform(post("/api/v1/nope").contentType(JSON).content("{}"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }
}
