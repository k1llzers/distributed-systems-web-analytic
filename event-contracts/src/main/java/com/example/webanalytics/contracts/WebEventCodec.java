package com.example.webanalytics.contracts;

import com.example.webanalytics.contracts.proto.WebEvent;
import java.time.Clock;
import java.util.List;
import java.util.Objects;

/**
 * Entry point for the Collector: decodes an HTTP body of either supported format into the
 * same canonical {@link WebEvent}. The clock (UTC) provides the "server now" bound for timestamps.
 */
public final class WebEventCodec {

    public static final String JSON = "application/json";
    public static final String PROTOBUF = "application/x-protobuf";

    private final Clock clock;

    public WebEventCodec(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * @throws MalformedEventException  body is not a JSON object
     * @throws EventValidationException the event violates the contract
     */
    public WebEvent decodeJson(byte[] body) {
        WebEventJsonMapper.Decoded decoded = WebEventJsonMapper.decode(body);
        return WebEventValidator.validate(decoded.raw(), clock.instant(), decoded.errors());
    }

    /**
     * @throws MalformedEventException  body is not a serialized {@code WebEvent}
     * @throws EventValidationException the event violates the contract
     */
    public WebEvent decodeProtobuf(byte[] body) {
        return WebEventValidator.validate(WebEventProtobufMapper.decode(body), clock.instant(), List.of());
    }
}
