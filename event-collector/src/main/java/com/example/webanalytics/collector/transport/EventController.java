package com.example.webanalytics.collector.transport;

import com.example.webanalytics.collector.application.CollectorMetrics;
import com.example.webanalytics.collector.application.EventIngestionService;
import com.example.webanalytics.collector.application.EventIngestionService.Format;
import com.example.webanalytics.collector.config.CollectorProperties;
import com.example.webanalytics.contracts.proto.WebEvent;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code POST /api/v1/events}: one event per request, JSON or Protobuf (docs/01 §2).
 * The body is read manually (no {@code @RequestBody}) so the size limit applies before any parsing,
 * including chunked requests. 202 is returned only after the Kafka ACK.
 */
@RestController
public class EventController {

    private final EventIngestionService ingestionService;
    private final CollectorMetrics metrics;
    private final int maxBodyBytes;

    public EventController(EventIngestionService ingestionService, CollectorMetrics metrics,
                           CollectorProperties properties) {
        this.ingestionService = ingestionService;
        this.metrics = metrics;
        this.maxBodyBytes = properties.collector().maxBodyBytes();
    }

    @PostMapping("/api/v1/events")
    public ResponseEntity<EventAcceptedResponse> accept(HttpServletRequest request) throws IOException {
        Format format;
        try {
            format = RequestFormats.fromContentType(request.getContentType());
        } catch (UnsupportedMediaTypeException e) {
            metrics.rejected("unknown", "unsupported_media_type");
            throw e;
        }

        byte[] body;
        try {
            body = BoundedBodyReader.read(request.getInputStream(), request.getContentLengthLong(), maxBodyBytes);
        } catch (PayloadTooLargeException e) {
            metrics.rejected(format.tag(), "too_large");
            throw e;
        }

        WebEvent accepted = ingestionService.ingest(format, body);
        return ResponseEntity.accepted().body(new EventAcceptedResponse(accepted.getEventId(), "ACCEPTED"));
    }

    public record EventAcceptedResponse(String eventId, String status) {
    }
}
