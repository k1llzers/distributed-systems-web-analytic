package com.example.webanalytics.collector.transport;

import com.example.webanalytics.collector.application.EventIngestionService.Format;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import org.springframework.http.InvalidMediaTypeException;
import org.springframework.http.MediaType;

/** Chooses the body format from Content-Type only (no content sniffing), docs/01 §2. */
final class RequestFormats {

    static final MediaType PROTOBUF = MediaType.parseMediaType("application/x-protobuf");

    private RequestFormats() {
    }

    static Format fromContentType(String contentType) {
        if (contentType == null || contentType.isBlank()) {
            throw new UnsupportedMediaTypeException("Content-Type is required");
        }
        MediaType mediaType;
        try {
            mediaType = MediaType.parseMediaType(contentType);
        } catch (InvalidMediaTypeException e) {
            throw new UnsupportedMediaTypeException("Content-Type is invalid");
        }
        if (mediaType.equalsTypeAndSubtype(MediaType.APPLICATION_JSON)) {
            Charset charset;
            try {
                charset = mediaType.getCharset();
            } catch (IllegalArgumentException e) {
                throw new UnsupportedMediaTypeException("Only UTF-8 JSON is supported");
            }
            if (charset != null && !charset.equals(StandardCharsets.UTF_8)) {
                throw new UnsupportedMediaTypeException("Only UTF-8 JSON is supported");
            }
            return Format.JSON;
        }
        if (mediaType.equalsTypeAndSubtype(PROTOBUF)) {
            return Format.PROTOBUF;
        }
        throw new UnsupportedMediaTypeException("Supported Content-Type: application/json, application/x-protobuf");
    }
}
