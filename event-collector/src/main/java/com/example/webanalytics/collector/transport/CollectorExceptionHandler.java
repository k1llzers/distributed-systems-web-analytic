package com.example.webanalytics.collector.transport;

import com.example.webanalytics.collector.application.PublishFailedException;
import com.example.webanalytics.contracts.EventValidationException;
import com.example.webanalytics.contracts.MalformedEventException;
import jakarta.servlet.ServletException;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.ErrorResponse;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Centralized mapping of failures to the error contract of docs/01 §6. */
@RestControllerAdvice
public class CollectorExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(CollectorExceptionHandler.class);

    @ExceptionHandler(EventValidationException.class)
    ResponseEntity<ApiError> validation(EventValidationException e) {
        return respond(HttpStatus.BAD_REQUEST,
                new ApiError("VALIDATION_ERROR", "Request validation failed", e.errors()));
    }

    @ExceptionHandler(MalformedEventException.class)
    ResponseEntity<ApiError> malformed(MalformedEventException e) {
        // The message is a fixed description such as "Body is not valid JSON", never content.
        return respond(HttpStatus.BAD_REQUEST, ApiError.of("MALFORMED_BODY", e.getMessage()));
    }

    @ExceptionHandler(PayloadTooLargeException.class)
    ResponseEntity<ApiError> tooLarge(PayloadTooLargeException e) {
        return respond(HttpStatus.PAYLOAD_TOO_LARGE, ApiError.of("PAYLOAD_TOO_LARGE", e.getMessage()));
    }

    @ExceptionHandler(UnsupportedMediaTypeException.class)
    ResponseEntity<ApiError> unsupportedMediaType(UnsupportedMediaTypeException e) {
        return respond(HttpStatus.UNSUPPORTED_MEDIA_TYPE, ApiError.of("UNSUPPORTED_MEDIA_TYPE", e.getMessage()));
    }

    @ExceptionHandler(PublishFailedException.class)
    ResponseEntity<ApiError> kafkaUnavailable(PublishFailedException e) {
        return respond(HttpStatus.SERVICE_UNAVAILABLE, ApiError.of("KAFKA_UNAVAILABLE",
                "Event publication was not acknowledged; retry with the same eventId"));
    }

    /** Body could not be read, e.g. the client aborted the upload. */
    @ExceptionHandler(IOException.class)
    ResponseEntity<ApiError> unreadableBody(IOException e) {
        log.debug("Request body could not be read: {}", e.getClass().getSimpleName());
        return respond(HttpStatus.BAD_REQUEST, ApiError.of("MALFORMED_BODY", "Request body could not be read"));
    }

    /** Spring MVC errors outside the contract table (unknown path 404, wrong method 405, ...). */
    @ExceptionHandler(ServletException.class)
    ResponseEntity<ApiError> framework(ServletException e) {
        if (e instanceof ErrorResponse errorResponse) {
            HttpStatusCode status = errorResponse.getStatusCode();
            HttpStatus known = HttpStatus.resolve(status.value());
            String code = known != null ? known.name() : "HTTP_" + status.value();
            String message = known != null ? known.getReasonPhrase() : "Request failed";
            return respond(status, ApiError.of(code, message));
        }
        return internal(e);
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<ApiError> internal(Exception e) {
        log.error("Unexpected error while handling an event request", e);
        return respond(HttpStatus.INTERNAL_SERVER_ERROR, ApiError.of("INTERNAL_ERROR", "Internal error"));
    }

    private static ResponseEntity<ApiError> respond(HttpStatusCode status, ApiError error) {
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON).body(error);
    }
}
