package com.example.webanalytics.collector.transport;

/** Content-Type is missing, invalid or not supported (415 UNSUPPORTED_MEDIA_TYPE). */
public class UnsupportedMediaTypeException extends RuntimeException {

    public UnsupportedMediaTypeException(String message) {
        super(message);
    }
}
