package com.example.webanalytics.collector.transport;

/** Request body exceeds the limit (413 PAYLOAD_TOO_LARGE). */
public class PayloadTooLargeException extends RuntimeException {

    public PayloadTooLargeException(int maxBytes) {
        super("Request body exceeds " + maxBytes + " bytes");
    }
}
