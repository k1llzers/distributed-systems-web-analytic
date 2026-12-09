package com.example.webanalytics.collector.application;

import com.example.webanalytics.contracts.proto.WebEvent;

/** Publishes one canonical event and returns only after the broker acknowledged it. */
public interface EventPublisher {

    /** @throws PublishFailedException if there is no ACK (error or timeout) */
    void publish(WebEvent canonicalEvent);
}
