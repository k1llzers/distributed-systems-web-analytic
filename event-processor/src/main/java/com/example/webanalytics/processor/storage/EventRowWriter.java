package com.example.webanalytics.processor.storage;

import com.example.webanalytics.contracts.proto.IngestedEvent;
import java.util.List;

/** Synchronously stores one poll batch; returns only after the storage acknowledged every row. */
public interface EventRowWriter {

    /** @throws EventWriteException if the batch was not (or not provably) stored */
    void write(List<IngestedEvent> batch);
}
