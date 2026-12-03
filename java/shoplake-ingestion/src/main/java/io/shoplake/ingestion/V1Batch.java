package io.shoplake.ingestion;

import java.time.Instant;
import java.util.List;

public record V1Batch(Manifest manifest, String sourceUri, List<Event> events) {
    public static final String SOURCE_SYSTEM = "synthetic_shop";

    public V1Batch {
        events = List.copyOf(events);
    }

    public record Manifest(String batchId, String fileName, String checksum, int rowCount, Instant receivedAt) {}

    public record Event(
            String eventId,
            String entityType,
            String entityId,
            long sourceVersion,
            Instant occurredAt,
            String payloadJson,
            String payloadHash) {}
}
