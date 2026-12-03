package io.shoplake.ingestion;

import java.time.Instant;
import java.util.List;

public record V2Batch(Manifest manifest, byte[] manifestBytes, byte[] dataBytes, List<Event> events) {
    public record Manifest(String datasetId, String batchId, String fileName, String checksum, int rowCount,
                           Instant receivedAt, String recordType, String snapshotId, Long highWatermark,
                           Long snapshotRows, long first, long last) {
        public boolean snapshot() {
            return "SNAPSHOT".equals(recordType);
        }
    }

    public record Event(String eventId, String entityType, String entityId, long sourceVersion,
                        Instant occurredAt, String payloadJson, String payloadHash, String operation,
                        String snapshotId, Long snapshotSequence, Long sourcePosition,
                        String transactionId, Integer transactionSequence, Integer transactionEventCount) {}
}
