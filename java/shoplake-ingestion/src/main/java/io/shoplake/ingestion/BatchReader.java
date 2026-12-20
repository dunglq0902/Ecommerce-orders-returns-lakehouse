package io.shoplake.ingestion;

import static io.shoplake.ingestion.BatchCodec.*;
import static io.shoplake.ingestion.BatchContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

public final class BatchReader {
    private static final Pattern DATASET_ID = Pattern.compile("[a-z0-9][a-z0-9_-]{0,62}");
    private static final Pattern SNAPSHOT_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.-]{0,63}");
    private static final Pattern TIMESTAMP_PATTERN = Pattern.compile(
            "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})");
    private static final Set<String> MANIFEST_COMMON = Set.of(
            "schema_version", "dataset_id", "batch_id", "file_name", "checksum", "row_count", "received_at",
            "record_type", "source_system");
    private static final Set<String> EVENT_COMMON = Set.of(
            "schema_version", "dataset_id", "operation", "record_type", "source_system", "source_position",
            "entity_id", "entity_type", "occurred_at", "payload", "source_version", "event_id");
    private static final Set<String> HASH_FIELDS = Set.of(
            "schema_version", "dataset_id", "operation", "record_type", "source_system",
            "entity_id", "entity_type", "occurred_at", "payload", "source_version");

    public Batch read(Path manifestPath) throws IOException {
        Path manifestFile = manifestPath.toRealPath();
        byte[] manifestBytes = readBounded(manifestFile, MANIFEST_LIMIT);
        Batch.Manifest manifest = manifest(JSON.readTree(utf8(manifestBytes)));
        Path dataFile = manifestFile.getParent().resolve(manifest.fileName()).toRealPath();
        require(dataFile.startsWith(manifestFile.getParent()), "file_name resolves outside manifest directory");
        byte[] dataBytes = readBounded(dataFile, DATA_LIMIT);
        require(sha256(dataBytes).equals(manifest.checksum()), dataFile + ": checksum mismatch");
        String[] lines = utf8(dataBytes).split("\n", -1);
        int lineCount = lines[lines.length - 1].isEmpty() ? lines.length - 1 : lines.length;
        require(lineCount == manifest.rowCount(), dataFile + ": row_count mismatch");

        var eventIds = new HashSet<String>();
        var positions = new HashSet<Long>();
        var events = new ArrayList<Batch.Event>(lineCount);
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (int i = 0; i < lineCount; i++) {
            try {
                Batch.Event event = event(JSON.readTree(lines[i]), manifest);
                require(eventIds.add(event.eventId()), "duplicate event_id within batch");
                if (manifest.snapshot()) {
                    require(event.snapshotSequence() == manifest.first() + i, "snapshot sequence is out of order");
                } else {
                    long position = event.sourcePosition();
                    require(positions.add(position), "duplicate source_position within batch");
                    min = Math.min(min, position);
                    max = Math.max(max, position);
                }
                events.add(event);
            } catch (IOException | IllegalArgumentException failure) {
                throw new IllegalArgumentException(dataFile + ": line " + (i + 1) + ": " + failure.getMessage(), failure);
            }
        }
        if (!manifest.snapshot()) {
            require(min == manifest.first() && max == manifest.last(), "manifest CDC position bounds differ from data");
        }
        return new Batch(manifest, manifestBytes, dataBytes, List.copyOf(events));
    }

    private static Batch.Manifest manifest(JsonNode node) {
        String recordType = header(node);
        boolean snapshot = recordType.equals("SNAPSHOT");
        var fields = new HashSet<>(MANIFEST_COMMON);
        fields.addAll(snapshot
                ? Set.of("snapshot_id", "snapshot_high_watermark", "snapshot_row_count",
                        "first_snapshot_sequence", "last_snapshot_sequence")
                : Set.of("first_source_position", "last_source_position"));
        requireFields(node, fields);
        String batchId = text(node, "batch_id");
        require(BATCH_ID.matcher(batchId).matches(), "invalid batch_id");
        String checksum = text(node, "checksum");
        require(SHA_256.matcher(checksum).matches(), "invalid checksum");
        int rows = (int) positive(node, "row_count", ROW_LIMIT);
        String snapshotId = null;
        Long highWatermark = null;
        Long snapshotRows = null;
        long first;
        long last;
        if (snapshot) {
            snapshotId = snapshotId(node);
            JsonNode boundary = node.get("snapshot_high_watermark");
            require(boundary.isIntegralNumber() && boundary.canConvertToLong() && boundary.longValue() >= 0,
                    "snapshot_high_watermark must be a nonnegative long");
            highWatermark = boundary.longValue();
            snapshotRows = positive(node, "snapshot_row_count", Long.MAX_VALUE);
            first = positive(node, "first_snapshot_sequence", snapshotRows);
            last = positive(node, "last_snapshot_sequence", snapshotRows);
            require(last >= first && last - first + 1 == rows, "snapshot sequence range differs from row_count");
        } else {
            first = positive(node, "first_source_position", Long.MAX_VALUE);
            last = positive(node, "last_source_position", Long.MAX_VALUE);
            require(last >= first && last - first + 1 >= rows, "invalid CDC source_position bounds");
        }
        return new Batch.Manifest(text(node, "dataset_id"), batchId, fileName(node), checksum, rows,
                parseTimestamp(node, "received_at"), recordType, snapshotId, highWatermark, snapshotRows, first, last);
    }

    private static Batch.Event event(JsonNode node, Batch.Manifest manifest) throws IOException {
        String recordType = header(node);
        require(recordType.equals(manifest.recordType()) && text(node, "dataset_id").equals(manifest.datasetId()),
                "event dataset or record_type differs from the manifest");
        var fields = new HashSet<>(EVENT_COMMON);
        fields.addAll(manifest.snapshot()
                ? Set.of("snapshot_id", "snapshot_sequence")
                : Set.of("transaction_id", "transaction_sequence", "transaction_event_count"));
        requireFields(node, fields);

        String operation = text(node, "operation");
        String snapshotId = null;
        Long snapshotSequence = null;
        Long sourcePosition = null;
        String transactionId = null;
        Integer transactionSequence = null;
        Integer transactionCount = null;
        if (manifest.snapshot()) {
            require(operation.equals("SNAPSHOT") && node.get("source_position").isNull(), "invalid snapshot envelope");
            snapshotId = snapshotId(node);
            require(snapshotId.equals(manifest.snapshotId()), "snapshot_id differs from the manifest");
            snapshotSequence = positive(node, "snapshot_sequence", manifest.snapshotRows());
        } else {
            require(Set.of("INSERT", "UPDATE", "DELETE").contains(operation), "invalid CDC operation");
            sourcePosition = positive(node, "source_position", Long.MAX_VALUE);
            transactionId = text(node, "transaction_id");
            transactionCount = (int) positive(node, "transaction_event_count", Integer.MAX_VALUE);
            transactionSequence = (int) positive(node, "transaction_sequence", transactionCount);
            require(sourcePosition >= transactionSequence
                            && sourcePosition <= Long.MAX_VALUE - (transactionCount - transactionSequence),
                    "transaction range exceeds BigInt bounds");
        }

        Instant occurredAt = parseTimestamp(node, "occurred_at");
        String entityType = text(node, "entity_type");
        String entityId = text(node, "entity_id");
        String eventId = text(node, "event_id");
        long sourceVersion = positive(node, "source_version", Long.MAX_VALUE);
        JsonNode payload = node.get("payload");
        require(payload.isObject(), "payload must be an object");
        for (String timestamp : Set.of("created_at", "updated_at", "deleted_at", "completed_at", "returned_at")) {
            if (payload.hasNonNull(timestamp)) {
                parseTimestamp(payload, timestamp);
            }
        }
        validatePayload(entityType, entityId, payload);
        require(operation.equals("DELETE") != payload.get("deleted_at").isNull(),
                "deleted_at must be present exactly for a DELETE tombstone");

        var identity = JSON.createObjectNode();
        for (String field : HASH_FIELDS) {
            identity.set(field, node.get(field));
        }
        identity.put("occurred_at", CANONICAL_TIME.format(occurredAt));
        return new Batch.Event(eventId, entityType, entityId, sourceVersion, occurredAt,
                canonicalJson(payload), sha256(canonicalJson(identity).getBytes(StandardCharsets.UTF_8)), operation,
                snapshotId, snapshotSequence, sourcePosition, transactionId, transactionSequence, transactionCount);
    }

    private static String header(JsonNode node) {
        require(node != null && node.isObject(), "expected an object");
        require(positive(node, "schema_version", 2) == 2, "unsupported schema_version");
        require(SOURCE_SYSTEM.equals(text(node, "source_system")), "unsupported source_system");
        require(DATASET_ID.matcher(text(node, "dataset_id")).matches(), "invalid dataset_id");
        String recordType = text(node, "record_type");
        require(Set.of("SNAPSHOT", "CDC").contains(recordType), "invalid record_type");
        return recordType;
    }

    private static String snapshotId(JsonNode node) {
        String value = text(node, "snapshot_id");
        require(SNAPSHOT_ID.matcher(value).matches(), "invalid snapshot_id");
        return value;
    }

    private static Instant parseTimestamp(JsonNode node, String field) {
        require(TIMESTAMP_PATTERN.matcher(text(node, field)).matches(), field + " does not match timestamp rules");
        return timestamp(node, field);
    }
}
