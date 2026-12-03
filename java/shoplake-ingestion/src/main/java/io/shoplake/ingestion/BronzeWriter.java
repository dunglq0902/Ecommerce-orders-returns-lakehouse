package io.shoplake.ingestion;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.BitSet;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types;

public final class BronzeWriter {
    public static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "batch_id", Types.StringType.get()),
            Types.NestedField.required(2, "source_row", Types.LongType.get()),
            Types.NestedField.required(3, "source_uri", Types.StringType.get()),
            Types.NestedField.required(4, "event_id", Types.StringType.get()),
            Types.NestedField.required(5, "entity_type", Types.StringType.get()),
            Types.NestedField.required(6, "entity_id", Types.StringType.get()),
            Types.NestedField.required(7, "source_version", Types.LongType.get()),
            Types.NestedField.required(8, "schema_version", Types.IntegerType.get()),
            Types.NestedField.required(9, "payload_json", Types.StringType.get()),
            Types.NestedField.required(10, "payload_hash", Types.StringType.get()),
            Types.NestedField.required(11, "occurred_at", Types.TimestampType.withZone()),
            Types.NestedField.required(12, "received_at", Types.TimestampType.withZone()),
            Types.NestedField.required(13, "ingested_at", Types.TimestampType.withZone()),
            Types.NestedField.required(14, "source_system", Types.StringType.get()),
            Types.NestedField.required(15, "batch_checksum", Types.StringType.get()),
            Types.NestedField.optional(16, "dataset_id", Types.StringType.get()),
            Types.NestedField.optional(17, "source_position", Types.LongType.get()),
            Types.NestedField.optional(18, "transaction_id", Types.StringType.get()),
            Types.NestedField.optional(19, "transaction_sequence", Types.IntegerType.get()),
            Types.NestedField.optional(20, "transaction_event_count", Types.IntegerType.get()),
            Types.NestedField.optional(21, "operation", Types.StringType.get()),
            Types.NestedField.optional(22, "record_type", Types.StringType.get()),
            Types.NestedField.optional(23, "commit_group_id", Types.StringType.get()),
            Types.NestedField.optional(24, "snapshot_id", Types.StringType.get()),
            Types.NestedField.optional(25, "snapshot_sequence", Types.LongType.get()));

    private final Table table;

    public BronzeWriter(Catalog catalog, SupportsNamespaces namespaces, String namespace, String tableName) {
        if (!namespace.matches("[a-z][a-z0-9_]*") || !tableName.matches("[a-z][a-z0-9_]*")) {
            throw new IllegalArgumentException("Invalid Bronze namespace or table name");
        }
        table = loadOrCreate(catalog, namespaces, TableIdentifier.of(namespace, tableName), Map.of(
                "format-version", "2", "write.parquet.compression-codec", "zstd"));
        requireCompatible(table);
    }

    static void requireCompatible(Table table) {
        if (!table.spec().isUnpartitioned()) {
            throw new IllegalArgumentException("R1 v1 compatibility writer requires an unpartitioned Bronze table");
        }
        for (Types.NestedField expected : SCHEMA.columns()) {
            Types.NestedField actual = table.schema().findField(expected.name());

            if (!expected.equals(actual)) {
                throw new IllegalArgumentException("Incompatible Bronze field " + expected.name());
            }
        }
    }

    public record Result(String batchId, int rows, long snapshotId, boolean replayed) {}

    static Table loadOrCreate(Catalog catalog, SupportsNamespaces namespaces, TableIdentifier identifier,
                              Map<String, String> tableProperties) {
        try {
            return catalog.loadTable(identifier);
        } catch (NoSuchTableException absent) {
            Namespace namespace = identifier.namespace();
            if (!namespaces.namespaceExists(namespace)) {
                try {
                    namespaces.createNamespace(namespace);
                } catch (AlreadyExistsException concurrentCreate) {
                    // Another initializer created the namespace.
                }
            }
            try {
                return catalog.createTable(identifier, SCHEMA, PartitionSpec.unpartitioned(), tableProperties);
            } catch (AlreadyExistsException concurrentCreate) {
                return catalog.loadTable(identifier);
            }
        }
    }

    /** The caller serializes all writes targeting this table. */
    public Result append(V1Batch batch, String runId, Instant startedAt) throws IOException {
        var manifest = batch.manifest();
        table.refresh();
        if (reconcile(batch)) {
            return new Result(manifest.batchId(), manifest.rowCount(), snapshotId(manifest).orElseThrow(), true);
        }

        String location = table.locationProvider().newDataLocation(UUID.randomUUID() + ".parquet");
        var appender = new GenericAppenderFactory(table.schema(), table.spec())
                .setAll(table.properties()).newAppender(table.io().newOutputFile(location), FileFormat.PARQUET);
        try (appender) {
            int sourceRow = 1;
            for (V1Batch.Event event : batch.events()) {
                GenericRecord record = GenericRecord.create(table.schema());
                record.setField("batch_id", manifest.batchId());
                record.setField("source_row", (long) sourceRow++);
                record.setField("source_uri", batch.sourceUri());
                record.setField("event_id", event.eventId());
                record.setField("entity_type", event.entityType());
                record.setField("entity_id", event.entityId());
                record.setField("source_version", event.sourceVersion());
                record.setField("schema_version", 1);
                record.setField("payload_json", event.payloadJson());
                record.setField("payload_hash", event.payloadHash());
                record.setField("occurred_at", event.occurredAt().atOffset(ZoneOffset.UTC));
                record.setField("received_at", manifest.receivedAt().atOffset(ZoneOffset.UTC));
                record.setField("ingested_at", startedAt.atOffset(ZoneOffset.UTC));
                record.setField("source_system", V1Batch.SOURCE_SYSTEM);
                record.setField("batch_checksum", manifest.checksum());
                appender.add(record);
            }
        }

        var file = DataFiles.builder(table.spec())
                .withPath(location)
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(appender.length())
                .withMetrics(appender.metrics())
                .withSplitOffsets(appender.splitOffsets())
                .build();
        try {
            table.newAppend().appendFile(file)
                    .set("batch_id", manifest.batchId())
                    .set("batch_checksum", manifest.checksum())
                    .set("pipeline_run_id", runId)
                    .commit();
        } catch (CommitStateUnknownException unknown) {
            // The data file may already be referenced. Never append again or delete it here.
            table.refresh();
            if (!reconcile(batch) || snapshotId(manifest).isEmpty()) {
                throw unknown;
            }
        }

        table.refresh();
        if (!reconcile(batch)) {
            throw new IllegalStateException("Committed batch was not found in Bronze: " + manifest.batchId());
        }
        return new Result(manifest.batchId(), manifest.rowCount(), snapshotId(manifest).orElseThrow(), false);
    }

    private boolean reconcile(V1Batch batch) throws IOException {
        V1Batch.Manifest manifest = batch.manifest();
        var seen = new BitSet(manifest.rowCount());
        try (var records = IcebergGenerics.read(table)
                .where(Expressions.equal("batch_id", manifest.batchId()))
                .select("source_row", "batch_checksum", "event_id", "payload_hash")
                .build()) {
            for (var row : records) {
                long sourceRow = (Long) row.getField("source_row");
                if (sourceRow < 1 || sourceRow > manifest.rowCount() || seen.get((int) sourceRow - 1)) {
                    throw conflict(manifest);
                }
                V1Batch.Event expected = batch.events().get((int) sourceRow - 1);
                if (!Objects.equals(manifest.checksum(), row.getField("batch_checksum"))
                        || !Objects.equals(expected.eventId(), row.getField("event_id"))
                        || !Objects.equals(expected.payloadHash(), row.getField("payload_hash"))) {
                    throw conflict(manifest);
                }
                seen.set((int) sourceRow - 1);
            }
        }
        if (seen.isEmpty()) {
            return false;
        }
        if (seen.cardinality() != manifest.rowCount()) {
            throw conflict(manifest);
        }
        return true;
    }

    private OptionalLong snapshotId(V1Batch.Manifest manifest) {
        for (var snapshot : table.snapshots()) {
            var summary = snapshot.summary();
            if (summary != null
                    && manifest.batchId().equals(summary.get("batch_id"))
                    && manifest.checksum().equals(summary.get("batch_checksum"))) {
                return OptionalLong.of(snapshot.snapshotId());
            }
        }
        return OptionalLong.empty();
    }

    private static IllegalStateException conflict(V1Batch.Manifest manifest) {
        return new IllegalStateException("Bronze batch checksum/count/row identity mismatch: " + manifest.batchId());
    }
}
