package io.shoplake.ingestion;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.data.IcebergGenerics;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.types.Types;

final class V2Bronze {
    private static final Schema SCHEMA = new Schema(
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

    V2Bronze(Catalog catalog, SupportsNamespaces namespaces, String namespace, String datasetId, String warehouseKey) {
        var properties = Map.of(
                "format-version", "2", "write.parquet.compression-codec", "zstd",
                "shoplake.dataset-id", datasetId, "shoplake.warehouse-key", warehouseKey);
        table = loadOrCreate(catalog, namespaces, TableIdentifier.of(namespace, "events"), properties);
        requireCompatible(table);
        if (!datasetId.equals(table.properties().get("shoplake.dataset-id"))
                || !warehouseKey.equals(table.properties().get("shoplake.warehouse-key"))) {
            throw new IllegalStateException("Bronze table is bound to a different dataset or warehouse");
        }
    }

    private static void requireCompatible(Table table) {
        if (!table.spec().isUnpartitioned()) {
            throw new IllegalArgumentException("V2 ingestion requires an unpartitioned Bronze table");
        }
        for (Types.NestedField expected : SCHEMA.columns()) {
            Types.NestedField actual = table.schema().findField(expected.name());

            if (!expected.equals(actual)) {
                throw new IllegalArgumentException("Incompatible Bronze field " + expected.name());
            }
        }
    }

    private static Table loadOrCreate(Catalog catalog, SupportsNamespaces namespaces, TableIdentifier identifier,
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

    @FunctionalInterface
    interface CommitBarrier {
        void ready() throws SQLException;
    }

    void append(V2CommitGroup group, Map<String, V2RawStore.Location> locations, CommitBarrier barrier)
            throws IOException, SQLException {
        String path = table.locationProvider().newDataLocation(group.groupId() + "-" + UUID.randomUUID() + ".parquet");
        var appender = new GenericAppenderFactory(table.schema(), table.spec())
                .setAll(table.properties()).newAppender(table.io().newOutputFile(path), FileFormat.PARQUET);
        var now = Instant.now().atOffset(ZoneOffset.UTC);
        try (appender) {
            for (V2Batch batch : group.batches()) {
                var manifest = batch.manifest();
                String source = locations.get(manifest.batchId()).data();
                long row = 0;
                for (V2Batch.Event event : batch.events()) {
                    var record = GenericRecord.create(table.schema());
                    record.setField("batch_id", manifest.batchId());
                    record.setField("source_row", ++row);
                    record.setField("source_uri", source);
                    record.setField("event_id", event.eventId());
                    record.setField("entity_type", event.entityType());
                    record.setField("entity_id", event.entityId());
                    record.setField("source_version", event.sourceVersion());
                    record.setField("schema_version", 2);
                    record.setField("payload_json", event.payloadJson());
                    record.setField("payload_hash", event.payloadHash());
                    record.setField("occurred_at", event.occurredAt().atOffset(ZoneOffset.UTC));
                    record.setField("received_at", manifest.receivedAt().atOffset(ZoneOffset.UTC));
                    record.setField("ingested_at", now);
                    record.setField("source_system", BatchSupport.SOURCE_SYSTEM);
                    record.setField("batch_checksum", manifest.checksum());
                    record.setField("dataset_id", manifest.datasetId());
                    record.setField("source_position", event.sourcePosition());
                    record.setField("transaction_id", event.transactionId());
                    record.setField("transaction_sequence", event.transactionSequence());
                    record.setField("transaction_event_count", event.transactionEventCount());
                    record.setField("operation", event.operation());
                    record.setField("record_type", manifest.recordType());
                    record.setField("commit_group_id", group.groupId());
                    record.setField("snapshot_id", event.snapshotId());
                    record.setField("snapshot_sequence", event.snapshotSequence());
                    appender.add(record);
                }
            }
        }
        var file = DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(appender.length()).withMetrics(appender.metrics())
                .withSplitOffsets(appender.splitOffsets()).build();
        var append = table.newAppend().appendFile(file)
                .set("dataset_id", group.datasetId())
                .set("commit_group_id", group.groupId())
                .set("group_hash", group.checksum())
                .set("source_rows", String.valueOf(group.rows()));
        barrier.ready();
        append.commit();
    }

    OptionalLong findAndVerify(V2Control.Intent intent, List<V2Batch> batches,
                               Map<String, V2RawStore.Location> locations, boolean entireGroup) throws IOException {
        table.refresh();
        Long snapshotId = null;
        for (var snapshot : table.snapshots()) {
            var summary = snapshot.summary();
            if (summary != null && intent.id().equals(summary.get("commit_group_id"))) {
                if (snapshotId != null || !intent.checksum().equals(summary.get("group_hash"))
                        || !batches.getFirst().manifest().datasetId().equals(summary.get("dataset_id"))
                        || !String.valueOf(intent.rows()).equals(summary.get("source_rows"))) {
                    throw new IllegalStateException("Conflicting snapshot summary for " + intent.id());
                }
                snapshotId = snapshot.snapshotId();
            }
        }
        if (snapshotId == null) {
            return OptionalLong.empty();
        }
        if (intent.snapshotId() != null && !intent.snapshotId().equals(snapshotId)) {
            throw new IllegalStateException("Control and Iceberg snapshot IDs differ for " + intent.id());
        }

        record BatchRow(String batch, long row) {}
        var expected = new HashMap<BatchRow, V2Batch.Event>();
        var manifests = new HashMap<String, V2Batch.Manifest>();
        for (V2Batch batch : batches) {
            String batchId = batch.manifest().batchId();
            manifests.put(batchId, batch.manifest());
            for (int i = 0; i < batch.events().size(); i++) {
                expected.put(new BatchRow(batchId, i + 1L), batch.events().get(i));
            }
        }
        var filter = Expressions.equal("commit_group_id", intent.id());
        var selected = entireGroup ? filter : Expressions.and(filter, Expressions.in("batch_id", manifests.keySet()));
        try (var output = IcebergGenerics.read(table).useSnapshot(snapshotId).where(selected).build()) {
            for (var row : output) {
                String batchId = (String) row.getField("batch_id");
                var manifest = manifests.get(batchId);
                var event = expected.remove(new BatchRow(batchId, (Long) row.getField("source_row")));
                if (event == null || !matches(row, manifest, event, locations.get(batchId).data())) {
                    throw new IllegalStateException("Committed Bronze row differs from source for " + intent.id());
                }
            }
        }
        if (!expected.isEmpty()) {
            throw new IllegalStateException("Committed Bronze rows are incomplete for " + intent.id());
        }
        return OptionalLong.of(snapshotId);
    }

    private static boolean matches(org.apache.iceberg.data.Record row, V2Batch.Manifest manifest,
                                   V2Batch.Event event, String sourceUri) {
        return Objects.equals(row.getField("dataset_id"), manifest.datasetId())
                && Objects.equals(row.getField("batch_checksum"), manifest.checksum())
                && Objects.equals(row.getField("source_uri"), sourceUri)
                && Objects.equals(row.getField("source_system"), BatchSupport.SOURCE_SYSTEM)
                && Objects.equals(row.getField("record_type"), manifest.recordType())
                && Objects.equals(row.getField("schema_version"), 2)
                && Objects.equals(row.getField("event_id"), event.eventId())
                && Objects.equals(row.getField("entity_type"), event.entityType())
                && Objects.equals(row.getField("entity_id"), event.entityId())
                && Objects.equals(row.getField("source_version"), event.sourceVersion())
                && Objects.equals(row.getField("payload_json"), event.payloadJson())
                && Objects.equals(row.getField("payload_hash"), event.payloadHash())
                && Objects.equals(row.getField("occurred_at"), event.occurredAt().atOffset(ZoneOffset.UTC))
                && Objects.equals(row.getField("received_at"), manifest.receivedAt().atOffset(ZoneOffset.UTC))
                && Objects.equals(row.getField("operation"), event.operation())
                && Objects.equals(row.getField("snapshot_id"), event.snapshotId())
                && Objects.equals(row.getField("snapshot_sequence"), event.snapshotSequence())
                && Objects.equals(row.getField("source_position"), event.sourcePosition())
                && Objects.equals(row.getField("transaction_id"), event.transactionId())
                && Objects.equals(row.getField("transaction_sequence"), event.transactionSequence())
                && Objects.equals(row.getField("transaction_event_count"), event.transactionEventCount());
    }
}
