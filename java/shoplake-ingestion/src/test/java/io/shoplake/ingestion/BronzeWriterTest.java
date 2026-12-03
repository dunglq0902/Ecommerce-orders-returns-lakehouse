package io.shoplake.ingestion;

import static io.shoplake.ingestion.V1BatchReaderTest.FIXTURES;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.data.Record;
import org.junit.jupiter.api.Test;

class BronzeWriterTest {
    @Test
    void appendsV1ParquetAndReconcilesImmutableBatch() throws Exception {
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("compat", Map.of("warehouse", "memory://warehouse",
                    "io-impl", InMemoryFileIO.class.getName()));
            var writer = new BronzeWriter(catalog, catalog, "compat_bronze", "events");
            var batch = new V1BatchReader().read(FIXTURES.resolve("B01.manifest.json"));
            var startedAt = Instant.parse("2026-12-04T00:00:00Z");

            var result = writer.append(batch, "first", startedAt);
            assertFalse(result.replayed());
            assertEquals(8, result.rows());

            var replay = new BronzeWriter(catalog, catalog, "compat_bronze", "events")
                    .append(batch, "second", startedAt);
            assertTrue(replay.replayed());
            assertEquals(result.snapshotId(), replay.snapshotId());

            var table = catalog.loadTable(TableIdentifier.of("compat_bronze", "events"));
            try (var input = IcebergGenerics.read(table).build()) {
                var rows = new ArrayList<Record>();
                input.forEach(rows::add);
                assertEquals(8, rows.size());
                for (var row : rows) {
                    var event = batch.events().get((int) ((long) (Long) row.getField("source_row") - 1));
                    assertEquals(event.eventId(), row.getField("event_id"));
                    assertEquals(event.payloadJson(), row.getField("payload_json"));
                    assertEquals(event.payloadHash(), row.getField("payload_hash"));
                    assertNull(row.getField("source_position"));
                }
            }
            assertEquals(result.snapshotId(), table.currentSnapshot().snapshotId());

            var manifest = batch.manifest();
            var conflictingManifest = new V1Batch.Manifest(
                    manifest.batchId(), manifest.fileName(), "0".repeat(64), manifest.rowCount(), manifest.receivedAt());
            var conflict = new V1Batch(conflictingManifest, batch.sourceUri(), batch.events());
            assertThrows(IllegalStateException.class, () -> writer.append(conflict, "conflict", startedAt));
            table.refresh();
            assertEquals(result.snapshotId(), table.currentSnapshot().snapshotId());
        }
    }
}
