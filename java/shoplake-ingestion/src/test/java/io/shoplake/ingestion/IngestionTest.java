package io.shoplake.ingestion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.StreamSupport;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class IngestionTest {
    private static final Path FIXTURES = Path.of("../../fixtures");
    @TempDir
    Path input;

    @Test
    void validatesFailureInjectionBeforeAcquiringTheWriter() {
        String current = "SHOPLAKE_TEST_FAILURE";
        String legacy = "SHOPLAKE_V2_TEST_FAILURE";
        assertEquals("after_parquet", Ingestion.testFailure(Map.of(legacy, "after_parquet")));
        assertEquals("after_iceberg_commit", Ingestion.testFailure(Map.of(current, "after_iceberg_commit")));
        assertThrows(IllegalArgumentException.class, () -> Ingestion.testFailure(
                Map.of(current, "after_parquet", legacy, "after_iceberg_commit")));
        assertThrows(IllegalArgumentException.class, () -> Ingestion.testFailure(Map.of(current, "unknown")));
    }

    @Test
    void canonicalCustomerMatchesFrozenVectorAndCdcKeepsTransactionCoordinates() throws Exception {
        var reader = new BatchReader();
        var snapshot = reader.read(FIXTURES.resolve("S01.manifest.json"));
        var event = snapshot.events().getFirst();
        var vectors = BatchCodec.JSON.readTree(Path.of("../../contracts/canonical-vectors.json").toFile());
        var vector = StreamSupport.stream(vectors.spliterator(), false)
                .filter(candidate -> candidate.get("event").get("event_id").textValue().equals(event.eventId()))
                .findFirst().orElseThrow();
        assertEquals(vector.get("sha256").textValue(), event.payloadHash());
        assertEquals(100L, snapshot.manifest().highWatermark());
        assertEquals(1L, event.snapshotSequence());
        var late = reader.read(FIXTURES.resolve("C101.manifest.json")).events().getFirst();
        var early = reader.read(FIXTURES.resolve("C102.manifest.json")).events().getFirst();
        assertEquals(101L, late.sourcePosition());
        assertEquals(102L, early.sourcePosition());
        assertEquals(late.transactionId(), early.transactionId());
        assertEquals(1, late.transactionSequence());
        assertEquals(2, early.transactionSequence());
        assertEquals(2, early.transactionEventCount());
    }

    @Test
    void groupFingerprintIsDeterministicAndPartialCdcInputIsAllowed() throws Exception {
        var first = FIXTURES.resolve("C101.manifest.json");
        var second = FIXTURES.resolve("C102.manifest.json");
        var group = CommitGroup.read(List.of(first, second));
        assertEquals(group.groupId(), CommitGroup.read(List.of(second, first)).groupId());
        assertEquals(2, group.rows());
        assertEquals(1, CommitGroup.read(List.of(second)).rows());
        assertThrows(IllegalArgumentException.class, () -> CommitGroup.read(List.of(second, second)));
    }

    @Test
    void validatesManifestBoundsAndRejectsPositionsWithoutIntegralTokens() throws Exception {
        var originalManifest = (com.fasterxml.jackson.databind.node.ObjectNode) BatchCodec.JSON.readTree(
                FIXTURES.resolve("C102.manifest.json").toFile());
        byte[] invalidData = Files.readString(FIXTURES.resolve("C102.jsonl"))
                .replace("\"source_position\":102", "\"source_position\":102.0").getBytes(StandardCharsets.UTF_8);
        Files.write(input.resolve("C102.jsonl"), invalidData);
        originalManifest.put("checksum", BatchCodec.sha256(invalidData));
        Path manifest = input.resolve("C102.manifest.json");
        Files.writeString(manifest, originalManifest.toString());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> new BatchReader().read(manifest))
                .getMessage().contains("source_position"));
        byte[] correctData = Files.readAllBytes(FIXTURES.resolve("C102.jsonl"));
        Files.write(input.resolve("C102.jsonl"), correctData);
        originalManifest.put("checksum", BatchCodec.sha256(correctData));
        originalManifest.put("last_source_position", 103);
        Files.writeString(manifest, originalManifest.toString());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> new BatchReader().read(manifest))
                .getMessage().contains("position bounds"));
    }

    @Test
    void commitsMultipleBatchesInOneSnapshotAndVerifiesTheExactRows() throws Exception {
        var group = CommitGroup.read(List.of(
                FIXTURES.resolve("C101.manifest.json"), FIXTURES.resolve("C102.manifest.json")));
        var locations = Map.of(
                "C101", new RawStore.Location("s3://raw/C101", "s3://raw/C101.manifest"),
                "C102", new RawStore.Location("s3://raw/C102", "s3://raw/C102.manifest"));
        var intent = new Control.Intent(group.groupId(), group.checksum(), group.rows(), "COMMIT_UNKNOWN", null);
        var entered = new AtomicBoolean();
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("compat", Map.of("warehouse", "memory://warehouse",
                    "io-impl", InMemoryFileIO.class.getName()));
            var bronze = new Bronze(catalog, catalog, "accept_bronze", group.datasetId(), "warehouse");
            assertTrue(bronze.findAndVerify(intent, group.batches(), locations, true).isEmpty());
            bronze.append(group, locations, () -> {
                assertFalse(entered.getAndSet(true));
            });
            assertTrue(entered.get());
            long snapshot = bronze.findAndVerify(intent, group.batches(), locations, true).orElseThrow();
            var confirmed = new Control.Intent(group.groupId(), group.checksum(), group.rows(), "BRONZE_COMMITTED", snapshot);
            assertEquals(snapshot, bronze.findAndVerify(confirmed, group.batches().subList(0, 1), locations, false).orElseThrow());
            assertThrows(IllegalStateException.class, () ->
                    bronze.findAndVerify(confirmed, group.batches().subList(0, 1), locations, true));
        }
    }
}
