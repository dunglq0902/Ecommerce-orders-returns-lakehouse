package io.shoplake.ingestion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class V1BatchReaderTest {
    static final Path FIXTURES = Path.of("../../fixtures/tiny");
    private final V1BatchReader reader = new V1BatchReader();

    @TempDir
    Path incoming;

    @Test
    void matchesCanonicalPythonHashesForEveryTinyEvent() throws Exception {
        // Generated independently with src/shoplake/contracts.py and the existing V1 tiny fixture.
        Map<String, String> expected = Map.of(
                "product-P1-v1", "d3e940aad706e77ba3a0a98faefb1d173ef6400063028b799fa2a1a0cd0a6522",
                "product-P2-v1", "af4ebd1e09a399f3a2dc325957d4e2c25aff0eed603b7e0be63df2afe6633de9",
                "order-O1-v1", "64c26aeee8b5a3ca8cb91841cab566037363c49f8219f3cc715bb53aae0bba11",
                "order-O2-v1", "650288608c24746f370452a669c6c27e91452d3ef1e205c2d8f4b53e41d35de0",
                "order-O3-v1", "b0c2bbc2e0f8b540eb1b8549e8b728060915f639551ab0b9c91f880e0ca3711a",
                "order_item-L1-v1", "be83bab584c8a9bdafba7e18f96bdda8f09a6e4b14191aec89579a0b7d92690a",
                "order_item-L2-v1", "5c09436c25c176f1c27e854df0a366501c186e36ff0cdbd4edbf3c7349176f31",
                "order_item-L3-v1", "1a78b720b0d6079d88557ec4c3cddda963af1c5909360ce371e99651f1bf63d2",
                "order-O2-v2", "26b579bb6852586429472ccb149db9c6f39d67c6273d80ade92e236413d5d93a",
                "return-R1-v1", "16bab72be353941e34238639e31193a178d5350d9c4971f355f2d9cffa54658d");
        var actual = new java.util.HashMap<String, String>();
        for (String batchId : java.util.List.of("B01", "B02", "B03")) {
            V1Batch batch = reader.read(FIXTURES.resolve(batchId + ".manifest.json"));
            for (V1Batch.Event event : batch.events()) {
                actual.put(event.eventId(), event.payloadHash());
            }
        }
        assertEquals(expected, actual);
    }

    @Test
    void normalizedOffsetsAndControlEscapesMatchPython() throws Exception {
        // Python canonical_payload converts the offset, preserves UTF-8, and uses lowercase JSON escapes.
        String event = Files.readAllLines(FIXTURES.resolve("B01.jsonl")).getFirst()
                .replace("2026-08-31T00:00:00.000000Z", "2026-08-31T07:00:00+07:00")
                .replace("Product P1", "Cà phê ☕\\u000B");
        V1Batch.Event canonical = reader.read(createBatch(event + "\n", 1)).events().getFirst();
        assertEquals("979a92c7133bae73f55629eea7f7b7bb10b27742e922aa3b2db5166514f4b570",
                canonical.payloadHash());
        assertTrue(canonical.payloadJson().contains("Cà phê ☕\\u000b"));
    }

    @Test
    void rejectsChecksumMismatchAndCountMismatch() throws Exception {
        String event = Files.readAllLines(FIXTURES.resolve("B01.jsonl")).getFirst();
        Path manifest = createBatch(event + "\n", 2);
        assertTrue(assertThrows(IllegalArgumentException.class, () -> reader.read(manifest))
                .getMessage().contains("row_count mismatch"));
        Files.writeString(incoming.resolve("test.jsonl"), "changed\n");
        assertTrue(assertThrows(IllegalArgumentException.class, () -> reader.read(manifest))
                .getMessage().contains("checksum mismatch"));
    }

    @Test
    void rejectsDuplicateKeysAndDuplicateEventIds() throws Exception {
        String event = Files.readAllLines(FIXTURES.resolve("B01.jsonl")).getFirst();
        Path duplicateKey = createBatch(event.replace("\"event_id\":", "\"event_id\":\"duplicate\",\"event_id\":") + "\n", 1);
        assertTrue(assertThrows(IllegalArgumentException.class, () -> reader.read(duplicateKey))
                .getMessage().contains("Duplicate field"));
        Path duplicateId = createBatch(event + "\n" + event + "\n", 2);
        assertTrue(assertThrows(IllegalArgumentException.class, () -> reader.read(duplicateId))
                .getMessage().contains("duplicate event_id"));
    }

    @Test
    void rejectsOverflowingMonetaryAmount() throws Exception {
        String event = Files.readAllLines(FIXTURES.resolve("B01.jsonl")).get(5);
        var json = (com.fasterxml.jackson.databind.node.ObjectNode) new ObjectMapper().readTree(event).get("payload");
        json.put("quantity", 2);
        json.put("unit_price_vnd", Long.MAX_VALUE);
        var envelope = (com.fasterxml.jackson.databind.node.ObjectNode) new ObjectMapper().readTree(event);
        envelope.set("payload", json);
        Path manifest = createBatch(envelope + "\n", 1);
        assertTrue(assertThrows(IllegalArgumentException.class, () -> reader.read(manifest))
                .getMessage().contains("line_amount_vnd"));
    }

    private Path createBatch(String data, int rows) throws Exception {
        Files.writeString(incoming.resolve("test.jsonl"), data);
        byte[] checksum = MessageDigest.getInstance("SHA-256").digest(data.getBytes(StandardCharsets.UTF_8));
        Path manifest = incoming.resolve("test.manifest.json");
        var json = new ObjectMapper().writeValueAsString(Map.of(
                "batch_id", "test", "file_name", "test.jsonl", "checksum", HexFormat.of().formatHex(checksum),
                "row_count", rows, "received_at", "2026-10-01T00:00:00Z", "source_system", "synthetic_shop"));
        Files.writeString(manifest, json);
        return manifest;
    }
}
