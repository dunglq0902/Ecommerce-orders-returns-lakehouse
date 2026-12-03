package io.shoplake.source;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SourceTest {
    private static final SourceSettings TINY = new SourceSettings(SourceProfile.TINY, "tiny-test", 42, 100, "H100");

    @TempDir
    Path temp;

    @Test
    void snapshotAndHistoryAreReproducibleAndTransactionMaySpanManifests() throws IOException {
        Path first = temp.resolve("first");
        Path second = temp.resolve("second");
        for (Path path : List.of(first, second)) {
            Spool spool = new Spool(path, TINY, 4);
            assertEquals(new Spool.Result(23, 6), spool.writeSnapshot());
            new Spool(path, TINY, 1).writeCdc(101, 5);
        }
        List<Path> manifests;
        try (var paths = Files.list(first)) {
            manifests = paths.filter(path -> path.getFileName().toString().endsWith(".manifest.json")).sorted().toList();
        }
        assertEquals(11, manifests.size());
        List<JsonNode> snapshot = new ArrayList<>();
        List<JsonNode> cdc = new ArrayList<>();
        for (Path manifest : manifests) {
            assertArrayEquals(Files.readAllBytes(manifest), Files.readAllBytes(second.resolve(manifest.getFileName())));
            Spool.Transfer batch = Spool.transfer(manifest);
            assertArrayEquals(Files.readAllBytes(batch.data()), Files.readAllBytes(second.resolve(batch.data().getFileName())));
            for (String line : Files.readAllLines(batch.data())) {
                JsonNode row = Spool.JSON.readTree(line);
                (row.get("record_type").asText().equals("SNAPSHOT") ? snapshot : cdc).add(row);
            }
        }
        assertEquals(23, snapshot.size());
        for (int index = 0; index < snapshot.size(); index++) {
            assertEquals(index + 1, snapshot.get(index).get("snapshot_sequence").asInt());
            assertTrue(snapshot.get(index).get("source_position").isNull());
        }
        assertEquals(5, cdc.size());
        assertEquals(101, cdc.get(0).get("source_position").asLong());
        assertEquals(105, cdc.getLast().get("source_position").asLong());
        assertEquals(cdc.get(0).get("transaction_id"), cdc.get(1).get("transaction_id"));
        assertEquals(2, cdc.get(0).get("transaction_event_count").asInt());
        assertEquals(2, cdc.get(1).get("transaction_sequence").asInt());
        assertEquals("refunded", cdc.get(3).get("payload").get("status").asText());
        assertTrue(Duration.between(Instant.parse(cdc.get(0).get("occurred_at").asText()),
                Instant.parse(cdc.get(3).get("occurred_at").asText())).toHours() >= 24);
        assertEquals(5_110_000, SourceProfile.STANDARD.snapshotRows());
        assertEquals(5_000_000, SourceProfile.STANDARD.defaultHistory);
        assertThrows(IOException.class, () -> new Spool(first,
                new SourceSettings(SourceProfile.TINY, "tiny-test", 43, 100, "H100"), 4).writeSnapshot());
    }

    @Test
    void producerResumesBetweenDataAndManifestAndNeverResendsCompletedBatches() throws Exception {
        Path spool = temp.resolve("resume");
        new Spool(spool, TINY, 25).writeSnapshot();
        RecordingDestination destination = new RecordingDestination();
        Producer producer = new Producer(spool, destination, 0, null, 0);
        destination.failManifest = true;
        assertThrows(IOException.class, () -> producer.publish(1, false));
        assertEquals(1, destination.objects.size());
        assertFalse(destination.objects.keySet().stream().anyMatch(name -> name.endsWith(".manifest.json")));

        destination.failManifest = false;
        assertEquals(new Producer.Delivery(1, 23), producer.publish(1, false));
        assertEquals(new Producer.Delivery(0, 0), producer.publish(1, false));
        assertEquals(2, destination.objects.size());
        assertEquals(3, destination.attempts.size());
        assertTrue(destination.attempts.get(0).endsWith(".jsonl"));
        assertEquals(destination.attempts.get(0), destination.attempts.get(1));
        assertTrue(destination.attempts.get(2).endsWith(".manifest.json"));
    }

    @Test
    void producerRespectsInFlightBatchLimit() throws Exception {
        Path spool = temp.resolve("backpressure");
        Path acks = Files.createDirectory(temp.resolve("acks"));
        new Spool(spool, TINY, 10).writeSnapshot();
        RecordingDestination destination = new RecordingDestination();
        Producer producer = new Producer(spool, destination, 0, acks, 1);
        assertEquals(new Producer.Delivery(1, 10), producer.publish(10, false));
        assertEquals(new Producer.Delivery(0, 0), producer.publish(10, false));
        String batch = destination.attempts.getLast().replace(".manifest.json", "");
        Files.writeString(acks.resolve(batch + ".ack"), "confirmed");
        assertEquals(new Producer.Delivery(1, 10), producer.publish(10, false));
    }

    private static final class RecordingDestination implements Producer.Destination {
        final Map<String, byte[]> objects = new TreeMap<>();
        final List<String> attempts = new ArrayList<>();
        boolean failManifest;

        @Override
        public String identity() {
            return "s3://test/";
        }

        @Override
        public void put(String name, Path path, String hash, String contentType) throws IOException {
            if (failManifest && name.endsWith(".manifest.json")) throw new IOException("simulated disconnect");
            byte[] bytes = Files.readAllBytes(path);
            assertEquals(hash, Spool.hash(bytes));
            byte[] existing = objects.putIfAbsent(name, bytes);
            if (existing != null && !Arrays.equals(existing, bytes)) throw new IOException("immutable conflict");
            attempts.add(name);
        }
    }
}
