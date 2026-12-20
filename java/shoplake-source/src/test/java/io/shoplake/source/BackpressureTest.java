package io.shoplake.source;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class BackpressureTest {
    @TempDir
    Path spool;

    private final RecordingLanding landing = new RecordingLanding();

    private SourceMain.Continuous command(int chunks, int limit) {
        var command = new SourceMain.Continuous();
        new CommandLine(command).setCaseInsensitiveEnumValuesAllowed(true).parseArgs(
                "--dataset", "ack-test", "--spool", spool.toString(), "--landing-uri", landing.identity(),
                "--from-position", "101", "--batch-rows", "1", "--chunk-events", "2",
                "--max-chunks", String.valueOf(chunks), "--rate", "1000000",
                "--ack-dir", spool.resolve("acks").toString(), "--max-unacked-batches", String.valueOf(limit));
        return command;
    }

    private Path cursor() {
        return spool.resolve(".continuous-position-" + Spool.hash(landing.identity().getBytes(StandardCharsets.UTF_8)));
    }

    private static String batch(int position) {
        return "C%019d-%019d".formatted(position, position);
    }

    private void acknowledge(int position) throws IOException {
        Files.createFile(Files.createDirectories(spool.resolve("acks")).resolve(batch(position) + ".ack"));
    }

    @Test
    void slowCollectorBlocksWithinAndBetweenChunksUntilMatchingAck() throws Exception {
        var source = command(2, 1);
        var worker = Executors.newSingleThreadExecutor();
        try {
            var result = worker.submit(() -> { source.run(landing); return null; });
            assertEquals(batch(101), landing.manifests.poll(5, TimeUnit.SECONDS));
            acknowledge(100);
            assertNull(landing.manifests.poll(800, TimeUnit.MILLISECONDS));
            assertFalse(Files.exists(cursor()), "A partially delivered chunk cannot advance its cursor");
            acknowledge(101);
            assertEquals(batch(102), landing.manifests.poll(5, TimeUnit.SECONDS));
            assertNull(landing.manifests.poll(800, TimeUnit.MILLISECONDS));
            assertEquals("103", Files.readString(cursor()).trim());
            assertFalse(Files.exists(spool.resolve(batch(103) + ".jsonl")), "Generation must also pause");
            acknowledge(102);
            assertEquals(batch(103), landing.manifests.poll(5, TimeUnit.SECONDS));
            acknowledge(103);
            result.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(batch(104)), List.copyOf(landing.manifests));
            assertEquals("105", Files.readString(cursor()).trim());
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void failedManifestRetriesInOrderAndRestartHonorsPersistedWindow() throws Exception {
        landing.fail = batch(102);
        assertThrows(IOException.class, () -> command(1, 2).run(landing));
        assertEquals(batch(101), landing.manifests.remove());
        assertFalse(Files.exists(cursor()));
        landing.fail = null;
        var worker = Executors.newSingleThreadExecutor();
        try {
            var result = worker.submit(() -> { command(1, 1).run(landing); return null; });
            assertNull(landing.manifests.poll(800, TimeUnit.MILLISECONDS));
            assertFalse(Files.exists(cursor()));
            acknowledge(101);
            result.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(batch(102)), List.copyOf(landing.manifests));
            assertEquals("103", Files.readString(cursor()).trim());
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void positiveLimitRequiresAckDirectoryAndZeroDisablesWaiting() throws Exception {
        var source = command(1, 1);
        source.ackDirectory = null;
        assertThrows(IllegalArgumentException.class, () -> source.run(landing));
        assertThrows(IllegalArgumentException.class, () -> command(1, -1).run(landing));
        source.maxUnacked = 0;
        source.run(landing);
        assertEquals(List.of(batch(101), batch(102)), List.copyOf(landing.manifests));
    }

    private static final class RecordingLanding implements Producer.Destination {
        final LinkedBlockingQueue<String> manifests = new LinkedBlockingQueue<>();
        String fail;

        public String identity() {
            return "s3://landing/ack-test/";
        }

        public void put(String name, Path path, String hash, String type) throws IOException {
            if (name.endsWith(".manifest.json")) {
                String id = Spool.transfer(path).batchId();
                if (id.equals(fail)) throw new IOException("simulated manifest delivery failure");
                manifests.add(id);
            }
        }
    }
}
