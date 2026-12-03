package io.shoplake.source;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;

final class Producer {
    interface Destination {
        String identity();
        void put(String name, Path data, String sha256, String contentType) throws IOException;
    }

    record Delivery(long batchCount, long rowCount) {}

    private static final Comparator<Path> DELIVERY_ORDER = Comparator
            .comparing((Path path) -> !path.getFileName().toString().startsWith("S"))
            .thenComparing(path -> path.getFileName().toString());

    private final Path spool;
    private final Destination destination;
    private final long rate;
    private final Path ackDirectory;
    private final long maxUnacked;

    Producer(Path spool, Destination destination, long rate, Path ackDirectory, long maxUnacked) {
        if (rate < 0 || maxUnacked < 0 || (maxUnacked > 0 && ackDirectory == null)) {
            throw new IllegalArgumentException("Set an acknowledgement directory to enable the in-flight batch limit");
        }
        this.spool = spool;
        this.destination = destination;
        this.rate = rate;
        this.ackDirectory = ackDirectory;
        this.maxUnacked = maxUnacked;
    }

    Delivery publish(long maxBatches, boolean watch) throws IOException, InterruptedException {
        if (maxBatches < 1) throw new IllegalArgumentException("Maximum batch count must be positive");
        Files.createDirectories(spool);
        String destinationHash = Spool.hash(destination.identity().getBytes(StandardCharsets.UTF_8));
        Path cursor = spool.resolve(".producer-state").resolve(destinationHash);
        Files.createDirectories(cursor);

        long batches = 0;
        long rows = 0;
        try (FileChannel channel = Spool.lockFile(spool.resolve(".producer.lock"));
             FileLock ignored = Spool.acquire(channel, "producer")) {
            while (batches < maxBatches) {
                Path manifest = hasCapacity(cursor) ? nextManifest(cursor) : null;
                if (manifest == null) {
                    if (!watch) break;
                    Thread.sleep(500);
                    continue;
                }
                Spool.Transfer batch = Spool.transfer(manifest);
                if (rate > 0) {
                    Thread.sleep(java.time.Duration.ofNanos(batch.rowCount() * 1_000_000_000L / rate));
                }
                destination.put(batch.data().getFileName().toString(), batch.data(), batch.dataHash(),
                        "application/x-ndjson");
                destination.put(manifest.getFileName().toString(), manifest, batch.manifestHash(), "application/json");
                Spool.writeImmutable(marker(cursor, manifest), (batch.manifestHash() + "\n").getBytes(StandardCharsets.UTF_8));
                batches++;
                rows += batch.rowCount();
            }
        }
        return new Delivery(batches, rows);
    }

    private boolean hasCapacity(Path cursor) throws IOException {
        if (maxUnacked == 0) return true;
        long pending = 0;
        try (var markers = Files.newDirectoryStream(cursor, "*.sent")) {
            for (Path file : markers) {
                String name = file.getFileName().toString();
                String batch = name.substring(0, name.length() - ".manifest.json.sent".length());
                if (!Files.isRegularFile(ackDirectory.resolve(batch + ".ack")) && ++pending >= maxUnacked) {
                    return false;
                }
            }
        }
        return true;
    }

    private Path nextManifest(Path cursor) throws IOException {
        Path next = null;
        try (var candidates = Files.newDirectoryStream(spool, "*.manifest.json")) {
            for (Path candidate : candidates) {
                if (!Files.isRegularFile(candidate, java.nio.file.LinkOption.NOFOLLOW_LINKS)
                        || Files.exists(marker(cursor, candidate))) continue;
                if (next == null || DELIVERY_ORDER.compare(candidate, next) < 0) next = candidate;
            }
        }
        return next;
    }

    private static Path marker(Path cursor, Path manifest) {
        return cursor.resolve(manifest.getFileName() + ".sent");
    }
}
