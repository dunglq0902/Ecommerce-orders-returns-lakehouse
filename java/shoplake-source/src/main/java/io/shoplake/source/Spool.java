package io.shoplake.source;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.LongFunction;

final class Spool {
    static final ObjectMapper JSON = new ObjectMapper()
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    static final int MAX_ROWS = 25_000;
    static final long MAX_BYTES = 32L * 1024 * 1024;
    static final long MAX_MANIFEST_BYTES = 65_536;
    private static final String DATASET_MARKER = "dataset.json";

    record Result(long rowCount, long batchCount) {}

    record Transfer(String batchId, Path data, String dataHash, Path manifest, String manifestHash, long rowCount) {}

    private final Path directory;
    private final SourceSettings settings;
    private final int batchRows;

    Spool(Path directory, SourceSettings settings, int batchRows) {
        if (batchRows < 1 || batchRows > MAX_ROWS) {
            throw new IllegalArgumentException("Batch row limit must be in [1, " + MAX_ROWS + "]");
        }
        this.directory = directory;
        this.settings = settings;
        this.batchRows = batchRows;
    }

    Result writeSnapshot() throws IOException {
        return write(true, 1, settings.profile().snapshotRows());
    }

    Result writeCdc(long first, long count) throws IOException {
        if (count < 1 || first <= settings.watermark() || count - 1 > Long.MAX_VALUE - first
                || first + (count - 1) - settings.watermark() > Events.MAX_HISTORY_ORDINAL) {
            throw new IllegalArgumentException("Invalid CDC interval for this dataset");
        }
        return write(false, first, first + (count - 1));
    }

    private Result write(boolean snapshot, long first, long last) throws IOException {
        Files.createDirectories(directory);
        try (FileChannel channel = lockFile(directory.resolve(".generator.lock"));
             FileLock ignored = acquire(channel, "generator")) {
            writeImmutable(directory.resolve(DATASET_MARKER), JSON.writeValueAsBytes(settings.identity()));
            Events events = new Events(settings);
            LongFunction<Events.Row> makeRow = snapshot ? events::snapshot : events::cdc;
            long position = first;
            long batches = 0;
            while (true) {
                try (Batch batch = new Batch(Files.createTempFile(directory, ".batch-", ".part"), snapshot)) {
                    while (batch.rowCount < batchRows) {
                        Events.Row row = makeRow.apply(position);
                        if (!batch.append(row)) break;
                        if (position == last) {
                            batch.publish();
                            return new Result(last - first + 1, batches + 1);
                        }
                        position++;
                    }
                    batch.publish();
                    batches++;
                }
            }
        }
    }

    private final class Batch implements AutoCloseable {
        private final Path temp;
        private final boolean snapshot;
        private final MessageDigest digest = sha256();
        private final OutputStream output;
        private long size;
        private long rowCount;
        private Events.Row first;
        private Events.Row last;

        Batch(Path temp, boolean snapshot) throws IOException {
            this.temp = temp;
            this.snapshot = snapshot;
            this.output = new BufferedOutputStream(new DigestOutputStream(Files.newOutputStream(temp), digest));
        }

        boolean append(Events.Row event) throws IOException {
            byte[] json = JSON.writeValueAsBytes(event.json());
            if (json.length + 1L > MAX_BYTES - size) {
                if (rowCount == 0) throw new IOException("One event exceeds the source object byte limit");
                return false;
            }
            output.write(json);
            output.write('\n');
            size += json.length + 1L;
            if (rowCount++ == 0) first = event;
            last = event;
            return true;
        }

        void publish() throws IOException {
            output.close();
            force(temp);
            String batchId = String.format(Locale.ROOT, "%s%019d-%019d", snapshot ? "S" : "C",
                    first.position(), last.position());
            String dataName = batchId + ".jsonl";
            String checksum = HexFormat.of().formatHex(digest.digest());
            moveImmutable(temp, directory.resolve(dataName), checksum);

            Map<String, Object> manifest = new LinkedHashMap<>();
            manifest.put("batch_id", batchId);
            manifest.put("checksum", checksum);
            manifest.put("dataset_id", settings.dataset());
            manifest.put("file_name", dataName);
            manifest.put("received_at", Events.time(last.observedAt()));
            manifest.put("record_type", snapshot ? "SNAPSHOT" : "CDC");
            manifest.put("row_count", rowCount);
            manifest.put("schema_version", 2);
            manifest.put("source_system", Events.SOURCE);
            if (snapshot) {
                manifest.put("snapshot_id", settings.snapshotId());
                manifest.put("snapshot_high_watermark", settings.watermark());
                manifest.put("snapshot_row_count", settings.profile().snapshotRows());
                manifest.put("first_snapshot_sequence", first.position());
                manifest.put("last_snapshot_sequence", last.position());
            } else {
                manifest.put("first_source_position", first.position());
                manifest.put("last_source_position", last.position());
            }
            writeImmutable(directory.resolve(batchId + ".manifest.json"), JSON.writeValueAsBytes(manifest));
        }

        @Override
        public void close() throws IOException {
            try {
                output.close();
            } finally {
                Files.deleteIfExists(temp);
            }
        }
    }

    static Transfer transfer(Path path) throws IOException {
        if (Files.size(path) > MAX_MANIFEST_BYTES) throw new IOException("Manifest exceeds the byte limit");
        byte[] bytes = Files.readAllBytes(path);
        JsonNode manifest = JSON.readTree(bytes);
        String batchId = manifest.path("batch_id").asText();
        String dataName = manifest.path("file_name").asText();
        String checksum = manifest.path("checksum").asText();
        JsonNode count = manifest.path("row_count");
        if (!batchId.matches("[A-Za-z0-9][A-Za-z0-9_.-]*")
                || !path.getFileName().toString().equals(batchId + ".manifest.json")
                || !dataName.matches("[A-Za-z0-9][A-Za-z0-9_.-]*\\.jsonl")
                || !checksum.matches("[0-9a-f]{64}") || !count.isIntegralNumber()
                || !count.canConvertToLong() || count.asLong() < 1 || count.asLong() > MAX_ROWS
                || !manifest.path("schema_version").isIntegralNumber()
                || manifest.path("schema_version").asLong() != 2) {
            throw new IOException("Invalid flat V2 manifest: " + path.getFileName());
        }
        Path data = path.resolveSibling(dataName);
        if (!Files.isRegularFile(data, java.nio.file.LinkOption.NOFOLLOW_LINKS)
                || Files.size(data) > MAX_BYTES || !checksum.equals(hash(data))) {
            throw new IOException("Spool data is missing, oversized or checksum-mismatched: " + dataName);
        }
        return new Transfer(batchId, data, checksum, path, hash(bytes), count.asLong());
    }

    static FileChannel lockFile(Path path) throws IOException {
        return FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
    }

    static FileLock acquire(FileChannel channel, String purpose) throws IOException {
        FileLock lock = channel.tryLock();
        if (lock == null) throw new IOException("The spool " + purpose + " is already running");
        return lock;
    }

    static void writeImmutable(Path target, byte[] bytes) throws IOException {
        Path temp = Files.createTempFile(target.getParent(), ".object-", ".part");
        try {
            Files.write(temp, bytes);
            force(temp);
            moveImmutable(temp, target, hash(bytes));
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    private static void moveImmutable(Path temp, Path target, String expectedHash) throws IOException {
        if (Files.exists(target)) {
            if (!hash(target).equals(expectedHash)) throw new IOException("Spool object already differs: " + target.getFileName());
        } else {
            Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE);
        }
    }

    private static void force(Path path) throws IOException {
        try (FileChannel file = FileChannel.open(path, StandardOpenOption.WRITE)) {
            file.force(true);
        }
    }

    static String hash(byte[] bytes) {
        return HexFormat.of().formatHex(sha256().digest(bytes));
    }

    static String hash(Path path) throws IOException {
        try (var stream = Files.newInputStream(path)) {
            return hash(stream);
        }
    }

    static String hash(java.io.InputStream stream) throws IOException {
        MessageDigest digest = sha256();
        byte[] buffer = new byte[64 * 1024];
        for (int size; (size = stream.read(buffer)) != -1;) {
            digest.update(buffer, 0, size);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
