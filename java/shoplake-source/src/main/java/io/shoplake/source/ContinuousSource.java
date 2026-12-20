package io.shoplake.source;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** Generates and delivers CDC chunks, persisting a cursor per destination. */
record ContinuousSource(long chunkRows, long maxChunks, long rate, Path ackDirectory, long maxUnacked) {
    @FunctionalInterface
    interface ChunkListener {
        void delivered(Spool.Result result, long position) throws IOException;
    }

    ContinuousSource {
        if (chunkRows < 1 || maxChunks < 1 || chunkRows > Spool.MAX_ROWS || rate < 1) {
            throw new IllegalArgumentException("Continuous requires positive chunk size, run length and rate");
        }
    }

    void run(Path directory, SourceSettings settings, int batchRows, Producer.Destination landing,
             Long first, ChunkListener listener) throws IOException, InterruptedException {
        Spool spool = new Spool(directory, settings, batchRows);
        Producer producer = new Producer(directory, landing, rate, ackDirectory, maxUnacked);
        Files.createDirectories(directory);
        try (var lockFile = Spool.lockFile(directory.resolve(".continuous.lock"));
             var lock = Spool.acquire(lockFile, "continuous source")) {
            Path state = directory.resolve(".continuous-position-" +
                    Spool.hash(landing.identity().getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            long position = Files.exists(state) ? Long.parseLong(Files.readString(state).trim())
                    : (first == null ? settings.watermark() + 1 : first);
            for (long chunk = 0; chunk < maxChunks; chunk++) {
                long next = Math.addExact(position, chunkRows);
                producer.awaitCapacity();
                Spool.Result result = spool.writeCdc(position, chunkRows);
                producer.drain();
                advanceCursor(state, next);
                listener.delivered(result, position);
                position = next;
            }
        }
    }

    private static void advanceCursor(Path state, long next) throws IOException {
        Path temp = Files.createTempFile(state.getParent(), ".cursor-", ".part");
        try {
            Files.writeString(temp, next + "\n");
            try (var file = java.nio.channels.FileChannel.open(temp, java.nio.file.StandardOpenOption.WRITE)) {
                file.force(true);
            }
            Files.move(temp, state, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
    }
}
